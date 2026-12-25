/**
 * Whitewater client facades: Writer session, Reader session, and
 * Subscription member — mirroring the conformance fixture operation
 * vocabulary. Every call is async; endpoint round-robining and error
 * classification live in {@link Transport}.
 */

import { randomUUID } from "node:crypto";
import { codecs, type Codec } from "./codecs.js";
import type { SimpleStoreKey } from "./codecs.js";
import { asFeed, Domain, feedSchemaToWire, ReaderBuilder, WriterBuilder, type FeedSchema } from "./domain.js";
import { AmbiguousResult, Conflict, Refused, Unavailable, WhitewaterError } from "./errors.js";
import { Feed } from "./feed.js";
import {
  decodeDemandReport,
  decodeHotKeys,
  decodeIndexPage,
  decodePipes,
  predicateFields,
  Pipe,
  PipeOperation,
  type HotKey,
  type IndexPage,
  type IndexPredicate,
  type PipeInfo,
} from "./operations.js";
import { GenericStoreKeySet, isStoreKeySet, Store, StoreKeySet } from "./store-view.js";
import { MAX_NAMED_KEYS } from "./models.js";
import type {
  AppendBatchResult,
  AppendResult,
  ControlExecution,
  Cursor,
  FeedAppend,
  FeedRecord,
  Joined,
  MemberPage,
  MutationResult,
  NamedKey,
  ReaderPage,
  ReaderSession,
  ReaderStart,
  StoreExtractor,
  StorePage,
  StoreRow,
  ServerFeedback,
  StoreRows,
  StoreValue,
  TemporaryFetchOptions,
  TemporaryFetchPage,
  WorkLease,
} from "./models.js";
import { ReaderStart as readerStart } from "./models.js";
import { Transport } from "./transport.js";
import * as wire from "./wire.js";

export class VirtualClock {
  static readonly SLOTS_PER_DAY = 96;
  private nowNsValue: bigint;

  constructor(startNs: bigint = 0n) {
    this.nowNsValue = startNs;
  }

  nowNs(): bigint {
    return this.nowNsValue;
  }

  setNs(ns: bigint): void {
    this.nowNsValue = ns;
  }

  advanceMs(ms: number): void {
    this.nowNsValue += BigInt(Math.round(ms * 1_000_000));
  }

  slotOfDay(): number {
    const dayNs = 86_400_000_000_000n;
    const slotNs = 900_000_000_000n;
    const rem = ((this.nowNsValue % dayNs) + dayNs) % dayNs;
    const slot = Number(rem / slotNs);
    return Math.min(VirtualClock.SLOTS_PER_DAY - 1, slot);
  }
}

export class PredictiveAutoTuner {
  private readonly slider: number;
  private readonly maxBatch: number;
  private readonly maxLingerMs: number;
  private recentRate = 0;
  private readonly slotRates = new Float64Array(VirtualClock.SLOTS_PER_DAY);
  private congestionClamp = 0;

  constructor(
    private readonly clock: VirtualClock,
    slider: number,
    maxBatch: number,
    maxLingerMs: number,
  ) {
    this.slider = Math.max(0, Math.min(1, slider));
    this.maxBatch = Math.max(1, maxBatch);
    this.maxLingerMs = Math.max(0, maxLingerMs);
  }

  observe(records: number, windowMs: number, feedback?: ServerFeedback): void {
    const secs = Math.max(0.001, windowMs / 1000);
    const rate = records / secs;
    this.recentRate = this.recentRate * 0.7 + rate * 0.3;
    const slot = this.clock.slotOfDay();
    this.slotRates[slot] =
      this.slotRates[slot] === 0 ? rate : this.slotRates[slot] * 0.6 + rate * 0.4;
    if (
      feedback &&
      (feedback.hotKey ||
        feedback.pressure > 0.75 ||
        (feedback.queueDepth ?? 0) > 64 ||
        (feedback.commitLatencyUs ?? 0) > 100_000)
    ) {
      this.congestionClamp = Math.max(1, feedback.recommendedBatchCount || 16);
    } else {
      this.congestionClamp = 0;
    }
  }

  evaluate(inFlight: number): { batchCap: number; lingerMs: number } {
    const effective = Math.max(this.recentRate, this.slotRates[this.clock.slotOfDay()]);
    if (inFlight === 0 && effective < 50) {
      return { batchCap: 1, lingerMs: 0 };
    }
    const intensity = Math.max(0.05, Math.min(1.0, effective / 10_000));
    let cap = Math.round(this.maxBatch * intensity * (0.25 + 0.75 * this.slider));
    cap = Math.max(1, Math.min(this.maxBatch, cap));
    if (this.congestionClamp > 0) cap = Math.min(cap, this.congestionClamp);
    const lingerMs = this.maxLingerMs * intensity * this.slider;
    return { batchCap: cap, lingerMs };
  }
}

export interface AppendInput {
  requestId?: string;
  key?: Buffer | null;
  payload: Buffer;
  eventTimeNs?: bigint | null;
  metadata?: Record<string, Buffer>;
}

const BLAKE3_IV = new Uint32Array([
  0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a,
  0x510e527f, 0x9b05688c, 0x1f83d9ab, 0x5be0cd19,
]);

const BLAKE3_SCHED = [
  [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15],
  [2, 6, 3, 10, 7, 0, 4, 13, 1, 11, 12, 5, 9, 14, 15, 8],
  [3, 4, 10, 12, 13, 2, 7, 14, 6, 5, 9, 0, 11, 15, 8, 1],
  [10, 7, 12, 9, 14, 3, 13, 15, 4, 0, 11, 2, 5, 8, 1, 6],
  [12, 13, 9, 11, 15, 10, 14, 8, 7, 2, 5, 3, 0, 1, 6, 4],
  [9, 14, 11, 5, 8, 12, 15, 1, 13, 3, 0, 10, 2, 6, 4, 7],
  [11, 15, 5, 0, 1, 9, 8, 6, 14, 10, 2, 12, 3, 4, 7, 13],
];

function rotr32(x: number, n: number): number {
  return ((x >>> n) | (x << (32 - n))) >>> 0;
}

function b3G(v: Uint32Array, a: number, b: number, c: number, d: number, mx: number, my: number): void {
  v[a] = (v[a] + v[b] + mx) >>> 0;
  v[d] = rotr32(v[d] ^ v[a], 16);
  v[c] = (v[c] + v[d]) >>> 0;
  v[b] = rotr32(v[b] ^ v[c], 12);
  v[a] = (v[a] + v[b] + my) >>> 0;
  v[d] = rotr32(v[d] ^ v[a], 8);
  v[c] = (v[c] + v[d]) >>> 0;
  v[b] = rotr32(v[b] ^ v[c], 7);
}

function keyToken16(keyBuf: Buffer): Buffer {
  const len = Math.min(keyBuf.length, 64);
  const m = new Uint32Array(16);
  for (let i = 0; i < len; i++) {
    m[i >> 2] = (m[i >> 2] | (keyBuf[i] << ((i & 3) << 3))) >>> 0;
  }
  const v = new Uint32Array([
    BLAKE3_IV[0], BLAKE3_IV[1], BLAKE3_IV[2], BLAKE3_IV[3],
    BLAKE3_IV[4], BLAKE3_IV[5], BLAKE3_IV[6], BLAKE3_IV[7],
    BLAKE3_IV[0], BLAKE3_IV[1], BLAKE3_IV[2], BLAKE3_IV[3],
    0, 0, len, 11,
  ]);
  for (let r = 0; r < 7; r++) {
    const s = BLAKE3_SCHED[r];
    b3G(v, 0, 4, 8, 12, m[s[0]], m[s[1]]);
    b3G(v, 1, 5, 9, 13, m[s[2]], m[s[3]]);
    b3G(v, 2, 6, 10, 14, m[s[4]], m[s[5]]);
    b3G(v, 3, 7, 11, 15, m[s[6]], m[s[7]]);
    b3G(v, 0, 5, 10, 15, m[s[8]], m[s[9]]);
    b3G(v, 1, 6, 11, 12, m[s[10]], m[s[11]]);
    b3G(v, 2, 7, 8, 13, m[s[12]], m[s[13]]);
    b3G(v, 3, 4, 9, 14, m[s[14]], m[s[15]]);
  }
  const out = Buffer.allocUnsafe(16);
  for (let i = 0; i < 4; i++) {
    out.writeUInt32LE((v[i] ^ v[i + 8]) >>> 0, i * 4);
  }
  return out;
}

interface WriterRouteEntry {
  endExclusive: Buffer | null;
  ownerBase: string;
}

export class WriterSessionClient {
  private _routeEpoch = 0;
  private _routes: WriterRouteEntry[] = [];

  constructor(
    private readonly transport: Transport,
    private readonly writer: string,
    private readonly _sessionEpoch: number,
    private readonly compression = false,
    private readonly binaryAppends = true,
  ) {}

  /** The session's fencing epoch. */
  get sessionEpoch(): number {
    return this._sessionEpoch;
  }

  /** Cached Feed route-version token. */
  get routeEpoch(): number {
    return this._routeEpoch;
  }

  useCompression(enabled = true): WriterSessionClient {
    const next = new WriterSessionClient(this.transport, this.writer, this.sessionEpoch, enabled, this.binaryAppends);
    next._routeEpoch = this._routeEpoch;
    next._routes = this._routes;
    return next;
  }

  /** Toggle binary FSA1/FSB1 append frames (enabled by default). */
  useBinary(enabled = true): WriterSessionClient {
    const next = new WriterSessionClient(this.transport, this.writer, this.sessionEpoch, this.compression, enabled);
    next._routeEpoch = this._routeEpoch;
    next._routes = this._routes;
    return next;
  }

  /** Opt out of binary FSA1/FSB1 append frames in favor of JSON+base64. */
  useJson(enabled = true): WriterSessionClient {
    return this.useBinary(!enabled);
  }

  async validateWrite(key: Buffer | null | undefined, payload: Buffer): Promise<void> {
    const feed = this.transport.schemaRegistry?.feedForWriter(this.writer);
    if (feed) {
      await this.transport.schemaRegistry.validateResourceWrite(feed, key ?? null, payload);
    }
  }

  /** Idempotent single append; same requestId dedups on the server. */
  async append(input: AppendInput): Promise<AppendResult> {
    await this.validateWrite(input.key, input.payload);
    const body = wire.appendRequest(
      input.requestId ?? randomUUID(),
      this.writer,
      this.sessionEpoch,
      input.key ?? null,
      input.payload,
      input.eventTimeNs ?? null,
      input.metadata ?? {},
    );
    if (this.compression) body.use_compression = true;
    return wire.appendResult(await this.transport.post("/v1/writers/append", body));
  }

  async applyRouteNode(node: Record<string, unknown> | undefined): Promise<void> {
    if (!node) return;
    const epoch = typeof node.route_epoch === "number" ? node.route_epoch : 0;
    const raw = Array.isArray(node.range_routes)
      ? node.range_routes
      : Array.isArray(node.routes)
        ? node.routes
        : null;
    if (!raw || raw.length === 0) return;
    const entries: WriterRouteEntry[] = [];
    for (const item of raw) {
      if (!item || typeof item !== "object") continue;
      const obj = item as Record<string, unknown>;
      const endHex = typeof obj.end_exclusive === "string" && obj.end_exclusive.length === 32
        ? obj.end_exclusive
        : null;
      const endExclusive = endHex ? Buffer.from(endHex, "hex") : null;
      const owner = typeof obj.owner === "string" ? obj.owner : "";
      // An owner no configured endpoint reports stays "": the batch goes to
      // any Node, which forwards. Names are never guessed.
      const ownerBase = await this.transport.endpointForNode(owner);
      entries.push({ endExclusive, ownerBase });
    }
    this._routeEpoch = epoch;
    this._routes = entries;
  }

  async refreshRoutes(): Promise<number> {
    const response = (await this.transport.post("/v1/writers/routes", {
      writer: this.writer,
    })) as Record<string, unknown>;
    await this.applyRouteNode(response);
    return this._routeEpoch;
  }

  private selectRouteIndex(key: Buffer | null | undefined): number {
    const routes = this._routes;
    if (routes.length <= 1 || !key || key.length === 0) return 0;
    const tok = keyToken16(key);
    for (let i = 0; i < routes.length; i++) {
      const end = routes[i].endExclusive;
      if (end === null || Buffer.compare(tok, end) < 0) return i;
    }
    return routes.length - 1;
  }

  async appendBatch(records: AppendInput[]): Promise<AppendBatchResult> {
    const routes = this._routes;
    const cachedEpoch = this._routeEpoch;
    if (routes.length > 1 && records.length > 1) {
      const idxBuckets: number[][] = routes.map(() => []);
      const recBuckets: AppendInput[][] = routes.map(() => []);
      for (let i = 0; i < records.length; i++) {
        const rIdx = this.selectRouteIndex(records[i].key);
        idxBuckets[rIdx].push(i);
        recBuckets[rIdx].push(records[i]);
      }
      const nonEmpty = recBuckets.filter((b) => b.length > 0).length;
      if (nonEmpty > 1) {
        const ordered: AppendResult[] = new Array(records.length);
        let lastFeedback = wire.feedback({});
        for (let rIdx = 0; rIdx < routes.length; rIdx++) {
          const subRecords = recBuckets[rIdx];
          if (subRecords.length === 0) continue;
          const sub = await this.sendSubBatch(routes[rIdx].ownerBase, subRecords, cachedEpoch);
          lastFeedback = sub.feedback;
          const indices = idxBuckets[rIdx];
          for (let j = 0; j < indices.length; j++) {
            ordered[indices[j]] = sub.results[j];
          }
        }
        return { results: ordered, feedback: lastFeedback };
      }
    }
    const target = routes.length > 0 && records.length > 0
      ? routes[this.selectRouteIndex(records[0].key)].ownerBase
      : "";
    return this.sendSubBatch(target, records, cachedEpoch);
  }

  private async sendSubBatch(
    target: string,
    records: AppendInput[],
    cachedEpoch: number,
  ): Promise<AppendBatchResult> {
    const prepared = [];
    for (const r of records) {
      await this.validateWrite(r.key, r.payload);
      prepared.push({
        requestId: r.requestId ?? randomUUID(),
        key: r.key ?? null,
        payload: r.payload,
        eventTimeNs: r.eventTimeNs ?? null,
        metadata: r.metadata ?? {},
      });
    }
    if (this.binaryAppends && typeof this.transport.postFramesOn === "function") {
      const page = wire.encodeAppendFramePage(this.writer, this.sessionEpoch, this.compression, prepared);
      if (page !== null) {
        let reply: { body: Buffer; contentType: string; routeEpoch: number };
        if (target) {
          try { reply = await this.transport.postFramesOn(target, "/v1/writers/append-batch", page); }
          catch (err) {
            if (err instanceof Unavailable) reply = await this.transport.postFramesOn("", "/v1/writers/append-batch", page);
            else throw err;
          }
        } else {
          reply = await this.transport.postFramesOn("", "/v1/writers/append-batch", page);
        }
        let batchResult: AppendBatchResult;
        if (reply.body.length >= 4 && reply.body.subarray(0, 4).toString("ascii") === "FSB1") {
          batchResult = wire.decodeBatchResponseFrames(reply.body, reply.routeEpoch);
        } else {
          const parsed = (reply.body.length ? JSON.parse(reply.body.toString("utf8")) : {}) as { results?: unknown[]; feedback?: unknown };
          const fb = wire.feedback(parsed.feedback);
          if (fb.routeEpoch === 0 && reply.routeEpoch > 0) fb.routeEpoch = reply.routeEpoch;
          batchResult = { results: (parsed.results ?? []).map(wire.appendResult), feedback: fb };
        }
        if ((batchResult.feedback.routeEpoch ?? 0) > 0 && cachedEpoch > 0 && batchResult.feedback.routeEpoch !== cachedEpoch) {
          try { await this.refreshRoutes(); } catch { }
        }
        return batchResult;
      }
    }
    const body = {
      records: prepared.map((r) =>
        wire.appendRequest(r.requestId, this.writer, this.sessionEpoch, r.key, r.payload, r.eventTimeNs, r.metadata),
      ),
    };
    if (this.compression) {
      for (const record of body.records) record.use_compression = true;
    }
    let response: { results?: unknown[]; feedback?: unknown };
    if (target) {
      try { response = (await this.transport.postOn(target, "/v1/writers/append-batch", body)) as { results?: unknown[]; feedback?: unknown }; }
      catch (err) {
        if (err instanceof Unavailable) response = (await this.transport.post("/v1/writers/append-batch", body)) as { results?: unknown[]; feedback?: unknown };
        else throw err;
      }
    } else {
      response = (await this.transport.post("/v1/writers/append-batch", body)) as { results?: unknown[]; feedback?: unknown };
    }
    const fb = wire.feedback(response.feedback);
    if ((fb.routeEpoch ?? 0) > 0 && cachedEpoch > 0 && fb.routeEpoch !== cachedEpoch) {
      try { await this.refreshRoutes(); } catch { }
    }
    return { results: (response.results ?? []).map(wire.appendResult), feedback: fb };
  }
}

export class ReaderSessionClient {
  constructor(
    private readonly transport: Transport,
    private readonly reader: string,
  ) {}

  async open(capacity = DEFAULT_MAX_PAGE_SIZE, requestId = randomUUID()): Promise<ReaderSession> {
    const body = { request_id: requestId, reader: this.reader, capacity };
    return wire.readerSession(await this.transport.post("/v1/readers/open", body));
  }

  async fetch(
    session: ReaderSession,
    limit?: number,
    requestId = randomUUID(),
  ): Promise<ReaderPage> {
    const body: Record<string, unknown> = {
      request_id: requestId,
      reader: this.reader,
      session_epoch: session.sessionEpoch,
    };
    if (limit !== undefined) body.limit = limit;
    return wire.readerPage(await this.transport.post("/v1/readers/fetch", body));
  }

  /** Durably commit progress at a page's delivered cursor. */
  async ack(
    session: ReaderSession,
    cursor: Cursor,
    requestId = randomUUID(),
  ): Promise<ReaderSession> {
    const body = {
      request_id: requestId,
      reader: this.reader,
      session_epoch: session.sessionEpoch,
      cursor,
    };
    return wire.readerSession(await this.transport.post("/v1/readers/ack", body));
  }

  async close(session: ReaderSession): Promise<ReaderSession> {
    const body = {
      request_id: randomUUID(),
      reader: this.reader,
      session_epoch: session.sessionEpoch,
    };
    return wire.readerSession(await this.transport.post("/v1/readers/close", body));
  }
}

export class SubscriptionMemberClient {
  constructor(
    private readonly transport: Transport,
    private readonly subscription: string,
  ) {}

  private leaseBody(member: Joined, workId: string, leaseEpoch: number | null) {
    const body: Record<string, unknown> = {
      subscription: this.subscription,
      request_id: randomUUID(),
      member_id: member.memberId,
      member_epoch: member.memberEpoch,
      work_id: workId,
    };
    if (leaseEpoch !== null) body.lease_epoch = leaseEpoch;
    return body;
  }

  async join(memberId: string): Promise<Joined> {
    const body = {
      subscription: this.subscription,
      request_id: randomUUID(),
      member_id: memberId,
    };
    const response = (await this.transport.post("/v1/subscriptions/members/join", body)) as {
      member_epoch: number;
      ownership_epoch?: number;
      tick?: number;
    };
    return {
      memberId,
      memberEpoch: response.member_epoch,
      ownershipEpoch: response.ownership_epoch ?? 0,
      tick: response.tick ?? 0,
    };
  }

  async claim(member: Joined, workId: string, leaseTicks?: number): Promise<WorkLease> {
    return this.lease("/v1/subscriptions/members/claim", member, workId, null, leaseTicks);
  }

  async renew(member: Joined, lease: WorkLease, leaseTicks?: number): Promise<WorkLease> {
    return this.lease(
      "/v1/subscriptions/members/renew",
      member,
      lease.workId,
      lease.leaseEpoch,
      leaseTicks,
    );
  }

  private async lease(
    path: string,
    member: Joined,
    workId: string,
    leaseEpoch: number | null,
    leaseTicks?: number,
  ): Promise<WorkLease> {
    const body = this.leaseBody(member, workId, leaseEpoch);
    if (leaseTicks !== undefined) body.lease_ticks = leaseTicks;
    const response = (await this.transport.post(path, body)) as { lease?: Record<string, unknown> };
    const lease = response.lease;
    if (!lease) {
      throw new Conflict(409, "lease.refused", "work claim was not granted");
    }
    return {
      workId: String(lease.work_id),
      memberId: String(lease.member_id),
      memberEpoch: Number(lease.member_epoch),
      leaseEpoch: Number(lease.lease_epoch),
      expiresAtTick: Number(lease.expires_at_tick ?? 0),
    };
  }

  async release(member: Joined, lease: WorkLease): Promise<void> {
    await this.transport.post(
      "/v1/subscriptions/members/release",
      this.leaseBody(member, lease.workId, lease.leaseEpoch),
    );
  }

  async fetch(member: Joined, lease: WorkLease, limit?: number): Promise<MemberPage> {
    const body = this.leaseBody(member, lease.workId, lease.leaseEpoch);
    if (limit !== undefined) body.limit = limit;
    return wire.memberPage(await this.transport.post("/v1/subscriptions/members/fetch", body));
  }

  /** Commit the fetched frontier; overlapping members are fenced here. */
  async ack(member: Joined, lease: WorkLease, page: MemberPage): Promise<void> {
    const body = this.leaseBody(member, lease.workId, lease.leaseEpoch);
    if (page.cursor !== null) body.cursor = page.cursor;
    body.positions = { ...page.positions };
    await this.transport.post("/v1/subscriptions/members/ack", body);
  }
}

/**
 * Ad-hoc Feed operations: committed record reads, anonymous temporary
 * fetches, and single-shot appends with a caller-supplied writer
 * identity — no named session required.
 */
export class FeedClient {
  constructor(private readonly transport: Transport, private readonly compression = false) {}

  useCompression(enabled = true): FeedClient {
    return new FeedClient(this.transport, enabled);
  }

  /** Committed record history via GET /v1/feeds/records. */
  async records(feed: string, limit?: number, after?: Cursor | null): Promise<FeedRecord[]> {
    let path = "/v1/feeds/records?feed=" + encodeURIComponent(feed);
    if (limit != null) {
      path += "&limit=" + limit;
    }
    if (after != null) {
      path += "&after=" + encodeURIComponent(after);
    }
    return wire.records(await this.transport.get(path));
  }

  /**
   * Anonymous temporary Reader fetch: bounded page after a Cursor,
   * `newOnly` positioning, or `tail` + `waitMs` long-poll.
   */
  async temporaryFetch(
    feed: string,
    options: TemporaryFetchOptions = {},
  ): Promise<TemporaryFetchPage> {
    const body: Record<string, unknown> = { feed };
    if (options.after != null) body.after = options.after;
    if (options.limit != null) body.limit = options.limit;
    if (options.newOnly) body.new_only = true;
    if (options.tail) body.tail = true;
    if (options.waitMs != null) body.wait_ms = options.waitMs;
    if (options.afterEventTimeNs != null) {
      body.after_event_time_ns = options.afterEventTimeNs.toString();
    }
    return wire.temporaryFetchPage(
      await this.transport.post("/v1/readers/temporary/fetch", body),
    );
  }

  /** Ad-hoc append; identical `requestId` retries dedupe. */
  async append(feed: string, record: FeedAppend): Promise<AppendResult> {
    await this.transport.schemaRegistry?.validateResourceWrite(feed, record.key ?? null, record.payload);
    const body = wire.feedAppendRequest(feed, record);
    if (this.compression) body.use_compression = true;
    return wire.appendResult(await this.transport.post("/v1/feeds/append", body));
  }

  /**
   * Bulk-read committed Feed history once, from `start`, delivering each
   * page to `sink` until the current frontier is drained. Returns the
   * number of records delivered. Use {@link WhitewaterClient.subscribe}
   * when the sink should keep receiving.
   *
   * `ReaderStart.now()` loads nothing (the frontier is empty at call
   * time); `cursor`/`timestampNs` resume from that point.
   */
  async load(
    feed: string,
    start: ReaderStart,
    sink: (records: FeedRecord[]) => void | Promise<void>,
  ): Promise<number> {
    const deliver = sink;
    let options = loadFirstPage(start);
    let loaded = 0;
    for (;;) {
      const page = await this.temporaryFetch(feed, options);
      if (page.records.length === 0) return loaded;
      await deliver(page.records);
      loaded += page.records.length;
      options = { after: page.nextCursor, limit: LOAD_PAGE };
    }
  }
}

const LOAD_PAGE = 512;

function loadFirstPage(start: ReaderStart): TemporaryFetchOptions {
  switch (start.kind) {
    case "beginning":
      return { limit: LOAD_PAGE };
    case "now":
      return { newOnly: true };
    case "cursor":
      return { after: start.cursor, limit: LOAD_PAGE };
    case "timestamp":
      return { afterEventTimeNs: start.nanos, limit: LOAD_PAGE };
  }
}

/**
 * A running feed subscription: a named Reader session polled in the
 * background, invoking `onRecords` per fetched page and acknowledging
 * durable progress after each delivered batch.
 *
 * Error policy: transient refusals ({@link Unavailable},
 * {@link AmbiguousResult}) retry after a short pause. {@link StaleSession}
 * — another client opened the same Reader — terminates the subscription
 * rather than fencing back. Any other failure also terminates. Terminal
 * errors reach `onError` and surface on {@link failure}.
 */
export class Subscription {
  private stopped = false;
  private readonly done: Promise<void>;
  private _failure?: WhitewaterError;

  constructor(
    private readonly client: WhitewaterClient,
    private readonly readerName: string,
    private readonly feed: string,
    private readonly start: ReaderStart,
    private readonly capacity: number,
    private readonly onRecords: (records: FeedRecord[]) => void | Promise<void>,
    private readonly onError?: (error: WhitewaterError) => void,
  ) {
    this.done = this.run();
  }

  /** False once the loop has exited (closed or failed). */
  get running(): boolean {
    return !this.stopped;
  }

  /** The terminal error, when the loop stopped on a failure. */
  get failure(): WhitewaterError | undefined {
    return this._failure;
  }

  /** Resolves when the loop exits — the supervised-consumer seam. */
  get settled(): Promise<void> {
    return this.done;
  }

  /** Signal stop, release the Reader session, and await the loop. */
  async close(): Promise<void> {
    this.stopped = true;
    await this.done;
  }

  private async run(): Promise<void> {
    try {
      await this.ensureReader();
      const reader = this.client.reader(this.readerName);
      let session = await this.openWithRetry(reader);
      if (session === null) return;
      try {
        while (!this.stopped) {
          try {
            const page = await reader.fetch(session, this.capacity);
            if (page.records.length > 0) {
              await this.onRecords(page.records);
              if (page.deliveredCursor != null) {
                session = await reader.ack(session, page.deliveredCursor);
              }
            } else {
              await sleep(EMPTY_POLL_MS);
            }
          } catch (error) {
            if (!isRetryable(error)) throw error;
            await sleep(RETRY_MS);
          }
        }
      } finally {
        try {
          await reader.close(session);
        } catch {
          // Session may already be superseded; release is best-effort.
        }
      }
    } catch (error) {
      if (!this.stopped && error instanceof WhitewaterError) {
        this._failure = error;
        this.onError?.(error);
      }
    } finally {
      this.stopped = true;
    }
  }

  /** Declare the Reader when missing; an existing Reader is reused as-is. */
  private async ensureReader(): Promise<void> {
    try {
      await this.client.createReader(this.readerName, this.feed, this.start);
    } catch (error) {
      if (!(error instanceof WhitewaterError && error.isAlreadyExists())) {
        throw error;
      }
    }
  }

  private async openWithRetry(reader: ReaderSessionClient): Promise<ReaderSession | null> {
    while (!this.stopped) {
      try {
        return await reader.open(this.capacity);
      } catch (error) {
        if (!isRetryable(error)) throw error;
        await sleep(RETRY_MS);
      }
    }
    return null;
  }
}

const EMPTY_POLL_MS = 250;
const RETRY_MS = 1_000;

function isRetryable(error: unknown): boolean {
  return error instanceof Unavailable || error instanceof AmbiguousResult;
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

export interface WhitewaterClientOptions {
  apiKey: string;
  endpoints: string[];
  timeoutMs?: number;
  tlsCaPem?: string | Buffer;
  tlsCaCertPath?: string;
}

export class WhitewaterClient {
  /** @internal — byte-level feed ops; app code binds
   * `Domain.feedOps()`/typed `Feed`s through the Domain. */
  readonly feeds: FeedClient;
  /** Shared transport; exposed for low-level/operator calls not yet
   * covered by a typed facade. */
  readonly transport: Transport;

  /** @internal — StateStore declaration/binding; the Domain-first
   * route is `Domain.defineStateStore`/`Domain.stateStore`. */
  readonly stateStores: StateStoresClient;

  constructor(options: WhitewaterClientOptions) {
    this.transport = new Transport(options.endpoints, options.apiKey, options.timeoutMs, options.tlsCaPem, options.tlsCaCertPath);
    this.feeds = new FeedClient(this.transport);
    this.stateStores = new StateStoresClient(this.transport);
  }

  /** Execute a WCL script; returns per-statement results. */
  async wcl(script: string, requestId = randomUUID()): Promise<ControlExecution> {
    const body = { request_id: requestId, script };
    return wire.controlExecution(await this.transport.post("/v1/admin/wcl", body));
  }

  /** Execute typed control commands, e.g. [{ command: "show", kind: "feeds" }]. */
  async commands(
    commands: Array<Record<string, unknown>>,
    requestId = randomUUID(),
  ): Promise<ControlExecution> {
    return wire.controlExecution(
      await this.transport.post("/v1/admin/commands", { request_id: requestId, commands }),
    );
  }

  /** Liveness of the contacted Node. */
  async healthy(): Promise<boolean> {
    const health = (await this.transport.get("/health")) as { status?: string };
    return health?.status === "ok";
  }

  // ---- Pipe lifecycle ---------------------------------------------------------

  /** @internal — bind a declared Pipe via {@link Domain.pipe}
   * instead. */
  pipe(name: string): Pipe {
    return new Pipe(this, name);
  }

  /** @internal — the Domain-scoped route is {@link Domain.pipeInfos}. */
  async pipes(): Promise<PipeInfo[]> {
    const execution = await this.commands([{ command: "show", kind: "pipes" }]);
    return decodePipes(execution.results[0]?.data ?? []);
  }

  // ---- Pipe declaration --------------------------------------------------------

  /** @internal — `DEFINE PIPE ... TO FEED`; declare via
   * {@link Domain.defineForwardPipe}. */
  defineForwardPipe(
    name: string,
    subscription: string,
    outputFeed: string,
  ): Promise<ControlExecution> {
    return this.commands([
      {
        command: "define_pipe",
        name: dotted(name),
        subscription: dotted(subscription),
        output_feed: dotted(outputFeed),
        operation: PipeOperation.forward().toWire(),
      },
    ]);
  }

  /** @internal — `DEFINE PIPE ... ENRICH`; declare via
   * {@link Domain.defineEnrichPipe}. */
  defineEnrichPipe(
    name: string,
    subscription: string,
    outputFeed: string,
    store: string,
    operation: PipeOperation,
    quarantineFeed?: string,
  ): Promise<ControlExecution> {
    if (operation?.operation !== "enrich") {
      throw new Error("enrich pipes take PipeOperation.enrich(...)");
    }
    const command: Record<string, unknown> = {
      command: "define_pipe",
      name: dotted(name),
      subscription: dotted(subscription),
      output_feed: dotted(outputFeed),
      output_store: dotted(store),
      operation: operation.toWire(),
    };
    if (quarantineFeed !== undefined) {
      command.quarantine_feed = dotted(quarantineFeed);
    }
    return this.commands([command]);
  }

  /** @internal — `DEFINE PIPE ... TO STATESTORE`; declare via
   * {@link Domain.defineWindowPipe}. */
  defineWindowPipe(
    name: string,
    subscription: string,
    outputStore: string,
    operation: PipeOperation,
    emitFeed?: string,
  ): Promise<ControlExecution> {
    if (operation?.operation !== "window") {
      throw new Error("window pipes take PipeOperation.window(...)");
    }
    const command: Record<string, unknown> = {
      command: "define_pipe",
      name: dotted(name),
      subscription: dotted(subscription),
      output_store: dotted(outputStore),
      operation: operation.toWire(),
    };
    if (emitFeed !== undefined) {
      command.emit_feed = dotted(emitFeed);
    }
    return this.commands([command]);
  }

  // ---- Index queries ------------------------------------------------------------

  /** @internal — query a replicated Index via
   * {@link Domain.queryIndex}. */
  async queryIndex(
    index: string,
    predicate: IndexPredicate,
    options: { limit?: number; strict?: boolean; waitMs?: number } = {},
  ): Promise<IndexPage> {
    const body: Record<string, unknown> = {
      index: dotted(index),
      ...predicateFields(predicate),
      strict: options.strict ?? false,
    };
    if (options.limit !== undefined) body.limit = options.limit;
    if (options.waitMs !== undefined) body.wait_ms = options.waitMs;
    return decodeIndexPage(await this.transport.post("/v1/indexes/query", body));
  }

  // ---- Demand observability -------------------------------------------------------

  private async demand(surface: string, resourceKey: string, nameField: string) {
    return decodeDemandReport(
      await this.transport.get(`/v1/admin/demand/${surface}`),
      resourceKey,
      nameField,
    );
  }

  /** `GET /v1/admin/demand/feeds` — per-Feed append/read attribution. */
  demandFeeds() {
    return this.demand("feeds", "feeds", "feed");
  }

  /** `GET /v1/admin/demand/readers` — per-Reader request/fetch/ack counters. */
  demandReaders() {
    return this.demand("readers", "readers", "reader");
  }

  /** `GET /v1/admin/demand/subscriptions` — per-Subscription counters. */
  demandSubscriptions() {
    return this.demand("subscriptions", "subscriptions", "subscription");
  }

  /** `GET /v1/admin/demand/indexes` — per-Index query counters. */
  demandIndexes() {
    return this.demand("indexes", "indexes", "index");
  }

  /** `GET /v1/admin/demand/pipes` — per-Pipe drive/apply/failure counters. */
  demandPipes() {
    return this.demand("pipes", "pipes", "pipe");
  }

  /** `GET /v1/admin/demand/hot-keys` — dominant-Key evidence across
   * Feeds. A strictly ordered hot Key is never parallelized: the
   * honest signal is to spread or shed load for the Key. */
  async hotKeys(): Promise<HotKey[]> {
    return decodeHotKeys(await this.transport.get("/v1/admin/demand/hot-keys"));
  }

  // ---- Resource management ---------------------------------------------------
  // Typed convenience over {@link wcl}: each method builds one WCL statement
  // and executes it. Names are validated before interpolation, so a bad value
  // fails locally rather than reaching the Control Plane.

  /** `CREATE DOMAIN <name>` */
  /** `SET SCHEMA ON DOMAIN <name>` — the Domain's inherited default. */
  async setDomainSchema(domain: string, schema: FeedSchema): Promise<ControlExecution> {
    return this.commands([{
      command: "set_schema",
      scope: { kind: "domain", name: dotted(domain) },
      schema: feedSchemaToWire(schema),
    }]);
  }

  /** @internal — `SET SCHEMA ON FEED`; use
   * {@link Domain.setFeedSchema}. */
  async setFeedSchema(feed: string, schema: FeedSchema): Promise<ControlExecution> {
    return this.commands([{
      command: "set_schema",
      scope: { kind: "feed", name: dotted(feed) },
      schema: feedSchemaToWire(schema),
    }]);
  }

  /** `DROP SCHEMA ON DOMAIN <name>` — clears the declared default. */
  async clearDomainSchema(domain: string): Promise<ControlExecution> {
    return this.commands([{
      command: "clear_schema",
      scope: { kind: "domain", name: dotted(domain) },
    }]);
  }

  /** @internal — `DROP SCHEMA ON FEED`; use
   * {@link Domain.clearFeedSchema}. */
  async clearFeedSchema(feed: string): Promise<ControlExecution> {
    return this.commands([{
      command: "clear_schema",
      scope: { kind: "feed", name: dotted(feed) },
    }]);
  }

  /** `CREATE DOMAIN <name>` — returns the Domain handle so every
   * resource hangs off it: `await client.createDomain("pipes")` then
   * `pipes.createFeed("orders")`. */
  createDomain(name: string): Promise<Domain> {
    const checked = dotted(name); // invalid names fail synchronously
    return this.wcl(`CREATE DOMAIN ${checked}`).then(() => this.domain(name));
  }

  /** @internal — `CREATE FEED`; use {@link Domain.createFeed}. */
  createFeed(name: string): Promise<ControlExecution> {
    return this.wcl(`CREATE FEED ${dotted(name)}`);
  }

  /** @internal — `CREATE WRITER`; use {@link Domain.createWriter}
   * (fluent builder) or {@link Domain.createWriterFeed} (raw). */
  createWriter(name: string, feed: string): Promise<ControlExecution>;
  /** @internal */
  createWriter<K, V>(domain: Domain, feed: Feed<K, V> | string): WriterBuilder<K, V>;
  /** @internal */
  createWriter<K, V>(
    nameOrDomain: string | Domain,
    feed: Feed<K, V> | string,
  ): Promise<ControlExecution> | WriterBuilder<K, V> {
    if (nameOrDomain instanceof Domain) {
      return new WriterBuilder<K, V>(this, nameOrDomain, asFeed(nameOrDomain, feed));
    }
    const rName = resource(nameOrDomain);
    const fName = dotted(feed as string);
    this.transport.schemaRegistry.registerWriterFeed(rName, fName);
    return this.wcl(`CREATE WRITER ${rName} TO ${fName}`);
  }

  /** @internal — `CREATE READER`; use {@link Domain.createReader}
   * (fluent builder) or {@link Domain.createReaderFeed} (raw). */
  createReader(
    name: string,
    feed: string,
    start?: ReaderStart,
  ): Promise<ControlExecution>;
  /** @internal */
  createReader<K, V>(domain: Domain, feed: Feed<K, V> | string): ReaderBuilder<K, V>;
  /** @internal */
  createReader<K, V>(
    nameOrDomain: string | Domain,
    feed: Feed<K, V> | string,
    start: ReaderStart = readerStart.beginning(),
  ): Promise<ControlExecution> | ReaderBuilder<K, V> {
    if (nameOrDomain instanceof Domain) {
      const builder = new ReaderBuilder<K, V>(this, nameOrDomain, asFeed(nameOrDomain, feed));
      return builder;
    }
    return this.wcl(
      `CREATE READER ${resource(nameOrDomain)} FROM ${dotted(feed as string)} START AT ${readerStart.wcl(start)}`,
    );
  }

  // ---- strongly-typed Domains ---------------------------------------------
  // A Domain owns every Feed it prefixes (shop owns shop.orders) — and
  // the Domain is the only front door: every Feed, Writer, Reader,
  // Subscription, Pipe, StateStore, and Index hangs off it:
  //
  //   const shop = await client.getDomain("shop");
  //   const reader = await shop.createReader("orders")
  //     .readerId("fulfillment")
  //     .readerStartPoint(ReaderStart.BEGINNING)
  //     .open();

  /** A lazy {@link Domain} handle — no I/O until a catalog accessor
   * runs; {@link Domain.feed} name composition stays free. */
  domain(name: string): Domain {
    return new Domain(this, name);
  }

  /** {@link domain} plus an immediate snapshot load — verifies the
   * Domain exists now. */
  getDomain(name: string): Promise<Domain> {
    return this.domain(name).refresh();
  }

  /** @internal — `CREATE SUBSCRIPTION`; use
   * {@link Domain.createSubscription}. */
  createSubscription(
    name: string,
    feed: string,
    start: ReaderStart = readerStart.beginning(),
  ): Promise<ControlExecution> {
    return this.wcl(
      `CREATE SUBSCRIPTION ${resource(name)} FROM ${dotted(feed)} START AT ${readerStart.wcl(start)}`,
    );
  }

  /** `CREATE ROLE <name>` */
  createRole(name: string): Promise<ControlExecution> {
    return this.wcl(`CREATE ROLE ${resource(name)}`);
  }

  /** @internal — `OPEN WRITER SESSION`; use
   * {@link Domain.openWriterSession}. */
  openWriterSession(writer: string): Promise<ControlExecution> {
    return this.wcl(`OPEN WRITER SESSION ${resource(writer)}`);
  }

  /** @internal — `SEEK READER`; use {@link Domain.seekReader}. */
  seekReader(reader: string, start: ReaderStart): Promise<ControlExecution> {
    return this.wcl(`SEEK READER ${resource(reader)} TO ${readerStart.wcl(start)}`);
  }

  /** `DESCRIBE <kind> <name>` */
  describeDomain(name: string): Promise<ControlExecution> {
    return this.describe("DOMAIN", name, true);
  }
  /** @internal — use `Domain.describeFeed`. */
  describeFeed(name: string): Promise<ControlExecution> {
    return this.describe("FEED", name, true);
  }
  /** @internal — use `Domain.describeWriter`. */
  describeWriter(name: string): Promise<ControlExecution> {
    return this.describe("WRITER", name, false);
  }
  /** @internal — use `Domain.describeReader`. */
  describeReader(name: string): Promise<ControlExecution> {
    return this.describe("READER", name, false);
  }
  /** @internal — use `Domain.describeSubscription`. */
  describeSubscription(name: string): Promise<ControlExecution> {
    return this.describe("SUBSCRIPTION", name, false);
  }
  describeRole(name: string): Promise<ControlExecution> {
    return this.describe("ROLE", name, false);
  }

  /** `RENAME <kind> <current> TO <new>` — feed/domain names must be dotted. */
  renameDomain(current: string, renamed: string): Promise<ControlExecution> {
    return this.rename("DOMAIN", current, renamed, true);
  }
  /** @internal — use `Domain.renameFeed`. */
  renameFeed(current: string, renamed: string): Promise<ControlExecution> {
    return this.rename("FEED", current, renamed, true);
  }
  /** @internal — use `Domain.renameWriter`. */
  renameWriter(current: string, renamed: string): Promise<ControlExecution> {
    return this.rename("WRITER", current, renamed, false);
  }
  /** @internal — use `Domain.renameReader`. */
  renameReader(current: string, renamed: string): Promise<ControlExecution> {
    return this.rename("READER", current, renamed, false);
  }
  /** @internal — use `Domain.renameSubscription`. */
  renameSubscription(current: string, renamed: string): Promise<ControlExecution> {
    return this.rename("SUBSCRIPTION", current, renamed, false);
  }
  renameRole(current: string, renamed: string): Promise<ControlExecution> {
    return this.rename("ROLE", current, renamed, false);
  }

  /** `DROP <kind> <name>` */
  dropDomain(name: string): Promise<ControlExecution> {
    return this.drop("DOMAIN", name, true);
  }
  /** @internal — use `Domain.dropFeed`. */
  dropFeed(name: string): Promise<ControlExecution> {
    return this.drop("FEED", name, true);
  }
  /** @internal — use `Domain.dropWriter`. */
  dropWriter(name: string): Promise<ControlExecution> {
    return this.drop("WRITER", name, false);
  }
  /** @internal — use `Domain.dropReader`. */
  dropReader(name: string): Promise<ControlExecution> {
    return this.drop("READER", name, false);
  }
  /** @internal — use `Domain.dropSubscription`. */
  dropSubscription(name: string): Promise<ControlExecution> {
    return this.drop("SUBSCRIPTION", name, false);
  }
  dropRole(name: string): Promise<ControlExecution> {
    return this.drop("ROLE", name, false);
  }

  /** `SHOW <kind>` — rows live in `results[0].data`. */
  listDomains(): Promise<ControlExecution> {
    return this.wcl("SHOW DOMAINS");
  }
  /** @internal — the Domain's catalog accessors scope the rows. */
  listFeeds(): Promise<ControlExecution> {
    return this.wcl("SHOW FEEDS");
  }
  /** @internal — the Domain's catalog accessors scope the rows. */
  listWriters(): Promise<ControlExecution> {
    return this.wcl("SHOW WRITERS");
  }
  /** @internal — the Domain's catalog accessors scope the rows. */
  listReaders(): Promise<ControlExecution> {
    return this.wcl("SHOW READERS");
  }
  /** @internal — the Domain's catalog accessors scope the rows. */
  listSubscriptions(): Promise<ControlExecution> {
    return this.wcl("SHOW SUBSCRIPTIONS");
  }
  listRoles(): Promise<ControlExecution> {
    return this.wcl("SHOW ROLES");
  }
  listGrants(): Promise<ControlExecution> {
    return this.wcl("SHOW GRANTS");
  }

  private describe(kind: string, name: string, dottedName: boolean): Promise<ControlExecution> {
    return this.wcl(`DESCRIBE ${kind} ${dottedName ? dotted(name) : resource(name)}`);
  }

  private rename(
    kind: string,
    current: string,
    renamed: string,
    dottedName: boolean,
  ): Promise<ControlExecution> {
    const check = dottedName ? dotted : resource;
    return this.wcl(`RENAME ${kind} ${check(current)} TO ${check(renamed)}`);
  }

  private drop(kind: string, name: string, dottedName: boolean): Promise<ControlExecution> {
    return this.wcl(`DROP ${kind} ${dottedName ? dotted(name) : resource(name)}`);
  }

  /** @internal — bind a named-Writer session via
   * {@link Domain.writer}. */
  writer(name: string, sessionEpoch: number): WriterSessionClient {
    return new WriterSessionClient(this.transport, name, sessionEpoch);
  }

  /** @internal — bind a codec-bound `Feed` inside a Domain via
   * {@link Domain.feed} instead. */
  feed(name: string): Feed<string, string>;
  /** @internal */
  feed<V>(name: string, valueCodec: Codec<V>): Feed<string, V>;
  /** @internal */
  feed<K, V>(name: string, keyCodec: Codec<K>, valueCodec: Codec<V>): Feed<K, V>;
  feed<K, V>(name: string, a?: Codec<K> | Codec<V>, b?: Codec<V>): Feed<K, V> | Feed<string, V> | Feed<string, string> {
    const keyCodec = b !== undefined ? (a as Codec<K>) : (codecs.utf8() as unknown as Codec<K>);
    const valueCodec = (b ?? a ?? codecs.utf8()) as Codec<V>;
    return new Feed<K, V>(this, dotted(name), keyCodec, valueCodec);
  }

  /** @internal — bind a codec-bound `Store` inside a Domain via
   * {@link Domain.store} instead. */
  store(name: string): Store<string, string>;
  /** @internal */
  store<V>(name: string, valueCodec: Codec<V>): Store<string, V>;
  /** @internal */
  store<K extends SimpleStoreKey, V>(name: string, keyCodec: Codec<K>, valueCodec: Codec<V>): Store<K, V>;
  store<K extends SimpleStoreKey, V>(name: string, a?: Codec<K> | Codec<V>, b?: Codec<V>): Store<K, V> | Store<string, V> | Store<string, string> {
    const bound = StateStore.bound(this.transport, name);
    const keyCodec = b !== undefined ? (a as Codec<K>) : (codecs.utf8() as unknown as Codec<K>);
    const valueCodec = (b ?? a ?? codecs.utf8()) as Codec<V>;
    return Store.bind(bound, keyCodec, valueCodec);
  }

  /** @internal — bind a named-Reader session via
   * {@link Domain.reader}. */
  reader(name: string): ReaderSessionClient {
    return new ReaderSessionClient(this.transport, name);
  }

  /** @internal — bind the member client via
   * {@link Domain.memberClient}. */
  subscriptionMember(subscription: string): SubscriptionMemberClient {
    return new SubscriptionMemberClient(this.transport, subscription);
  }

  /** @internal — subscribe durably via {@link Domain.subscribe} or
   * {@link Feed.subscribe}. */
  subscribe(
    reader: string,
    feed: string,
    start: ReaderStart,
    onRecords: (records: FeedRecord[]) => void | Promise<void>,
    onError?: (error: WhitewaterError) => void,
    maxPageSize = SUBSCRIBE_CAPACITY,
  ): Subscription {
    return new Subscription(
      this,
      reader,
      feed,
      start,
      maxPageSize,
      onRecords,
      onError,
    );
  }

  /** @internal — the byte-level StateStore facade; the Domain-first
   * route is {@link Domain.stateStore}. */
  stateStore(name: string): StateStore {
    return StateStore.bound(this.transport, name);
  }

  get schemas() {
    return this.transport.schemaRegistry;
  }

  updateSchema(
    resourceName: string,
    definition: string,
    target: import("./schema-registry.js").SchemaTarget,
    type: import("./schema-registry.js").SchemaType,
    compatibility?: import("./schema-registry.js").SchemaCompatibility,
  ) {
    return this.transport.schemaRegistry.updateSchema(
      resourceName,
      definition,
      target,
      type,
      compatibility,
    );
  }

  getSchema(resourceName: string, target: import("./schema-registry.js").SchemaTarget) {
    return this.transport.schemaRegistry.getSchema(resourceName, target);
  }

  listSchemas() {
    return this.transport.schemaRegistry.listSchemas();
  }

  checkSchemaCompatibility(
    resourceName: string,
    definition: string,
    target: import("./schema-registry.js").SchemaTarget,
    type: import("./schema-registry.js").SchemaType,
  ) {
    return this.transport.schemaRegistry.checkCompatibility(resourceName, definition, target, type);
  }

  updateSchemaCompatibility(
    resourceName: string,
    target: import("./schema-registry.js").SchemaTarget,
    compatibility: import("./schema-registry.js").SchemaCompatibility,
  ) {
    return this.transport.schemaRegistry.updateCompatibility(resourceName, target, compatibility);
  }

  linkSchema(
    sourceResource: string,
    sourceTarget: import("./schema-registry.js").SchemaTarget,
    linkedResource: string,
    linkedTarget: import("./schema-registry.js").SchemaTarget,
  ) {
    return this.transport.schemaRegistry.linkSchema(sourceResource, sourceTarget, linkedResource, linkedTarget);
  }

  unlinkSchema(
    sourceResource: string,
    sourceTarget: import("./schema-registry.js").SchemaTarget,
    linkedResource: string,
    linkedTarget: import("./schema-registry.js").SchemaTarget,
  ) {
    return this.transport.schemaRegistry.unlinkSchema(sourceResource, sourceTarget, linkedResource, linkedTarget);
  }

  async replicateSchemaTo(
    targetClient: WhitewaterClient,
    sourceCluster: string,
    resourceName: string,
    target: import("./schema-registry.js").SchemaTarget,
  ) {
    const entry = await this.getSchema(resourceName, target);
    if (!entry) throw new Refused(404, "schema.not_found", `Schema not found for ${resourceName}|${target}`);
    return targetClient.schemas.replicateEntry(entry, sourceCluster);
  }

  removeSchema(resourceName: string, target: import("./schema-registry.js").SchemaTarget) {
    return this.transport.schemaRegistry.removeSchema(resourceName, target);
  }

  refreshSchemas(): void {
    this.transport.schemaRegistry.refreshCache();
  }
}

/**
 * A thin facade over one node-side StateStore — the durable RF3 + Fjall
 * store on the Nodes is the only store; this object holds no rows.
 * Declare it with named keys, then put/get/delete/iterate:
 *
 * ```ts
 * const accounts = await client.createDomain("accounts");
 * const spec = StateStore.named("employees")
 *   .addUniqueKey("passport").addNonUniqueKey("department");
 * const store = await accounts.defineStateStore(spec);
 *
 * await store.put(Buffer.from("user-1"), Buffer.from("profile-1"),
 *   { passport: "P111", department: "eng" });
 * const row = await store.get(Buffer.from("user-1"));       // StoreRow | null
 * const rows = await store.getBy("department", "eng");      // every match
 * for await (const r of store.iterate()) { }                // key-ordered pages
 * await store.clear();
 * ```
 *
 * `addKey` records declaration intent used by `define`; it does not
 * mutate an already-declared store (named keys are declared at
 * creation). Named values are typed scalars — string, number/bigint,
 * boolean, Buffer, or null; an array value carries one typed value per
 * posting component.
 */
export class StateStore {
  /** Named secondary keys per store; matches the server declaration budget. */
  static readonly MAX_NAMED_KEYS = MAX_NAMED_KEYS;
  private static readonly declaredDefaultKeys = new Map<string, string>();

  /** @internal */
  static registerDefaultKey(storeName: string, defaultKey: string): void {
    if (storeName && defaultKey && defaultKey.trim()) {
      StateStore.declaredDefaultKeys.set(dotted(storeName), defaultKey);
    }
  }

  private readonly declaredKeys: NamedKey[] = [];
  private defaultKeyName?: string;

  private constructor(
    private transport: Transport | null,
    readonly name: string,
  ) {}

  /** An unbound declaration spec for {@link StateStoresClient.define}. */
  static named(name: string): StateStore {
    return new StateStore(null, dotted(name));
  }

  /** @internal */
  static bound(transport: Transport, name: string): StateStore {
    if (transport.schemaRegistry && (name.trim().toLowerCase() === "whitewater.schema.registry" || name.trim().toLowerCase() === "schema.registry" || name.trim().toLowerCase() === "schema-registry")) {
      throw new Error("whitewater.schema.registry is an internal schema registry store; use updateSchema / getSchema / listSchemas");
    }
    return new StateStore(transport, dotted(name));
  }

  /** Declare a named secondary key for `define` (at most MAX_NAMED_KEYS).
   * `extractor` declares how replay projects each source-Feed record to
   * this key's values — required on feed-sourced stores, refused on
   * manual ones. */
  addKey(namedKey: string, unique = false, extractor?: StoreExtractor): this {
    if (!namedKey || !namedKey.trim()) throw new Error("named key is required");
    if (this.declaredKeys.some((k) => k.name === namedKey)) {
      throw new Error(`duplicate named key: ${namedKey}`);
    }
    if (this.declaredKeys.length >= StateStore.MAX_NAMED_KEYS) {
      throw new Error(`a StateStore declares at most ${StateStore.MAX_NAMED_KEYS} named keys`);
    }
    this.declaredKeys.push({ name: namedKey, unique, extractor });
    return this;
  }

  /** Declare a **unique** named key — one value resolves to at most one
   * primary row (`addKey(namedKey, true, extractor)`). */
  addUniqueKey(namedKey: string, extractor?: StoreExtractor): this {
    return this.addKey(namedKey, true, extractor);
  }

  /** Declare a **non-unique** named key — one value lists every matching
   * primary row (`addKey(namedKey, false, extractor)`). */
  addNonUniqueKey(namedKey: string, extractor?: StoreExtractor): this {
    return this.addKey(namedKey, false, extractor);
  }

  get namedKeys(): NamedKey[] {
    return [...this.declaredKeys];
  }

  private boundTransport(): Transport {
    if (!this.transport) {
      throw new Error(
        "unbound StateStore spec — pass it to client.stateStores.define() " +
          "or get a bound facade via client.stateStore(name)",
      );
    }
    return this.transport;
  }

  /** @internal */
  bind(transport: Transport): this {
    this.transport = transport;
    return this;
  }

  /** Bind the default secondary-key name used when a single `string` is passed to {@link put}. */
  withDefaultKey(defaultKeyName: string): this {
    if (!defaultKeyName || !defaultKeyName.trim()) {
      throw new Error("defaultKeyName must not be blank");
    }
    this.defaultKeyName = defaultKeyName;
    return this;
  }

  private resolveDefaultKeyName(): string {
    return (
      this.defaultKeyName ??
      (this.declaredKeys.length > 0 ? this.declaredKeys[0].name : undefined) ??
      StateStore.declaredDefaultKeys.get(this.name) ??
      "default"
    );
  }

  /** Insert or replace one row. `named` accepts a {@link StoreKeySet}, a
   * builder callback, a single `string` default key, or a raw record. */
  async put(
    key: Buffer | string,
    payload: Buffer | string,
    named?:
      | Record<string, StoreValue | StoreValue[]>
      | StoreKeySet
      | ((k: GenericStoreKeySet) => void)
      | string,
    mutationId = randomUUID(),
    metadata?: Record<string, Buffer | string>,
  ): Promise<MutationResult> {
    let record: Record<string, StoreValue | StoreValue[]> | undefined;
    if (typeof named === "function") {
      const ks = new GenericStoreKeySet();
      named(ks);
      record = ks.toRecord();
    } else if (typeof named === "string") {
      record = { [this.resolveDefaultKeyName()]: named };
    } else if (isStoreKeySet(named)) {
      record = named.toRecord();
    } else {
      record = named;
    }
    const kBuf = keyBytes(key);
    const pBuf = keyBytes(payload);
    await this.boundTransport().schemaRegistry?.validateResourceWrite(this.name, kBuf, pBuf);
    const op: Record<string, unknown> = {
      kind: "put_row",
      key_base64: kBuf.toString("base64"),
      payload_base64: pBuf.toString("base64"),
    };
    if (record && Object.keys(record).length > 0) op.named = wire.namedValues(record);
    if (metadata && Object.keys(metadata).length > 0) {
      const wireMetadata: Record<string, string> = {};
      for (const [name, value] of Object.entries(metadata)) {
        wireMetadata[name] = keyBytes(value).toString("base64");
      }
      op.metadata_base64 = wireMetadata;
    }
    return wire.mutationResult(
      await this.boundTransport().post("/v1/state-stores/mutate", {
        store: this.name,
        mutation_id: mutationId,
        op,
      }),
    );
  }

  /** Primary-key read with freshness evidence on the returned row; null
   * when absent. `strict` bounded-waits for the serving replica to apply
   * its committed frontier rather than answering stale. */
  async get(
    key: Buffer | string,
    options: { strict?: boolean; waitMs?: number } = {},
  ): Promise<StoreRow | null> {
    const response = (await this.boundTransport().post("/v1/state-stores/lookup", {
      store: this.name,
      key_base64: keyBytes(key).toString("base64"),
      strict: options.strict ?? false,
      ...(options.waitMs != null ? { wait_ms: options.waitMs } : {}),
    })) as Record<string, unknown>;
    if (response.found !== true) return null;
    const row: StoreRow = {
      key: keyBytes(key),
      payload: Buffer.from(String(response.payload_base64 ?? ""), "base64"),
      freshness: wire.storeFreshness(response),
    };
    if (response.applied_cursor != null) row.appliedCursor = String(response.applied_cursor);
    const lookupMetadata = wire.rowMetadataPublic(response);
    if (lookupMetadata) row.metadata = lookupMetadata;
    const lookupCreated = wire.rowTimestampNsPublic(response, "created_at_ns");
    if (lookupCreated != null) row.createdAtNs = lookupCreated;
    const lookupUpdated = wire.rowTimestampNsPublic(response, "updated_at_ns");
    if (lookupUpdated != null) row.updatedAtNs = lookupUpdated;
    const lookupCount = wire.rowUpdateCountPublic(response);
    if (lookupCount != null) row.updateCount = lookupCount;
    return row;
  }

  /** Named-key lookup: every primary row the value points at, plus the
   * serving replica's freshness evidence. */
  async getBy(
    namedKey: string,
    value: StoreValue | StoreValue[],
    options: { limit?: number; strict?: boolean; waitMs?: number } = {},
  ): Promise<StoreRows> {
    const values = Array.isArray(value) ? value : [value];
    return wire.storeRows(
      await this.boundTransport().post("/v1/state-stores/get-by", {
        store: this.name,
        named_key: namedKey,
        values: values.map(wire.indexValue),
        strict: options.strict ?? false,
        ...(options.limit != null ? { limit: options.limit } : {}),
        ...(options.waitMs != null ? { wait_ms: options.waitMs } : {}),
      }),
    );
  }

  /** Remove the row and its named postings. */
  async delete(key: Buffer | string, mutationId = randomUUID()): Promise<MutationResult> {
    return wire.mutationResult(
      await this.boundTransport().post("/v1/state-stores/mutate", {
        store: this.name,
        mutation_id: mutationId,
        op: { kind: "delete_row", key_base64: keyBytes(key).toString("base64") },
      }),
    );
  }

  /** One bounded iteration page in primary-key order — the same row set
   * replica transfer serves, pinned to `pinnedSeq`. */
  async page(afterKey?: Buffer, limit?: number): Promise<StorePage> {
    return wire.storePage(
      await this.boundTransport().post("/v1/state-stores/iterate", {
        store: this.name,
        ...(afterKey ? { after_key_base64: afterKey.toString("base64") } : {}),
        ...(limit != null ? { limit } : {}),
      }),
    );
  }

  /** Async-iterate every row in primary-key order across bounded pages. */
  async *iterate(limit?: number): AsyncGenerator<StoreRow> {
    let after: Buffer | undefined;
    for (;;) {
      const page = await this.page(after, limit);
      for (const row of page.rows) yield row;
      if (!page.nextKey) return;
      after = page.nextKey;
    }
  }

  /** Empty the store as one journaled mutation — durable and idempotent
   * under `mutationId` retries. */
  async clear(mutationId = randomUUID()): Promise<MutationResult> {
    return wire.mutationResult(
      await this.boundTransport().post("/v1/state-stores/clear", {
        store: this.name,
        mutation_id: mutationId,
      }),
    );
  }

  /** Tombstone the store: the name cannot be recreated and every data
   * path refuses. Applied rows remain on replicas until reclaim. */
  async drop(requestId?: string): Promise<ControlExecution> {
    return wire.controlExecution(
      await this.boundTransport().post("/v1/admin/commands", {
        ...(requestId ? { request_id: requestId } : {}),
        commands: [{ command: "drop", kind: "state_store", name: this.name }],
      }),
    );
  }
}

function keyBytes(value: Buffer | string): Buffer {
  return typeof value === "string" ? Buffer.from(value, "utf8") : value;
}

/** Collection-level StateStore operations: declaration and drop. Row
 * operations live on the bound {@link StateStore} facade returned by
 * `client.stateStore(name)`. */
export class StateStoresClient {
  constructor(private readonly transport: Transport) {}

  /**
   * Declare `spec` on the Control Plane and return it bound to this
   * client. `source` names a same-Domain Feed the store materializes
   * from; omitted means a manual store. Feed-sourced named keys must
   * each declare an `extractor` so replay can project typed values;
   * extractors on a manual store are refused.
   */
  async define(spec: StateStore, source?: string, requestId?: string): Promise<StateStore> {
    if (!(spec instanceof StateStore)) {
      throw new Error("define() takes a StateStore spec — use StateStore.named(name)");
    }
    if (spec.name.toLowerCase() === "whitewater.schema.registry" || spec.name.toLowerCase() === "schema.registry") {
      throw new Error("whitewater.schema.registry is an internal schema registry store and cannot be registered directly");
    }
    if (!source && spec.namedKeys.some((k) => k.extractor !== undefined)) {
      throw new Error(
        "named-key extractors apply to feed-sourced StateStores; " +
          "manual stores take named values on each put",
      );
    }
    if (source && spec.namedKeys.some((k) => k.extractor === undefined)) {
      throw new Error(
        "feed-sourced named keys require an extractor " +
          "(Extractor.recordKey()/metadata()/json())",
      );
    }
    await this.transport.post("/v1/admin/commands", {
      ...(requestId ? { request_id: requestId } : {}),
      commands: [
        {
          command: "define_state_store",
          name: spec.name,
          source: source ? { kind: "feed", feed: dotted(source) } : { kind: "manual" },
          named_keys: spec.namedKeys.map((k) => ({
            name: k.name,
            unique: k.unique,
            ...(k.extractor ? { extractor: k.extractor } : {}),
          })),
        },
      ],
    });
    if (spec.namedKeys.length > 0) {
      StateStore.registerDefaultKey(spec.name, spec.namedKeys[0].name);
    }
    return spec.bind(this.transport);
  }

  /** Tombstone the named store. */
  async drop(name: string, requestId?: string): Promise<ControlExecution> {
    return StateStore.bound(this.transport, name).drop(requestId);
  }
}

/** Default records per page for consumers, subscriptions and Reader
 * builders. Each page costs a durable progress commit, so small pages cap
 * throughput; smaller pages only narrow replay after a crash. */
export const DEFAULT_MAX_PAGE_SIZE = 1000;
const SUBSCRIBE_CAPACITY = DEFAULT_MAX_PAGE_SIZE;

/** Lowercase dotted names: `^[a-z][a-z0-9]*(\.[a-z][a-z0-9]*)*$`, ≤512 bytes. */
function dotted(name: string): string {
  if (
    name.length > 512 ||
    name.startsWith(".") ||
    name.endsWith(".") ||
    !/^[a-z][a-z0-9]*(\.[a-z][a-z0-9]*)*$/.test(name)
  ) {
    throw new Error(`invalid dotted name: ${name}`);
  }
  return name;
}

/** Resource names (writers, readers, subscriptions, roles) share the
 * same dotted grammar the server validates. */
function resource(name: string): string {
  return dotted(name);
}
