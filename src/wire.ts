/**
 * Wire codec: the only place request/response shapes are interpreted.
 *
 * Binary fields are base64; signed 64-bit nanoseconds are decimal
 * strings decoded into `bigint`; UUIDs serialize as lowercase
 * hyphenated strings; `metadata` maps to `metadata_base64` entries.
 */

import type {
  AppendResult,
  ControlExecution,
  Cursor,
  FeedAppend,
  FeedRecord,
  MemberPage,
  MutationResult,
  ReaderPage,
  ReaderSession,
  ServerFeedback,
  StoreFreshness,
  StorePage,
  StoreRow,
  StoreRows,
  StoreValue,
  TemporaryFetchPage,
} from "./models.js";
import { Cursor as CursorOf } from "./models.js";

type Json = Record<string, unknown>;

const asObj = (v: unknown): Json => (v && typeof v === "object" ? (v as Json) : {});
const str = (v: unknown): string => (v == null ? "" : String(v));

export function appendRequest(
  requestId: string,
  writer: string,
  sessionEpoch: number,
  key: Buffer | null,
  payload: Buffer,
  eventTimeNs: bigint | null,
  metadata: Record<string, Buffer>,
): Json {
  const body: Json = {
    request_id: requestId,
    writer,
    session_epoch: sessionEpoch,
    payload_base64: payload.toString("base64"),
    metadata_base64: Object.fromEntries(
      Object.entries(metadata).map(([k, v]) => [k, v.toString("base64")]),
    ),
  };
  if (key !== null) body.key_base64 = key.toString("base64");
  if (eventTimeNs !== null) body.event_time_ns = eventTimeNs.toString(10);
  return body;
}

export function feedback(node: unknown): ServerFeedback {
  const n = asObj(node);
  return {
    recommendedBatchCount: Number(n.recommended_batch_count ?? 0),
    recommendedBatchBytes: Number(n.recommended_batch_bytes ?? 0),
    pressure: Number(n.pressure ?? 0),
    retryAfterMs: Number(n.retry_after_ms ?? 0),
    maxFrameBytes: Number(n.max_frame_bytes ?? 0),
    hotKey: Boolean(n.hot_key ?? false),
    routeEpoch: Number(n.route_epoch ?? 0),
    queueDepth: Number(n.queue_depth ?? 0),
    commitLatencyUs: Number(n.commit_latency_us ?? 0),
  };
}

export function appendResult(node: unknown): AppendResult {
  const n = asObj(node);
  return {
    messageId: str(n.message_id),
    cursor: CursorOf.of(str(n.cursor)) as Cursor,
    deduplicated: Boolean(n.deduplicated ?? false),
    feedback: feedback(n.feedback),
  };
}

export function record(node: unknown): FeedRecord {
  const n = asObj(node);
  const metadata: Record<string, Buffer> = {};
  for (const [k, v] of Object.entries(asObj(n.metadata_base64))) {
    metadata[k] = Buffer.from(str(v), "base64");
  }
  return {
    cursor: CursorOf.of(str(n.cursor)) as Cursor,
    messageId: str(n.message_id),
    producerId: str(n.producer_id),
    sequence: Number(n.sequence ?? 0),
    eventTimeNs: BigInt(str(n.event_time_ns)),
    ingestTimeNs: BigInt(str(n.ingest_time_ns)),
    key: n.key_base64 == null ? null : Buffer.from(str(n.key_base64), "base64"),
    payload: Buffer.from(str(n.payload_base64), "base64"),
    metadata,
  };
}

export function records(node: unknown): FeedRecord[] {
  return Array.isArray(node) ? node.map(record) : [];
}

export function readerSession(node: unknown): ReaderSession {
  const n = asObj(node);
  return {
    readerId: str(n.reader_id),
    feedId: str(n.feed_id),
    sessionEpoch: Number(n.session_epoch ?? 0),
    capacity: Number(n.capacity ?? 0),
    deliveredCursor: CursorOf.of(n.delivered_cursor == null ? null : str(n.delivered_cursor)),
    acknowledgedCursor: CursorOf.of(
      n.acknowledged_cursor == null ? null : str(n.acknowledged_cursor),
    ),
  };
}

export function readerPage(node: unknown): ReaderPage {
  const n = asObj(node);
  return {
    records: records(n.records),
    deliveredCursor: CursorOf.of(n.delivered_cursor == null ? null : str(n.delivered_cursor)),
    acknowledgedCursor: CursorOf.of(
      n.acknowledged_cursor == null ? null : str(n.acknowledged_cursor),
    ),
    recommendedCapacity: Number(n.recommended_capacity ?? 0),
    retryAfterMs: Number(n.retry_after_ms ?? 0),
  };
}

export function controlExecution(node: unknown): ControlExecution {
  const n = asObj(node);
  return {
    requestId: str(n.request_id),
    revision: Number(n.revision ?? 0),
    authority: str(n.authority),
    warning: str(n.warning),
    results: Array.isArray(n.results)
      ? n.results.map((item) => {
          const r = asObj(item);
          return {
            statement: str(r.statement),
            message: str(r.message),
            data: asObj(r.data),
          };
        })
      : [],
  };
}

export function feedAppendRequest(feed: string, record: FeedAppend) {
  const metadata: Record<string, string> = {};
  for (const [name, value] of Object.entries(record.metadata ?? {})) {
    metadata[name] = value.toString("base64");
  }
  const body: Record<string, unknown> = {
    request_id: record.requestId,
    feed,
    writer_session_id: record.writerSessionId,
    writer_epoch: record.writerEpoch,
    sequence: record.sequence,
    key_base64: (record.key ?? Buffer.alloc(0)).toString("base64"),
    payload_base64: record.payload.toString("base64"),
    metadata_base64: metadata,
  };
  if (record.eventTimeNs != null) {
    body.event_time_ns = record.eventTimeNs.toString();
  }
  return body;
}

export function temporaryFetchPage(node: unknown): TemporaryFetchPage {
  const n = asObj(node);
  return {
    records: records(n.records),
    nextCursor: CursorOf.of(n.next_cursor == null ? null : str(n.next_cursor)),
  };
}

export function memberPage(node: unknown): MemberPage {
  const n = asObj(node);
  const positions: Record<string, string> = {};
  for (const [k, v] of Object.entries(asObj(n.positions))) {
    positions[k] = str(v);
  }
  return {
    records: records(n.records),
    cursor: CursorOf.of(n.cursor == null ? null : str(n.cursor)),
    positions,
    ownershipEpoch: Number(n.ownership_epoch ?? 0),
  };
}

/** One typed StateStore/Index value for the wire; `bigint` narrows to
 * i64, `number` must be a safe integer. */
export function indexValue(value: StoreValue): Json {
  if (value === null || value === undefined) return { kind: "null" };
  if (typeof value === "boolean") return { kind: "bool", value };
  if (typeof value === "bigint") {
    if (value > BigInt("9223372036854775807") || value < BigInt("-9223372036854775808")) {
      throw new Error("StateStore i64 value overflows");
    }
    const narrowed = Number(value);
    if (!Number.isSafeInteger(narrowed)) {
      throw new Error("StateStore i64 bigint must fit a safe integer on the wire");
    }
    return { kind: "i64", value: narrowed };
  }
  if (typeof value === "number") {
    if (!Number.isSafeInteger(value)) throw new Error("StateStore number values must be safe integers");
    return { kind: "i64", value };
  }
  if (typeof value === "string") return { kind: "text", value };
  if (Buffer.isBuffer(value)) return { kind: "bytes", value_base64: value.toString("base64") };
  throw new Error(`unsupported StateStore value type: ${typeof value}`);
}

/** `{ department: "eng", composite: [v1, v2] }` -> the mutation's named entries. */
export function namedValues(named: Record<string, StoreValue | StoreValue[]>): Json[] {
  return Object.entries(named).map(([name, value]) => ({
    name,
    values: (Array.isArray(value) ? value : [value]).map(indexValue),
  }));
}

export function mutationResult(node: unknown): MutationResult {
  const n = asObj(node);
  return {
    storeId: str(n.store_id),
    mutationId: str(n.mutation_id),
    sequence: Number(n.sequence ?? 0),
    deduplicated: n.deduplicated === true,
  };
}

export function storeFreshness(node: Json): StoreFreshness {
  return {
    appliedSeq: Number(node.applied_seq ?? 0),
    committedSeq: Number(node.committed_seq ?? 0),
    behind: node.behind === true,
    servedBy: str(node.served_by),
  };
}

export function rowMetadataPublic(node: Json): Record<string, Buffer> | undefined {
  const raw = node.metadata_base64;
  if (raw == null || typeof raw !== "object" || Array.isArray(raw)) return undefined;
  const metadata: Record<string, Buffer> = {};
  for (const [name, value] of Object.entries(raw as Record<string, unknown>)) {
    if (typeof value === "string") metadata[name] = Buffer.from(value, "base64");
  }
  return Object.keys(metadata).length > 0 ? metadata : undefined;
}

export function rowTimestampNsPublic(node: Json, field: string): bigint | undefined {
  const value = node[field];
  if (value == null) return undefined;
  try {
    return BigInt(String(value));
  } catch {
    return undefined;
  }
}

export function rowUpdateCountPublic(node: Json): number | undefined {
  const value = node.update_count;
  if (value == null) return undefined;
  const parsed = Number(value);
  return Number.isFinite(parsed) ? parsed : undefined;
}

function storeRow(node: Json, freshness?: StoreFreshness): StoreRow {
  const row: StoreRow = {
    key: Buffer.from(str(node.key_base64), "base64"),
    payload: Buffer.from(str(node.payload_base64), "base64"),
  };
  if (node.applied_cursor != null) row.appliedCursor = str(node.applied_cursor);
  if (freshness) row.freshness = freshness;
  const metadata = rowMetadataPublic(node);
  if (metadata) row.metadata = metadata;
  const createdAtNs = rowTimestampNsPublic(node, "created_at_ns");
  if (createdAtNs != null) row.createdAtNs = createdAtNs;
  const updatedAtNs = rowTimestampNsPublic(node, "updated_at_ns");
  if (updatedAtNs != null) row.updatedAtNs = updatedAtNs;
  const updateCount = rowUpdateCountPublic(node);
  if (updateCount != null) row.updateCount = updateCount;
  return row;
}

export function storeRows(node: unknown): StoreRows {
  const n = asObj(node);
  const freshness = storeFreshness(n);
  const list = Array.isArray(n.rows) ? n.rows : [];
  return {
    rows: list.map((item) => storeRow(asObj(item), freshness)),
    freshness,
  };
}

export function storePage(node: unknown): StorePage {
  const n = asObj(node);
  const list = Array.isArray(n.rows) ? n.rows : [];
  const next = n.next_key_base64;
  return {
    rows: list.map((item) => storeRow(asObj(item))),
    nextKey: next == null ? null : Buffer.from(str(next), "base64"),
    pinnedSeq: Number(n.pinned_seq ?? 0),
    servedBy: str(n.served_by),
  };
}

export const FRAMES_MEDIA_TYPE = "application/vnd.whitewater.frames";

const CRC32_TABLE = (() => {
  const table = new Uint32Array(256);
  for (let i = 0; i < 256; i++) {
    let c = i;
    for (let k = 0; k < 8; k++) c = (c & 1) !== 0 ? (0xedb88320 ^ (c >>> 1)) >>> 0 : c >>> 1;
    table[i] = c >>> 0;
  }
  return table;
})();

export function crc32(buf: Buffer): number {
  let crc = 0xffffffff;
  for (let i = 0; i < buf.length; i++) {
    crc = (CRC32_TABLE[(crc ^ buf[i]) & 0xff] ^ (crc >>> 8)) >>> 0;
  }
  return (crc ^ 0xffffffff) >>> 0;
}

function parseUuidBytes(id: string): Buffer | null {
  const hex = id.replace(/-/g, "");
  if (!/^[0-9a-fA-F]{32}$/.test(hex)) return null;
  return Buffer.from(hex, "hex");
}

function formatUuidBytes(b: Buffer): string {
  const h = b.toString("hex");
  return `${h.slice(0, 8)}-${h.slice(8, 12)}-${h.slice(12, 16)}-${h.slice(16, 20)}-${h.slice(20, 32)}`;
}

export interface BinaryAppendRecordInput {
  requestId: string;
  key: Buffer | null;
  payload: Buffer;
  eventTimeNs: bigint | null;
  metadata: Record<string, Buffer>;
}

/** Encode records as an FSA1 binary append page, or null if a non-UUID requestId is present. */
export function encodeAppendFramePage(
  writer: string,
  sessionEpoch: number,
  compression: boolean,
  records: BinaryAppendRecordInput[],
): Buffer | null {
  const wb = Buffer.from(writer, "utf8");
  const chunks: Buffer[] = [];
  const countBuf = Buffer.alloc(4);
  countBuf.writeUInt32BE(records.length, 0);
  chunks.push(countBuf);
  for (const r of records) {
    const uuidBuf = parseUuidBytes(r.requestId);
    if (!uuidBuf) return null;
    const keyBuf = r.key ?? Buffer.alloc(0);
    const metaEntries = Object.entries(r.metadata).sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0));
    const hasEventTime = r.eventTimeNs !== null;
    let bodyLen = 4 + 2 + wb.length + 16 + 8 + 1 + (hasEventTime ? 8 : 0) + 4 + keyBuf.length + 4 + r.payload.length + 2;
    const encodedMeta: Array<[Buffer, Buffer]> = [];
    for (const [k, v] of metaEntries) {
      const kb = Buffer.from(k, "utf8");
      encodedMeta.push([kb, v]);
      bodyLen += 2 + 4 + kb.length + v.length;
    }
    const frame = Buffer.alloc(4 + bodyLen + 4);
    frame.writeUInt32BE(bodyLen, 0);
    let p = 4;
    frame.write("FSA1", p, "ascii"); p += 4;
    frame.writeUInt16BE(wb.length, p); p += 2;
    wb.copy(frame, p); p += wb.length;
    uuidBuf.copy(frame, p); p += 16;
    frame.writeBigUInt64BE(BigInt(sessionEpoch), p); p += 8;
    frame[p++] = (hasEventTime ? 0x01 : 0) | (compression ? 0x02 : 0);
    if (hasEventTime) {
      frame.writeBigInt64BE(r.eventTimeNs!, p); p += 8;
    }
    frame.writeUInt32BE(keyBuf.length, p); p += 4;
    keyBuf.copy(frame, p); p += keyBuf.length;
    frame.writeUInt32BE(r.payload.length, p); p += 4;
    r.payload.copy(frame, p); p += r.payload.length;
    frame.writeUInt16BE(encodedMeta.length, p); p += 2;
    for (const [kb, vb] of encodedMeta) {
      frame.writeUInt16BE(kb.length, p); p += 2;
      frame.writeUInt32BE(vb.length, p); p += 4;
      kb.copy(frame, p); p += kb.length;
      vb.copy(frame, p); p += vb.length;
    }
    frame.writeUInt32BE(crc32(frame.subarray(4, 4 + bodyLen)), 4 + bodyLen);
    chunks.push(frame);
  }
  return Buffer.concat(chunks);
}

export function decodeBatchResponseFrames(
  body: Buffer,
  routeEpoch: number,
): { results: AppendResult[]; feedback: ServerFeedback } {
  if (body.length < 41 || body.subarray(0, 4).toString("ascii") !== "FSB1") {
    throw new Error("invalid FSB1 batch response");
  }
  const count = body.readUInt32BE(4);
  const fb: ServerFeedback = {
    recommendedBatchCount: body.readUInt32BE(8),
    recommendedBatchBytes: body.readUInt32BE(12),
    pressure: body.readDoubleBE(16),
    retryAfterMs: Number(body.readBigUInt64BE(24)),
    maxFrameBytes: Number(body.readBigUInt64BE(32)),
    hotKey: body[40] !== 0,
    routeEpoch,
    queueDepth: 0,
    commitLatencyUs: 0,
  };
  let pos = 41;
  const results: AppendResult[] = [];
  for (let i = 0; i < count; i++) {
    if (body.length - pos < 20) throw new Error("truncated FSB1 result");
    const messageId = formatUuidBytes(body.subarray(pos, pos + 16)); pos += 16;
    const deduplicated = body[pos++] !== 0;
    const hotKey = body[pos++] !== 0;
    const curLen = body.readUInt16BE(pos); pos += 2;
    if (body.length - pos < curLen) throw new Error("truncated FSB1 cursor");
    const cursor = CursorOf.of(body.subarray(pos, pos + curLen).toString("utf8"))!; pos += curLen;
    results.push({ messageId, cursor, deduplicated, feedback: { ...fb, hotKey } });
  }
  if (pos !== body.length) throw new Error("trailing bytes in FSB1 response");
  return { results, feedback: fb };
}

export function decodeAppendFramePageToJson(bytes: Buffer): Json {
  if (bytes.length < 4) throw new Error("truncated FSA1 page");
  const count = bytes.readUInt32BE(0);
  let pos = 4;
  const records: Json[] = [];
  for (let i = 0; i < count; i++) {
    const bodyLen = bytes.readUInt32BE(pos); pos += 4;
    const fb = bytes.subarray(pos, pos + bodyLen); pos += bodyLen;
    const expectedCrc = bytes.readUInt32BE(pos); pos += 4;
    if (crc32(fb) !== expectedCrc) throw new Error("corrupt FSA1 checksum");
    let p = 0;
    if (fb.subarray(0, 4).toString("ascii") !== "FSA1") throw new Error("not an FSA1 frame");
    p += 4;
    const wLen = fb.readUInt16BE(p); p += 2;
    const writer = fb.subarray(p, p + wLen).toString("utf8"); p += wLen;
    const requestId = formatUuidBytes(fb.subarray(p, p + 16)); p += 16;
    const sessionEpoch = Number(fb.readBigUInt64BE(p)); p += 8;
    const flags = fb[p++];
    const rec: Json = { request_id: requestId, writer, session_epoch: sessionEpoch };
    if ((flags & 0x01) !== 0) {
      rec.event_time_ns = fb.readBigInt64BE(p).toString(10); p += 8;
    }
    if ((flags & 0x02) !== 0) rec.use_compression = true;
    const kLen = fb.readUInt32BE(p); p += 4;
    if (kLen > 0) rec.key_base64 = fb.subarray(p, p + kLen).toString("base64");
    p += kLen;
    const pLen = fb.readUInt32BE(p); p += 4;
    rec.payload_base64 = fb.subarray(p, p + pLen).toString("base64"); p += pLen;
    const mCount = fb.readUInt16BE(p); p += 2;
    const meta: Json = {};
    for (let m = 0; m < mCount; m++) {
      const nLen = fb.readUInt16BE(p); p += 2;
      const vLen = fb.readUInt32BE(p); p += 4;
      const name = fb.subarray(p, p + nLen).toString("utf8"); p += nLen;
      meta[name] = fb.subarray(p, p + vLen).toString("base64"); p += vLen;
    }
    rec.metadata_base64 = meta;
    records.push(rec);
  }
  return { records };
}

export function encodeBatchResponseFrames(reply: Json): Buffer {
  const results = (Array.isArray(reply.results) ? reply.results : []) as Json[];
  const fb = asObj(reply.feedback);
  const chunks: Buffer[] = [];
  const hdr = Buffer.alloc(41);
  hdr.write("FSB1", 0, "ascii");
  hdr.writeUInt32BE(results.length, 4);
  hdr.writeUInt32BE(Number(fb.recommended_batch_count ?? 0), 8);
  hdr.writeUInt32BE(Number(fb.recommended_batch_bytes ?? 0), 12);
  hdr.writeDoubleBE(Number(fb.pressure ?? 0), 16);
  hdr.writeBigUInt64BE(BigInt(Math.trunc(Number(fb.retry_after_ms ?? 0))), 24);
  hdr.writeBigUInt64BE(BigInt(Math.trunc(Number(fb.max_frame_bytes ?? 0))), 32);
  hdr[40] = fb.hot_key ? 1 : 0;
  chunks.push(hdr);
  for (const item of results) {
    const id = parseUuidBytes(str(item.message_id)) ?? Buffer.alloc(16);
    const cur = Buffer.from(str(item.cursor), "utf8");
    const row = Buffer.alloc(16 + 1 + 1 + 2 + cur.length);
    id.copy(row, 0);
    row[16] = item.deduplicated ? 1 : 0;
    row[17] = asObj(item.feedback).hot_key ? 1 : 0;
    row.writeUInt16BE(cur.length, 18);
    cur.copy(row, 20);
    chunks.push(row);
  }
  return Buffer.concat(chunks);
}
