/**
 * Minimal JSON-over-HTTP transport: round-robins the configured Node
 * endpoints, attaches the bearer key, and maps (status, code) pairs to
 * typed errors via {@link mapError}. Wire serialization lives in
 * `wire.ts`; this file owns the HTTP round trip and nothing else.
 */

import { X509Certificate } from "node:crypto";
import { readFileSync } from "node:fs";
import * as http from "node:http";
import * as https from "node:https";
import { mapError, Unavailable } from "./errors.js";
import { FRAMES_MEDIA_TYPE } from "./wire.js";

function validateCaPem(pem: string | Buffer): Buffer {
  const text = Buffer.isBuffer(pem) ? pem.toString("utf8") : pem;
  const blocks = text.match(/-----BEGIN CERTIFICATE-----[\s\S]*?-----END CERTIFICATE-----/g);
  if (!blocks || blocks.length === 0) {
    throw new Error("TLS CA PEM contains no valid X.509 certificates");
  }
  for (const block of blocks) {
    new X509Certificate(block);
  }
  return Buffer.from(text, "utf8");
}
import { SchemaRegistry } from "./schema-registry.js";

export class Transport {
  private next = 0;
  readonly schemaRegistry = new SchemaRegistry(this);
  /** storage_node_id -> the configured endpoint that reported it on /health. */
  private readonly nodeIdentities = new Map<string, string>();
  private identitiesProbedAt = 0;
  private identityProbe: Promise<void> | null = null;

  private readonly tlsCaPem: Buffer | null;

  constructor(
    private readonly endpoints: string[],
    private readonly apiKey: string,
    private readonly timeoutMs = 60_000,
    tlsCaPem?: string | Buffer,
    tlsCaCertPath?: string,
  ) {
    if (endpoints.length === 0) {
      throw new Error("at least one endpoint is required");
    }
    this.endpoints = endpoints.map((e) => e.replace(/\/+$/, ""));
    if (tlsCaPem !== undefined) {
      this.tlsCaPem = validateCaPem(tlsCaPem);
    } else if (tlsCaCertPath !== undefined) {
      this.tlsCaPem = validateCaPem(readFileSync(tlsCaCertPath));
    } else {
      this.tlsCaPem = null;
    }
  }

  getEndpoints(): readonly string[] {
    return this.endpoints;
  }

  /**
   * The configured endpoint whose `GET /health` reports `storageNodeId` —
   * how a range owner maps to an address this client can reach — or ""
   * when none does (send anywhere; the Node forwards). Probes lazily, at
   * most once per 30s.
   */
  async endpointForNode(storageNodeId: string): Promise<string> {
    if (!storageNodeId) return "";
    const known = this.nodeIdentities.get(storageNodeId);
    if (known !== undefined) return known;
    if (this.identitiesProbedAt !== 0 && Date.now() - this.identitiesProbedAt < 30_000) {
      await this.identityProbe;
      return this.nodeIdentities.get(storageNodeId) ?? "";
    }
    this.identitiesProbedAt = Date.now();
    this.identityProbe = Promise.all(
      this.endpoints.map(async (base) => {
        try {
          const response = await fetch(base + "/health", {
            method: "GET",
            headers: this.headers(),
            signal: AbortSignal.timeout(5_000),
          });
          if (!response.ok) return;
          const health = (await response.json()) as { storage_node_id?: unknown };
          if (typeof health.storage_node_id === "string" && health.storage_node_id) {
            this.nodeIdentities.set(health.storage_node_id, base);
          }
        } catch {
          // An unreachable Node stays unmapped until the next probe.
        }
      }),
    ).then(() => undefined);
    await this.identityProbe;
    return this.nodeIdentities.get(storageNodeId) ?? "";
  }

  private endpoint(): string {
    const endpoint = this.endpoints[this.next % this.endpoints.length];
    this.next += 1;
    return endpoint;
  }

  async get(path: string): Promise<unknown> {
    if (this.tlsCaPem) {
      const res = await this.sendRaw("GET", this.endpoint() + path, this.headers());
      return this.parseJsonReply(res.status, res.body);
    }
    return this.roundTrip(() =>
      fetch(this.endpoint() + path, {
        method: "GET",
        headers: this.headers(),
        signal: AbortSignal.timeout(this.timeoutMs),
      }),
    );
  }

  async post(path: string, body: unknown): Promise<unknown> {
    return this.postOn(this.endpoint(), path, body);
  }

  async postOn(base: string, path: string, body: unknown): Promise<unknown> {
    if (this.tlsCaPem) {
      const res = await this.sendRaw(
        "POST",
        base + path,
        { ...this.headers(), "content-type": "application/json" },
        Buffer.from(JSON.stringify(body), "utf8"),
      );
      return this.parseJsonReply(res.status, res.body);
    }
    return this.roundTrip(() =>
      fetch(base + path, {
        method: "POST",
        headers: { ...this.headers(), "content-type": "application/json" },
        body: JSON.stringify(body),
        signal: AbortSignal.timeout(this.timeoutMs),
      }),
    );
  }

  private parseJsonReply(status: number, buf: Buffer): unknown {
    let body: unknown = null;
    try { body = buf.length ? JSON.parse(buf.toString("utf8")) : null; } catch { body = null; }
    if (status >= 200 && status < 300) return body;
    throw mapError(status, body);
  }

  private headers(): Record<string, string> {
    return { authorization: `Bearer ${this.apiKey}`, accept: "application/json" };
  }

  async postFramesOn(
    base: string,
    path: string,
    body: Buffer,
  ): Promise<{ body: Buffer; contentType: string; routeEpoch: number }> {
    const target = (base || this.endpoint()) + path;
    const headers: Record<string, string> = {
      authorization: `Bearer ${this.apiKey}`,
      "content-type": FRAMES_MEDIA_TYPE,
      accept: FRAMES_MEDIA_TYPE,
    };
    const res = await this.sendRaw("POST", target, headers, body);
    if (res.status >= 200 && res.status < 300) {
      const epochRaw = res.headers["x-whitewater-route-epoch"];
      const parsed = epochRaw ? Number(epochRaw) : 0;
      return {
        body: res.body,
        contentType: res.headers["content-type"] ?? "",
        routeEpoch: Number.isFinite(parsed) ? parsed : 0,
      };
    }
    let parsedErr: unknown = null;
    try { parsedErr = res.body.length ? JSON.parse(res.body.toString("utf8")) : null; } catch { parsedErr = null; }
    throw mapError(res.status, parsedErr);
  }

  private async sendRaw(
    method: string,
    urlStr: string,
    headers: Record<string, string>,
    body?: Buffer,
  ): Promise<{ status: number; headers: Record<string, string>; body: Buffer }> {
    if (this.tlsCaPem) {
      return new Promise((resolve, reject) => {
        const u = new URL(urlStr);
        const mod = u.protocol === "https:" ? https : http;
        const req = mod.request(
          u,
          {
            method,
            headers,
            timeout: this.timeoutMs,
            ...(u.protocol === "https:" ? { ca: this.tlsCaPem!, rejectUnauthorized: true } : {}),
          },
          (res) => {
            const chunks: Buffer[] = [];
            res.on("data", (c: Buffer) => chunks.push(c));
            res.on("end", () => {
              const outHeaders: Record<string, string> = {};
              for (const [k, v] of Object.entries(res.headers)) {
                if (typeof v === "string") outHeaders[k.toLowerCase()] = v;
                else if (Array.isArray(v) && v.length > 0) outHeaders[k.toLowerCase()] = v[0];
              }
              resolve({ status: res.statusCode ?? 0, headers: outHeaders, body: Buffer.concat(chunks) });
            });
          },
        );
        req.on("timeout", () => req.destroy(new Error("request timeout")));
        req.on("error", (err) => reject(new Unavailable(0, null, `Node unreachable: ${err.message}`)));
        if (body) req.write(body);
        req.end();
      });
    }
    let response: Response;
    try {
      response = await fetch(urlStr, {
        method,
        headers,
        body: body ? new Uint8Array(body) : undefined,
        signal: AbortSignal.timeout(this.timeoutMs),
      });
    } catch (error) {
      throw new Unavailable(0, null, `Node unreachable: ${(error as Error).message}`);
    }
    const buf = Buffer.from(await response.arrayBuffer());
    const outHeaders: Record<string, string> = {};
    response.headers.forEach((v, k) => { outHeaders[k.toLowerCase()] = v; });
    return { status: response.status, headers: outHeaders, body: buf };
  }

  private async roundTrip(send: () => Promise<Response>): Promise<unknown> {
    let response: Response;
    try {
      response = await send();
    } catch (error) {
      throw new Unavailable(0, null, `Node unreachable: ${(error as Error).message}`);
    }
    const text = await response.text();
    let body: unknown = null;
    try {
      body = text ? JSON.parse(text) : null;
    } catch {
      body = null;
    }
    if (response.status >= 200 && response.status < 300) {
      return body;
    }
    throw mapError(response.status, body);
  }
}
