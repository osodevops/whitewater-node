/**
 * Minimal JSON-over-HTTP transport: round-robins the configured Node
 * endpoints, attaches the bearer key, and maps (status, code) pairs to
 * typed errors via {@link mapError}. Wire serialization lives in
 * `wire.ts`; this file owns the HTTP round trip and nothing else.
 */

import { mapError, Unavailable } from "./errors.js";
import { SchemaRegistry } from "./schema-registry.js";

export class Transport {
  private next = 0;
  readonly schemaRegistry = new SchemaRegistry(this);
  /** storage_node_id -> the configured endpoint that reported it on /health. */
  private readonly nodeIdentities = new Map<string, string>();
  private identitiesProbedAt = 0;
  private identityProbe: Promise<void> | null = null;

  constructor(
    private readonly endpoints: string[],
    private readonly apiKey: string,
    private readonly timeoutMs = 60_000,
  ) {
    if (endpoints.length === 0) {
      throw new Error("at least one endpoint is required");
    }
    this.endpoints = endpoints.map((e) => e.replace(/\/+$/, ""));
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
    return this.roundTrip(() =>
      fetch(base + path, {
        method: "POST",
        headers: { ...this.headers(), "content-type": "application/json" },
        body: JSON.stringify(body),
        signal: AbortSignal.timeout(this.timeoutMs),
      }),
    );
  }

  private headers(): Record<string, string> {
    return { authorization: `Bearer ${this.apiKey}`, accept: "application/json" };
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
