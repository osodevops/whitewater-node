import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import { afterEach, describe, expect, it } from "vitest";
import { DEFAULT_MAX_PAGE_SIZE, Refused } from "../src/index.js";
import { Transport } from "../src/transport.js";

const servers: Server[] = [];

async function healthServer(id: string): Promise<string> {
  const server = createServer((_req, res) => {
    res.setHeader("content-type", "application/json");
    res.end(JSON.stringify({ status: "ok", storage_node_id: id }));
  });
  servers.push(server);
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  return `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
}

afterEach(async () => {
  await Promise.all(servers.splice(0).map((s) => new Promise((r) => s.close(r))));
});

describe("routing and defaults", () => {
  it("maps owners to the endpoint reporting that identity, never by name", async () => {
    const a = await healthServer("control-7");
    const b = await healthServer("control-9");
    const transport = new Transport([a, b], "k");
    expect(await transport.endpointForNode("control-9")).toBe(b);
    expect(await transport.endpointForNode("whitewater-node2")).toBe("");
  });

  it("decides 'already exists' by code, not loose text", () => {
    expect(new Refused(400, "resource.exists", "anything").isAlreadyExists()).toBe(true);
    expect(new Refused(400, "refused", "resource already exists: x").isAlreadyExists()).toBe(false);
    expect(new Refused(400, null, "resource already exists: Feed a.b").isAlreadyExists()).toBe(true);
    expect(new Refused(400, null, "acknowledgement exists but mismatched").isAlreadyExists()).toBe(false);
    expect(DEFAULT_MAX_PAGE_SIZE).toBe(1000);
  });
});
