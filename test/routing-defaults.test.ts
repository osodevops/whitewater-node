import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import { afterEach, describe, expect, it } from "vitest";
import { DEFAULT_MAX_PAGE_SIZE, Refused, WhitewaterClient, WriterSessionClient } from "../src/index.js";
import { FakeRiverbed } from "../src/testing.js";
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

const TEST_CA_PEM = `-----BEGIN CERTIFICATE-----
MIIBkDCCATWgAwIBAgIUJZKgQ+Eh6WiVGBOR+Tr2gz0naRkwCgYIKoZIzj0EAwIw
HTEbMBkGA1UEAwwSV2hpdGV3YXRlciBUZXN0IENBMB4XDTI2MTIyNTExMTc0MloX
DTM2MTIyMjExMTc0MlowHTEbMBkGA1UEAwwSV2hpdGV3YXRlciBUZXN0IENBMFkw
EwYHKoZIzj0CAQYIKoZIzj0DAQcDQgAE6M7Fzw2aLYTaauFFT046I0tCq0vIAdJn
B+DzBdiTkm8WxG99tQLaCibXcJxV1DFxXBb3PiSnyGSUrxzSYs5mG6NTMFEwHQYD
VR0OBBYEFG43C/P0PmG0asuM31tsnHIPgpOoMB8GA1UdIwQYMBaAFG43C/P0PmG0
asuM31tsnHIPgpOoMA8GA1UdEwEB/wQFMAMBAf8wCgYIKoZIzj0EAwIDSQAwRgIh
AKB7V56pB12N1RvFK1UaOKL5M3aSZ5RfwoVqrko64DT/AiEAivRlGH6SIAhzWqSt
OMmYbGyu8DY6Mpv57HW/NuaNx88=
-----END CERTIFICATE-----`;

describe("binary append default and custom TLS CA", () => {
  it("uses binary FSA1/FSB1 by default and refreshes routes on x-whitewater-route-epoch", async () => {
    const fake = await FakeRiverbed.start();
    try {
      const client = new WhitewaterClient({ apiKey: "k", endpoints: fake.endpoints });
      const feed = client.domain("orders").feed("events");
      const fw = await feed.writer("ingest");
      const raw = new WriterSessionClient(client.transport, "orders.ingest", fw.sessionEpoch);
      expect(await raw.refreshRoutes()).toBe(1);
      fake.setRouteEpoch(2);
      const res = await raw.appendBatch([{ key: Buffer.from("k1"), payload: Buffer.from("v1") }]);
      expect(res.results).toHaveLength(1);
      expect(fake.binaryAppendBatches).toBe(1);
      expect(raw.routeEpoch).toBe(2);
      await raw.useJson(true).appendBatch([{ key: Buffer.from("k2"), payload: Buffer.from("v2") }]);
      expect(fake.binaryAppendBatches).toBe(1);
      await fw.close();
    } finally {
      await fake.close();
    }
  });

  it("validates custom TLS CA PEM and rejects invalid input or missing path", () => {
    expect(() => new WhitewaterClient({ apiKey: "k", endpoints: ["https://localhost:7371"], tlsCaPem: TEST_CA_PEM })).not.toThrow();
    expect(() => new WhitewaterClient({ apiKey: "k", endpoints: ["https://localhost:7371"], tlsCaPem: "" })).toThrow();
    expect(() => new WhitewaterClient({ apiKey: "k", endpoints: ["https://localhost:7371"], tlsCaPem: "not-a-pem" })).toThrow();
    expect(() => new WhitewaterClient({ apiKey: "k", endpoints: ["https://localhost:7371"], tlsCaCertPath: "/nonexistent/ca.pem" })).toThrow();
  });
});
