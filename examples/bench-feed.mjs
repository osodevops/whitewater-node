import { createHash, randomBytes } from "node:crypto";
import { WhitewaterClient } from "../dist/index.js";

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

function rotr32(x, n) {
  return ((x >>> n) | (x << (32 - n))) >>> 0;
}

function b3G(v, a, b, c, d, mx, my) {
  v[a] = (v[a] + v[b] + mx) >>> 0;
  v[d] = rotr32(v[d] ^ v[a], 16);
  v[c] = (v[c] + v[d]) >>> 0;
  v[b] = rotr32(v[b] ^ v[c], 12);
  v[a] = (v[a] + v[b] + my) >>> 0;
  v[d] = rotr32(v[d] ^ v[a], 8);
  v[c] = (v[c] + v[d]) >>> 0;
  v[b] = rotr32(v[b] ^ v[c], 7);
}

function keyToken(keyBuf) {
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

const CRC_TABLE = new Uint32Array(256);
for (let i = 0; i < 256; i++) {
  let c = i;
  for (let k = 0; k < 8; k++) c = (c & 1) ? (0xedb88320 ^ (c >>> 1)) : (c >>> 1);
  CRC_TABLE[i] = c >>> 0;
}
function crc32(buf, start, end) {
  let c = 0xffffffff;
  for (let i = start; i < end; i++) {
    c = CRC_TABLE[(c ^ buf[i]) & 0xff] ^ (c >>> 8);
  }
  return (c ^ 0xffffffff) >>> 0;
}

function encodeAppendPage(writerStr, sessionEpoch, records) {
  const wb = Buffer.from(writerStr, "utf8");
  const wLen = wb.length;
  let total = 4;
  for (let i = 0; i < records.length; i++) {
    const bodyLen = 4 + 2 + wLen + 16 + 8 + 1 + 8 + 4 + records[i].key.length + 4 + records[i].payload.length + 2;
    total += 4 + bodyLen + 4;
  }
  const buf = Buffer.allocUnsafe(total);
  buf.writeUInt32BE(records.length, 0);
  let pos = 4;
  const randPool = randomBytes(records.length * 16);
  for (let i = 0; i < records.length; i++) {
    const r = records[i];
    const bodyLen = 4 + 2 + wLen + 16 + 8 + 1 + 8 + 4 + r.key.length + 4 + r.payload.length + 2;
    buf.writeUInt32BE(bodyLen, pos);
    pos += 4;
    const bodyStart = pos;
    buf[pos] = 0x46; buf[pos + 1] = 0x53; buf[pos + 2] = 0x41; buf[pos + 3] = 0x31; // FSA1
    pos += 4;
    buf.writeUInt16BE(wLen, pos);
    pos += 2;
    wb.copy(buf, pos);
    pos += wLen;
    randPool.copy(buf, pos, i * 16, (i + 1) * 16);
    buf[pos + 6] = (buf[pos + 6] & 0x0f) | 0x40;
    buf[pos + 8] = (buf[pos + 8] & 0x3f) | 0x80;
    pos += 16;
    buf.writeBigUInt64BE(BigInt(sessionEpoch), pos);
    pos += 8;
    buf[pos] = 1;
    pos += 1;
    buf.writeBigInt64BE(r.eventTimeNs, pos);
    pos += 8;
    buf.writeUInt32BE(r.key.length, pos);
    pos += 4;
    r.key.copy(buf, pos);
    pos += r.key.length;
    buf.writeUInt32BE(r.payload.length, pos);
    pos += 4;
    r.payload.copy(buf, pos);
    pos += r.payload.length;
    buf.writeUInt16BE(0, pos);
    pos += 2;
    const crc = crc32(buf, bodyStart, pos);
    buf.writeUInt32BE(crc, pos);
    pos += 4;
  }
  return buf;
}

function fastKey(idx) {
  const b = Buffer.allocUnsafe(16);
  b[0] = 0x6b; b[1] = 0x65; b[2] = 0x79; b[3] = 0x2d;
  let v = idx;
  for (let i = 15; i >= 4; i--) {
    b[i] = 48 + (v % 10);
    v = Math.floor(v / 10);
  }
  return b;
}

function mapOwner(ownerId, eps) {
  if (ownerId) {
    for (let i = 0; i < eps.length; i++) {
      const s = String(i + 1);
      if (ownerId.endsWith("node" + s) || ownerId.endsWith("-" + s)) return eps[i];
    }
  }
  return eps[0];
}

async function main() {
  const records = Number(process.env.BENCH_RECORDS || 300000);
  const recBytes = Number(process.env.BENCH_BYTES || 1024);
  const writers = Number(process.env.BENCH_WRITERS || 16);
  const batch = Number(process.env.BENCH_BATCH || 512);
  const ranges = Number(process.env.BENCH_RANGES || 1);
  const inFlight = Number(process.env.BENCH_IN_FLIGHT || 5);
  const pageLimit = Number(process.env.BENCH_PAGE_LIMIT || 16384);
  const useSchema = Number(process.env.BENCH_SCHEMA || 0) !== 0;
  const mode = process.env.BENCH_MODE || "all";
  const eps = (process.env.WHITEWATER_ENDPOINTS || "http://localhost:7771,http://localhost:7772,http://localhost:7773")
    .split(",").map((s) => s.trim().replace(/\/+$/, "")).filter(Boolean);
  const apiKey = process.env.WHITEWATER_API_KEY || "whitewater-local-development-admin-key";

  const client = new WhitewaterClient({ endpoints: eps, apiKey });
  const suffix = String(Date.now()).slice(-10);
  const domainName = "nbench" + suffix;
  const fullFeed = domainName + ".events";

  let script = `CREATE DOMAIN ${domainName}; CREATE FEED ${fullFeed}; `;
  for (let w = 0; w < writers; w++) {
    script += `CREATE WRITER ${domainName}.benchw${w} TO ${fullFeed}; `;
  }
  await client.wcl(script);

  if (ranges > 1) {
    const two128 = 1n << 128n;
    for (let i = 1; i < ranges; i++) {
      const tok = ((two128 * BigInt(i)) / BigInt(ranges)).toString(16).padStart(32, "0");
      const resp = await fetch(eps[0] + "/v1/admin/ranges/split", {
        method: "POST",
        headers: { authorization: `Bearer ${apiKey}`, "content-type": "application/json" },
        body: JSON.stringify({ request_id: `00000000-0000-4000-8000-${(Date.now() + i).toString(16).padStart(12, "0")}`, feed: fullFeed, split_at: tok }),
      });
      if (!resp.ok) throw new Error("split failed: " + (await resp.text()));
    }
  }

  if (useSchema) {
    const schemaDef = JSON.stringify({
      type: "object",
      required: ["id", "amount", "currency", "pad"],
      properties: {
        id: { type: "string", minLength: 3 },
        amount: { type: "number", minimum: 0 },
        currency: { type: "string", minLength: 3 },
        pad: { type: "string" },
      },
      additionalProperties: false,
    });
    await client.updateSchema(fullFeed, schemaDef, "message", "JSON", "BACKWARD");
    client.schemas.setCacheTtl(60000);
  }

  let payload;
  if (useSchema) {
    const prefix = '{"id":"ord-000001","amount":125.5,"currency":"EUR","pad":"';
    const sfx = '"}';
    const padLen = Math.max(0, recBytes - prefix.length - sfx.length);
    payload = Buffer.from(prefix + "a".repeat(padLen) + sfx, "utf8");
  } else {
    payload = Buffer.alloc(recBytes, 0xab);
  }

  const plc = await client.wcl(`INSPECT PLACEMENT FOR FEED ${fullFeed};`);
  const pData = plc.results[0].data;
  const routesRaw = pData?.range_map?.routes || [];
  const assignsRaw = pData?.range_assignments || [];
  let routes = [];
  if (routesRaw.length === 0) {
    routes.push({ endExclusive: null, ownerUri: mapOwner(pData?.owner, eps) });
  } else {
    const ownerMap = new Map();
    for (const a of assignsRaw) ownerMap.set(a.range_id, mapOwner(a.owner, eps));
    for (const r of routesRaw) {
      const endHex = r.bounds?.end_exclusive;
      routes.push({
        endExclusive: typeof endHex === "string" && endHex.length === 32 ? Buffer.from(endHex, "hex") : null,
        ownerUri: ownerMap.get(r.range_id) || eps[0],
      });
    }
  }

  function routeIdx(keyBuf) {
    if (routes.length <= 1) return 0;
    const tok = keyToken(keyBuf);
    for (let i = 0; i < routes.length; i++) {
      if (!routes[i].endExclusive || Buffer.compare(tok, routes[i].endExclusive) < 0) return i;
    }
    return routes.length - 1;
  }

  if (mode === "write" || mode === "all") {
    let openScript = "";
    for (let w = 0; w < writers; w++) openScript += `OPEN WRITER SESSION ${domainName}.benchw${w}; `;
    const opened = await client.wcl(openScript);
    const epochs = opened.results.map((r) => r.data.session_epoch);
    if (useSchema) {
      await client.schemas.validateResourceWrite(fullFeed, null, payload);
    }

    const latencies = [];
    let acked = 0;
    let errors = 0;
    const per = Math.floor(records / writers);
    const extra = records % writers;
    const tStart = performance.now();

    const workerPromises = [];
    for (let w = 0; w < writers; w++) {
      const share = per + (w < extra ? 1 : 0);
      const offset = w * records;
      const wName = `${domainName}.benchw${w}`;
      const epoch = epochs[w];
      workerPromises.push((async () => {
        const buckets = routes.map(() => []);
        const inFlightSet = new Set();
        const sendBatch = async (rIdx, recs) => {
          if (useSchema) {
            await client.schemas.validateResourceWrite(fullFeed, recs[0].key, recs[0].payload);
          }
          const page = encodeAppendPage(wName, epoch, recs);
          const ownerUri = routes[rIdx].ownerUri;
          const b0 = performance.now();
          const resp = await fetch(ownerUri + "/v1/writers/append-batch", {
            method: "POST",
            headers: {
              authorization: `Bearer ${apiKey}`,
              "content-type": "application/vnd.whitewater.frames",
              accept: "application/vnd.whitewater.frames",
            },
            body: page,
          });
          await resp.arrayBuffer();
          latencies.push(performance.now() - b0);
          if (resp.ok) acked += recs.length;
          else errors += recs.length;
        };
        for (let i = 0; i < share; i++) {
          const idx = offset + i;
          const k = fastKey(idx);
          const rIdx = routeIdx(k);
          buckets[rIdx].push({ key: k, payload, eventTimeNs: 1700000000000000000n + BigInt(idx) });
          if (buckets[rIdx].length >= batch) {
            const recs = buckets[rIdx];
            buckets[rIdx] = [];
            while (inFlightSet.size >= inFlight) await Promise.race(inFlightSet);
            const p = sendBatch(rIdx, recs).finally(() => inFlightSet.delete(p));
            inFlightSet.add(p);
          }
        }
        for (let r = 0; r < routes.length; r++) {
          if (buckets[r].length > 0) {
            const recs = buckets[r];
            buckets[r] = [];
            while (inFlightSet.size >= inFlight) await Promise.race(inFlightSet);
            const p = sendBatch(r, recs).finally(() => inFlightSet.delete(p));
            inFlightSet.add(p);
          }
        }
        await Promise.all(inFlightSet);
      })());
    }
    await Promise.all(workerPromises);
    const sec = (performance.now() - tStart) / 1000;
    latencies.sort((a, b) => a - b);
    const pct = (q) => latencies.length ? latencies[Math.min(latencies.length - 1, Math.round(q * (latencies.length - 1)))] : 0;
    console.log("BENCH_RESULT " + JSON.stringify({
      system: "whitewater-node", mode: "write", records: acked, record_bytes: recBytes, schema: useSchema,
      seconds: Number(sec.toFixed(3)), records_per_sec: Number((acked / sec).toFixed(1)),
      mib_per_sec: Number(((acked * recBytes) / sec / 1048576).toFixed(2)),
      p50_ms: Number(pct(0.50).toFixed(2)), p95_ms: Number(pct(0.95).toFixed(2)), p99_ms: Number(pct(0.99).toFixed(2)), errors,
    }));
  }

  if (mode === "read" || mode === "all") {
    const tStart = performance.now();
    let count = 0;
    let bytesRead = 0;
    let after = null;
    while (count < records) {
      const body = { feed: fullFeed, limit: pageLimit };
      if (after) body.after = after;
      const resp = await fetch(eps[count % eps.length] + "/v1/readers/temporary/fetch", {
        method: "POST",
        headers: { authorization: `Bearer ${apiKey}`, "content-type": "application/json", accept: "application/vnd.whitewater.frames" },
        body: JSON.stringify(body),
      });
      const buf = Buffer.from(await resp.arrayBuffer());
      if (buf.length < 8) break;
      const pageCount = buf.readUInt32LE(0);
      const nextLen = buf.readUInt32LE(4);
      if (pageCount === 0) break;
      const nextCur = nextLen > 0 ? buf.toString("latin1", 8, 8 + nextLen) : null;
      let pos = 8 + nextLen;
      for (let i = 0; i < pageCount; i++) {
        const curLen = buf.readUInt32LE(pos);
        pos += 4 + curLen;
        const frameLen = buf.readUInt32LE(pos);
        pos += 4;
        bytesRead += buf.readUInt32BE(pos + 68);
        pos += frameLen;
      }
      count += pageCount;
      if (!nextCur || nextCur === after) break;
      after = nextCur;
    }
    const sec = (performance.now() - tStart) / 1000;
    console.log("BENCH_RESULT " + JSON.stringify({
      system: "whitewater-node", mode: "read", records: count,
      seconds: Number(sec.toFixed(3)), records_per_sec: Number((count / sec).toFixed(1)),
      mib_per_sec: Number((bytesRead / sec / 1048576).toFixed(2)),
    }));
  }
}
main().catch((err) => { console.error(err); process.exit(1); });
