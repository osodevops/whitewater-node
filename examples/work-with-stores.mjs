import { AbstractStoreKeySet, codecs, StateStore, WhitewaterClient } from "../dist/index.js";

class PassportKeySet extends AbstractStoreKeySet {
  passport(v) { return this.put("passport", v); }
  department(v) { return this.put("department", v); }
  static with(passport, department) {
    return new PassportKeySet().passport(passport).department(department);
  }
}

const client = new WhitewaterClient({
  endpoints: ["http://localhost:7371"],
  apiKey: process.env.WHITEWATER_API_KEY ?? "whitewater-local-development-admin-key",
});

const accounts = await client.createDomain("accounts");
const spec = StateStore.named("employees")
  .addUniqueKey("passport")
  .addNonUniqueKey("department");
await accounts.defineStateStore(spec);

const store = accounts.store("employees", codecs.json());
await store.put("emp-1", { name: "alice", department: "eng", passport: "P111" },
  PassportKeySet.with("P111", "eng"));

const row = await store.get("emp-1", { strict: true, waitMs: 5000 });
console.log(row?.value, "createdAtNs=", row?.createdAtNs, "updateCount=", row?.updateCount);
await store.clear();
await store.drop();
