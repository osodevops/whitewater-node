# StateStore — coding guide

There is exactly one store: the **node-side StateStore** — durable,
RF3-replicated, Fjall-backed, and queryable from any Node. The SDK's
`StateStore` is a thin facade over it: it holds no rows, keeps no local
projection, and every operation is an HTTP call with freshness evidence.

## Declaring

Stores live inside Domains like Feeds do — declare through the Domain
handle and every name resolves inside it:

```ts
const accounts = await client.createDomain("accounts");
const spec = StateStore.named("employees")              // -> accounts.employees
  .addUniqueKey("passport")             // unique: one row per value
  .addNonUniqueKey("department");         // non-unique: value -> many rows

const store = await accounts.defineStateStore(spec);   // manual store
// or a bound facade for an already-declared store:
const same = accounts.stateStore("employees");
```

`addUniqueKey`/`addNonUniqueKey` record declaration intent used by `define` — named keys are
declared at creation; at most `StateStore.MAX_NAMED_KEYS` (10). Adding a
key to an existing store has no effect server-side.

## Binding a typed facade

The store carries raw bytes on the wire; `codecs` decide what your
application sees (`accounts.store(name, codecs.json<Employee>())` or
`accounts.stateStore(name)`).

**Simple primary keys only:** StateStore lookups (`get`, `put`, `delete`,
`iterate`) match on exact wire bytes, so primary keys are constrained to
`SimpleStoreKey` (`string`, `Buffer`/`Uint8Array`, `bigint`, integer
`number`, or `boolean`) bound via a `SimpleKeyCodec` (`codecs.utf8()`,
`bytes()`, `int64()`, `int32()`, `bool()`). Passing a class/object or
`codecs.json()` as a StateStore key is rejected at compile time and
runtime (class/object keys remain supported on **Feed** keys).

### Schema codecs — protobuf and Avro

The Riverbed is bytes-only, so schema formats are a client-side
concern: pass `codecs.protobuf(...)` or `codecs.avro(...)` when binding
`accounts.store(name, valueCodec)`.

## Writing & `StoreKeySet`

Define a typed `AbstractStoreKeySet` subclass once for your store's secondary keys so every `put` is strongly typed, or use inline builders / records:

```ts
export class PassportKeySet extends AbstractStoreKeySet {
  setPassport(v: string): this { return this.put("passport", v); }
  setDepartment(v: string): this { return this.put("department", v); }
  passport(v: string): this { return this.setPassport(v); }
  department(v: string): this { return this.setDepartment(v); }

  static with(passport: string, department: string): PassportKeySet {
    return new PassportKeySet().setPassport(passport).setDepartment(department);
  }
  static withPassport(passport: string): PassportKeySet {
    return new PassportKeySet().setPassport(passport);
  }
  static of(builder: (k: PassportKeySet) => void): PassportKeySet {
    const ks = new PassportKeySet();
    builder(ks);
    return ks;
  }
}

// 1A. Static factory one-liner:
await store.put("emp-1", profile, PassportKeySet.with("P123", "eng"));

// 1B. Static starter + fluent chaining:
await store.put("emp-1", profile, PassportKeySet.withPassport("P123").department("eng"));

// 2A. Lambda on the KeySet class:
await store.put("emp-1", profile, PassportKeySet.of((k) => k.passport("P123").department("eng")));

// 2B. Bind the KeySet class onto the store so `k` is typed automatically:
const keyed = profiles.withKeySet(PassportKeySet);
await keyed.put("emp-1", profile, (k) => k.passport("P123").department("eng"));

// 3. Single default string fallback (maps to the store's first declared key):
await store.put("emp-1", profile, profile.passport);

// Plain record is still supported for dynamic keys:
await store.put("user-1", "profile-1", {
  passport: "P111",
  department: "eng",
  salary: 92000n,
  active: true,
  badge: Buffer.from([1, 2]),
  note: null,
});
await store.delete("user-1");            // mutationId auto-generated
await store.put("user-1", "profile-1", { department: "eng" }, undefined, {
  trace: Buffer.from("t-1"),
});                                     // optional row Metadata
await store.delete("user-1", "stable-mutation-uuid");
```

- `put` commits one journaled `put_row` through the store's RF3 quorum
  and resolves to `{ storeId, mutationId, sequence, deduplicated }`.
- Named values are **typed**: `string` → text, `number`/`bigint` → i64
  (must be a safe integer within i64), `boolean` → bool, `Buffer` →
  bytes, `null` → null. An array value carries one typed value per
  posting component. Floats are refused — the wire carries exact
  i64/text/bytes.
- Named values must match the store's declared keys — the server
  refuses undeclared names. `unique` claims arbitrate
  first-committed-wins by journal order.
- `mutationId` is the idempotency identity: retry a timed-out `put` with
  the same ID and it dedupes; reuse it with different contents and it
  conflicts.

## Reading

```ts
const row = await store.get("user-1");                  // StoreRow | null
row?.payload;                                          // Buffer
row?.metadata;                                         // Record<string, Buffer> | undefined
row?.createdAtNs;                                      // bigint | undefined (Unix epoch ns when created)
row?.updatedAtNs;                                      // bigint | undefined (Unix epoch ns of last write)
row?.updateCount;                                      // number | undefined (monotonic write count)
row?.freshness;                                        // appliedSeq/committedSeq/behind/servedBy

const { rows, freshness } = await store.getBy("department", "eng");
// rows: StoreRow[] — every match; freshness.servedBy: which Node answered
```

`getBy` is the group/list lookup: one non-unique named value resolves
to **every** primary row carrying it. Pass `{ strict: true, waitMs }` to
bounded-wait for the serving replica to apply its committed frontier
rather than answering stale; non-strict reads still report
`freshness.behind` honestly.

## Iterating

```ts
for await (const row of store.iterate(256)) export(row);

const page = await store.page(afterKey, 256);   // one bounded page
page.nextKey;                                    // continuation, or null
page.pinnedSeq;                                  // journal position pinned to
```

`iterate`/`page` ride `/v1/state-stores/iterate` — the same bounded,
key-ordered row set replica catch-up serves — so `pinnedSeq` is the
iteration's freshness evidence.

## Lifecycle

```ts
await store.clear();                     // one journaled ClearAll
await store.drop();                      // or accounts.dropStateStore("employees")
```

- `clear` empties the store as one durable, idempotent mutation;
  replicas sweep rows and postings in bounded batches.
- `drop` tombstones the definition — the name cannot be recreated and
  every data path refuses. Rows already applied on replicas remain
  until a bounded reclaim pass.
- Feed-sourced stores: `accounts.defineStateStore(spec, "events")`
  materializes committed Feed history — the source Feed may cross
  Domains via its handle or `scoped.abs("other.events")`.

### Feed-sourced named keys

Named keys on a feed-sourced store declare a projection — how each
committed source record maps to typed lookup values. Every key carries
an `Extractor`:

```ts
const spec = StateStore.named("tagged")
  .addUniqueKey("passport", Extractor.metadata("pp"))
  .addNonUniqueKey("department", Extractor.json("dept"));
const store = await accounts.defineStateStore(spec, "events");
```

`Extractor.recordKey()` reads the record's key,
`Extractor.metadata("pp")` a Metadata entry, `Extractor.json("dept")` a
dotted JSON-path over the payload. Missing fields and unparseable
payloads project a `Null` posting rather than stalling replay. Manual
stores omit the extractor — `put` carries the values per row.

### WCL and typed commands

Everything above is a convenience over the Control Plane's two doors.
WCL spells `DEFINE`, `DROP`, `DESCRIBE`, and `SHOW` for stores (data ops
stay typed):

```ts
await client.wcl("DEFINE STATESTORE accounts.employees KEYS passport UNIQUE, department");
await client.wcl("DEFINE STATESTORE accounts.tagged FROM FEED accounts.events KEYS passport = METADATA 'pp' UNIQUE, department = JSON 'dept'");
await client.wcl("SHOW STATESTORES");
await client.wcl("DESCRIBE STATESTORE accounts.employees"); // stage incl. "dropped"
await client.wcl("DROP STATESTORE accounts.employees");
```

`commands` posts the typed command the facade builds for you:

```ts
await client.commands([
  { command: "define_state_store", name: "accounts.employees",
    source: { kind: "manual" },
    named_keys: [{ name: "passport", unique: true }] },
]);
```

## What a StateStore facade is **not**

- **Not a local store** — there is no in-process copy to drift from
  the Nodes. Every read goes to a replica; freshness evidence tells
  you how current it was.
- **Not unique on non-unique keys** — `getBy` always returns a list.

## Errors

| Where | Type | Meaning / remedy |
|---|---|---|
| `addUniqueKey`/`addNonUniqueKey`/`addKey` #11 / duplicate / blank | `Error` | Declaration contract (10-key bound, distinct names). |
| `define` spec + `source` + bare named keys | `Error` | Feed-sourced keys need an `Extractor` — checked before the call. |
| `define` manual spec + `Extractor` | `Error` | Extractors apply to feed-sourced stores only. |
| Data op on unbound spec | `Error` | `StateStore.named` builds a spec; bind via `domain.defineStateStore` or `domain.stateStore(name)`. |
| Unsafe/non-integer numeric value | `Error` | The wire carries exact i64 — pass a safe integer or bigint within range. |
| Undeclared named key / missing store | `Refused` 400 | Server-side contract — fix the declaration. |
| `mutationId` reused differently | `Refused` 409 | Retry with the original contents or a fresh ID. |
| No quorum / replica down | `Unavailable` 503 | Retry — the journal needs a quorum to commit. |
| `strict` read can't catch up | `Refused` 409 `index_behind` | Bounded wait expired; retry or drop `strict`. |
