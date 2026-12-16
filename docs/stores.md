# StateStore — coding guide

There is exactly one store: the **node-side StateStore** — durable,
RF3-replicated, Fjall-backed, and queryable from any Node. The SDK's
`StateStore` is a thin facade over it: it holds no rows, keeps no local
projection, and every operation is an HTTP call with freshness evidence.

## Declaring

Stores live inside Domains like Feeds do — declare through the Domain
handle and every name resolves inside it:

```csharp
var accounts = await client.GetDomainAsync("accounts");

var spec = StateStore.Named("employees")
    .AddUniqueKey("passport")        // unique: one row per value
    .AddNonUniqueKey("department");                   // non-unique: value -> many rows

var store = await accounts.DefineStateStoreAsync(spec);   // manual store: accounts.employees
// or a bound facade for an already-declared store:
var same = accounts.StateStore("employees");
```

`AddUniqueKey`/`AddNonUniqueKey` record declaration intent used by `DefineAsync` — named keys
are declared at creation; at most `StateStore.MaxNamedKeys` (10). Adding
a key to an existing store has no effect server-side.

## Binding a typed facade

The store carries raw bytes on the wire; `Codecs` decide what your
application sees (`accounts.Store(name, Codecs.Json<Employee>())` or
`accounts.StateStore(name)` for raw/UTF-8 access).

**Simple primary keys only:** StateStore lookups (`GetAsync`, `PutAsync`,
`DeleteAsync`, `IterateAsync`) match on exact wire bytes, so primary keys
must be a simple scalar type (`string`, `byte[]`, `long`, `int`, `bool`,
or `Guid`) bound via an `ISimpleKeyCodec<T>` (`Codecs.Utf8`, `Bytes`,
`Int64`, `Int32`, `Bool`, `Guid`). Passing a class/record or
`Codecs.Json<T>()` as a StateStore key throws `ArgumentException` at bind
time (class instances remain supported on **Feed** keys).

### Schema codecs — protobuf and Avro

The Riverbed is bytes-only, so schema formats are a client-side
concern: pass `Codecs.Protobuf<T>()` or `Codecs.Avro<T>()` when binding
`accounts.Store(name, valueCodec)`.

## Writing & `StoreKeySet`

Define a typed `AbstractStoreKeySet` subclass once for your store's secondary keys so every `PutAsync` is strongly typed, or use inline builders / dictionaries:

```csharp
public sealed class PassportKeySet : AbstractStoreKeySet
{
    public string? Passport   { get => Get<string>("passport");   set => Put("passport", value); }
    public string? Department { get => Get<string>("department"); set => Put("department", value); }

    public PassportKeySet WithPassport(string v)   => Put<PassportKeySet>("passport", v);
    public PassportKeySet WithDepartment(string v) => Put<PassportKeySet>("department", v);

    public static PassportKeySet With(string passport, string department)
        => new PassportKeySet().WithPassport(passport).WithDepartment(department);

    public static PassportKeySet Of(Action<PassportKeySet> builder)
    {
        var ks = new PassportKeySet();
        builder(ks);
        return ks;
    }
}

var profiles = accounts.Store("employees", Codecs.Json<Profile>());

// 1A. Static factory one-liner:
await profiles.PutAsync("emp-1", profile, PassportKeySet.With("P123", "eng"));

// 1B. C# object initializer:
await profiles.PutAsync("emp-1", profile, new PassportKeySet { Passport = "P123", Department = "eng" });

// 2A. Lambda on the KeySet class:
await profiles.PutAsync("emp-1", profile, PassportKeySet.Of(k => k.WithPassport("P123").WithDepartment("eng")));

// 2B. Bind the KeySet class onto the store so `k` is typed automatically:
var keyed = profiles.WithKeySet<PassportKeySet>();
await keyed.PutAsync("emp-1", profile, k => k.WithPassport("P123").WithDepartment("eng"));

// 3. Single default string fallback (maps to the store's first declared key):
await profiles.PutAsync("emp-1", profile, profile.Passport);

// Raw dictionary is still supported for dynamic keys:
await store.PutAsync("user-1", "profile-1"u8.ToArray(),
    new Dictionary<string, object?>
    {
        ["passport"] = "P111",
        ["department"] = "eng",
        ["salary"] = 92000L,
        ["active"] = true,
        ["badge"] = new byte[] { 1, 2 },
        ["note"] = null,
    });
await store.DeleteAsync("user-1");                      // mutationId generated
await store.PutAsync("user-1"u8.ToArray(), "profile-1"u8.ToArray(),
    named: new Dictionary<string, object?> { ["department"] = "eng" },
    metadata: new Dictionary<string, byte[]> { ["trace"] = "t-1"u8.ToArray() }); // optional row Metadata
await store.DeleteAsync("user-1", stableMutationUuid);
```

- `PutAsync` commits one journaled `put_row` through the store's RF3
  quorum and returns a `MutationResult(StoreId, MutationId, Sequence,
  Deduplicated)`.
- Named values are **typed**: `string` -> text, integral types
  (`byte`…`long`, `ulong`/`BigInteger` within i64) -> i64, `bool` ->
  bool, `byte[]` -> bytes, `null` -> null. An enumerable value carries
  one typed value per posting component. `float`/`double`/`decimal`
  are refused — the wire carries exact i64/text/bytes.
- Named values must match the store's declared keys — the server
  refuses undeclared names. `unique` claims arbitrate
  first-committed-wins by journal order.
- `mutationId` is the idempotency identity: retry a timed-out `PutAsync`
  with the same ID and it dedupes; reuse it with different contents and
  it conflicts.

## Reading

```csharp
var row = await store.GetAsync("user-1");                // StoreRow | null
row.Payload;                                               // byte[]
row.Metadata;               // IReadOnlyDictionary<string, byte[]>? optional row Metadata
row.CreatedAtNs;            // long Unix epoch ns when first created
row.UpdatedAtNs;            // long Unix epoch ns of last mutation
row.UpdateCount;            // long monotonic write count (1 on create)
row.Freshness;              // AppliedSeq / CommittedSeq / Behind / ServedBy

var result = await store.GetByAsync("department", "eng");
result.Rows;                              // IReadOnlyList<StoreRow> — every match
result.Freshness.ServedBy;                // which Node answered
```

`GetByAsync` is the group/list lookup: one non-unique named value
resolves to **every** primary row carrying it. `strict` + `wait` (`TimeSpan`)
bounded-waits for the serving replica to apply its committed frontier
rather than answering stale; non-strict reads still report
`Freshness.Behind` honestly.

## Iterating

```csharp
await foreach (var row in store.IterateAsync(limit: 256)) Export(row);

var page = await store.PageAsync(afterKey, 256);        // one bounded page
page.NextKey;                                    // continuation, or null
page.PinnedSeq;                                  // journal position pinned to
```

`IterateAsync`/`PageAsync` ride `/v1/state-stores/iterate` — the same
bounded, key-ordered row set replica catch-up serves — so `PinnedSeq`
is the iteration's freshness evidence.

## Lifecycle

```csharp
await store.ClearAsync();                       // one journaled ClearAll
await store.DropAsync();                        // or accounts.DropStateStoreAsync("employees")
```

- `ClearAsync` empties the store as one durable, idempotent mutation;
  replicas sweep rows and postings in bounded batches.
- `DropAsync` tombstones the definition — the name cannot be recreated
  and every data path refuses. Rows already applied on replicas remain
  until a bounded reclaim pass.
- Feed-sourced stores: `accounts.DefineStateStoreAsync(spec, "events")`
  materializes committed Feed history — the source feed resolves inside
  the same Domain (or pass a `Feed`/`Scoped.Absolute` handle to source
  across Domains).

### Feed-sourced named keys

Named keys on a feed-sourced store declare a projection — how each
committed source record maps to typed lookup values. Every key carries
an `Extractor`:

```csharp
var spec = StateStore.Named("tagged")
    .AddUniqueKey("passport", Extractor.Metadata("pp"))
    .AddNonUniqueKey("department", Extractor.Json("dept"));
var store = await accounts.DefineStateStoreAsync(spec, "events");
```

`Extractor.RecordKey()` reads the record's key,
`Extractor.Metadata("pp")` a Metadata entry, `Extractor.Json("dept")` a
dotted JSON-path over the payload. Missing fields and unparseable
payloads project a `Null` posting rather than stalling replay. Manual
stores omit the extractor — `Put` carries the values per row.

### WCL and typed commands

Everything above is a convenience over the Control Plane's two doors.
WCL spells `DEFINE`, `DROP`, `DESCRIBE`, and `SHOW` for stores (data ops
stay typed):

```csharp
await client.WclAsync("DEFINE STATESTORE accounts.employees KEYS department, passport UNIQUE");
await client.WclAsync("DEFINE STATESTORE accounts.tagged FROM FEED accounts.events KEYS passport = METADATA 'pp' UNIQUE, department = JSON 'dept'");
await client.WclAsync("SHOW STATESTORES");
await client.WclAsync("DESCRIBE STATESTORE accounts.employees"); // stage incl. "dropped"
await client.WclAsync("DROP STATESTORE accounts.employees");
```

`CommandsAsync` posts the typed command the facade builds for you:

```csharp
await client.CommandsAsync(new[]
{
    new JsonObject
    {
        ["command"] = "define_state_store",
        ["name"] = "accounts.employees",
        ["source"] = new JsonObject { ["kind"] = "manual" },
        ["named_keys"] = new JsonArray
            { new JsonObject { ["name"] = "passport", ["unique"] = true } },
    },
});
```

## What a StateStore facade is **not**

- **Not a local store** — there is no in-process copy to drift from
  the Nodes. Every read goes to a replica; freshness evidence tells
  you how current it was.
- **Not unique on non-unique keys** — `GetByAsync` always returns a list.

## Errors

| Where | Type | Meaning / remedy |
|---|---|---|
| `AddUniqueKey`/`AddNonUniqueKey`/`AddKey` #11 / duplicate / blank | `InvalidOperationException` / `ArgumentException` | Declaration contract (10-key bound, distinct names). |
| `DefineAsync` spec + `source` + bare named keys | `ArgumentException` | Feed-sourced keys need an `Extractor` — checked before the call. |
| `DefineAsync` manual spec + `Extractor` | `ArgumentException` | Extractors apply to feed-sourced stores only. |
| Data op on unbound spec | `InvalidOperationException` | `StateStore.Named` builds a spec; bind via `domain.DefineStateStoreAsync` or `domain.StateStore(name)`. |
| `float`/`double`/`decimal` named value | `ArgumentException` | The wire carries exact i64 — pass an integral type. |
| Undeclared named key / missing store | `WhitewaterException` 400 | Server-side contract — fix the declaration. |
| `mutationId` reused differently | `WhitewaterException` 409 | Retry with the original contents or a fresh ID. |
| No quorum / replica down | `WhitewaterException` 503 | Retry — the journal needs a quorum to commit. |
| `strict` read can't catch up | `WhitewaterException` 409 `index_behind` | Bounded wait expired; retry or drop `strict`. |
