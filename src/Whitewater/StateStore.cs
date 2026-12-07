using System.Text;
using System.Text.Json.Nodes;
using Whitewater.Internal;

namespace Whitewater;

/// <summary>
/// A thin facade over one node-side StateStore — the durable RF3 + Fjall
/// store on the Nodes is the only store; this object holds no rows.
/// Declare it with named keys, then put/get/delete/iterate:
///
/// <code>
/// var spec = StateStore.Named("accounts.employees")
///     .AddUniqueKey("passport").AddNonUniqueKey("department");
/// var store = await client.StateStores.DefineAsync(spec);
///
/// await store.PutAsync("user-1", "profile-1"u8.ToArray(),
///     new Dictionary&lt;string, object?&gt; { ["passport"] = "P111", ["department"] = "eng" });
/// var row = await store.GetAsync("user-1");                      // StoreRow | null
/// var rows = await store.GetByAsync("department", "eng");        // every match
/// await foreach (var r in store.IterateAsync()) { }              // key-ordered pages
/// await store.ClearAsync();
/// </code>
///
/// <see cref="AddKey"/> records declaration intent used by
/// <see cref="StateStoresClient.DefineAsync"/>; it does not mutate an
/// already-declared store (named keys are declared at creation). Named
/// values are typed — string, integral types/<see cref="System.Numerics.BigInteger"/>,
/// bool, byte[], or null; an enumerable value carries one typed value
/// per posting component.
/// </summary>
public sealed class StateStore
{
    /// <summary>Named secondary keys per store; matches the server declaration budget.</summary>
    public const int MaxNamedKeys = StateStoreLimits.MaxNamedKeys;

    private static readonly System.Collections.Concurrent.ConcurrentDictionary<string, string> DeclaredDefaultKeys =
        new(StringComparer.Ordinal);

    internal static void RegisterDefaultKey(string storeName, string defaultKey)
    {
        if (!string.IsNullOrWhiteSpace(storeName) && !string.IsNullOrWhiteSpace(defaultKey))
        {
            DeclaredDefaultKeys[WhitewaterClient.DottedName(storeName)] = defaultKey;
        }
    }

    private readonly List<NamedKey> _declaredKeys = new();
    private Transport? _transport;
    private string? _defaultKey;

    private StateStore(Transport? transport, string name)
    {
        _transport = transport;
        Name = name;
    }

    /// <summary>An unbound declaration spec for <see cref="StateStoresClient.DefineAsync"/>.</summary>
    public static StateStore Named(string name) => new(null, WhitewaterClient.DottedName(name));

    internal static StateStore Bound(Transport transport, string name)
    {
        if (SchemaRegistry.IsReservedStoreName(name))
        {
            throw new ArgumentException($"{SchemaRegistry.StoreName} is an internal schema registry store; use UpdateSchemaAsync / GetSchemaAsync / ListSchemasAsync");
        }
        return new(transport, WhitewaterClient.DottedName(name));
    }

    /// <summary>The store's dotted name.</summary>
    public string Name { get; }

    /// <summary>The absolute store name travels as a cross-Domain
    /// reference — a Pipe in another Domain can enrich from or write
    /// into this store.</summary>
    public static implicit operator Scoped(StateStore store)
        => Scoped.Absolute((store ?? throw new ArgumentNullException(nameof(store))).Name);

    /// <summary>
    /// Declare a named secondary key for Define (at most
    /// <see cref="MaxNamedKeys"/>). <paramref name="extractor"/> declares
    /// how replay projects each source-Feed record to this key's values —
    /// required on feed-sourced stores, refused on manual ones.
    /// </summary>
    public StateStore AddKey(string namedKey, bool unique = false, Extractor? extractor = null)
    {
        if (string.IsNullOrWhiteSpace(namedKey))
        {
            throw new ArgumentException("named key is required", nameof(namedKey));
        }
        if (_declaredKeys.Any(k => k.Name == namedKey))
        {
            throw new ArgumentException($"duplicate named key: {namedKey}", nameof(namedKey));
        }
        if (_declaredKeys.Count >= MaxNamedKeys)
        {
            throw new InvalidOperationException(
                $"a StateStore declares at most {MaxNamedKeys} named keys");
        }
        _declaredKeys.Add(new NamedKey(namedKey, unique, extractor));
        return this;
    }

    /// <summary>
    /// Declare a <b>unique</b> named key — one value resolves to at most
    /// one primary row (<c>AddKey(namedKey, unique: true, extractor)</c>).
    /// </summary>
    public StateStore AddUniqueKey(string namedKey, Extractor? extractor = null)
        => AddKey(namedKey, unique: true, extractor);

    /// <summary>
    /// Declare a <b>non-unique</b> named key — one value lists every
    /// matching primary row (<c>AddKey(namedKey, unique: false, extractor)</c>).
    /// </summary>
    public StateStore AddNonUniqueKey(string namedKey, Extractor? extractor = null)
        => AddKey(namedKey, unique: false, extractor);

    /// <summary>The declared named keys, in declaration order.</summary>
    public IReadOnlyList<NamedKey> NamedKeys => _declaredKeys.ToArray();

    private Transport BoundTransport => _transport
        ?? throw new InvalidOperationException(
            "unbound StateStore spec — pass it to client.StateStores.DefineAsync() "
            + "or get a bound facade via client.StateStore(name)");

    internal StateStore Bind(Transport transport)
    {
        _transport = transport;
        return this;
    }

    /// <summary>
    /// Insert or replace one row. <paramref name="named"/> maps a declared
    /// named key to a typed value (or an enumerable for multi-component
    /// postings). <paramref name="mutationId"/> is the caller-owned
    /// idempotency identity; null generates one.
    /// </summary>
    /// <summary>Bind the default secondary-key name used by the single-string <c>PutAsync</c> overload.</summary>
    public StateStore WithDefaultKey(string defaultKeyName)
    {
        if (string.IsNullOrWhiteSpace(defaultKeyName))
        {
            throw new ArgumentException("defaultKeyName must not be blank", nameof(defaultKeyName));
        }
        _defaultKey = defaultKeyName;
        return this;
    }

    internal string ResolveDefaultKeyName()
        => _defaultKey
           ?? (_declaredKeys.Count > 0 ? _declaredKeys[0].Name : null)
           ?? (DeclaredDefaultKeys.TryGetValue(Name, out var registered) ? registered : "default");

    /// <summary>Insert or replace one row with a typed <see cref="IStoreKeySet"/>.</summary>
    public Task<MutationResult> PutAsync(
        byte[] key,
        byte[] payload,
        IStoreKeySet keys,
        Guid? mutationId = null,
        CancellationToken ct = default)
        => PutAsync(key, payload, keys?.ToDictionary(), mutationId, ct);

    /// <summary>UTF-8 <paramref name="key"/> convenience for <see cref="PutAsync(byte[], byte[], IStoreKeySet, Guid?, CancellationToken)"/>.</summary>
    public Task<MutationResult> PutAsync(
        string key,
        byte[] payload,
        IStoreKeySet keys,
        Guid? mutationId = null,
        CancellationToken ct = default)
        => PutAsync(Encoding.UTF8.GetBytes(key), payload, keys, mutationId, ct);

    /// <summary>UTF-8 <paramref name="key"/> convenience for <see cref="PutAsync(byte[], byte[], Action{StoreKeySet}, Guid?, CancellationToken)"/>.</summary>
    public Task<MutationResult> PutAsync(
        string key,
        byte[] payload,
        Action<StoreKeySet> keyBuilder,
        Guid? mutationId = null,
        CancellationToken ct = default)
        => PutAsync(Encoding.UTF8.GetBytes(key), payload, keyBuilder, mutationId, ct);

    /// <summary>UTF-8 <paramref name="key"/> convenience for the single-secondary-key <see cref="PutAsync(byte[], byte[], string, Guid?, CancellationToken)"/>.</summary>
    public Task<MutationResult> PutAsync(
        string key,
        byte[] payload,
        string singleSecondaryKey,
        Guid? mutationId = null,
        CancellationToken ct = default)
        => PutAsync(Encoding.UTF8.GetBytes(key), payload, singleSecondaryKey, mutationId, ct);

    /// <summary>UTF-8 <paramref name="key"/> convenience for <see cref="PutAsync(byte[], byte[], IReadOnlyDictionary{string, object?}, Guid?, CancellationToken)"/>.</summary>
    public Task<MutationResult> PutAsync(
        string key,
        byte[] payload,
        IReadOnlyDictionary<string, object?>? named = null,
        Guid? mutationId = null,
        CancellationToken ct = default)
        => PutAsync(Encoding.UTF8.GetBytes(key), payload, named, mutationId, ct);

    /// <summary>Insert or replace one row with an inline <see cref="StoreKeySet"/> builder.</summary>
    public Task<MutationResult> PutAsync(
        byte[] key,
        byte[] payload,
        Action<StoreKeySet> keyBuilder,
        Guid? mutationId = null,
        CancellationToken ct = default)
        => PutAsync(key, payload, StoreKeySet.Of(keyBuilder).ToDictionary(), mutationId, ct);

    /// <summary>Single-string secondary-key fallback: maps <paramref name="singleSecondaryKey"/> to the store's first declared named key (or <see cref="WithDefaultKey"/>).</summary>
    public Task<MutationResult> PutAsync(
        byte[] key,
        byte[] payload,
        string singleSecondaryKey,
        Guid? mutationId = null,
        CancellationToken ct = default)
        => PutAsync(
            key,
            payload,
            singleSecondaryKey is null
                ? null
                : new Dictionary<string, object?> { [ResolveDefaultKeyName()] = singleSecondaryKey },
            mutationId,
            ct);

    public async Task<MutationResult> PutAsync(
        byte[] key,
        byte[] payload,
        IReadOnlyDictionary<string, object?>? named = null,
        Guid? mutationId = null,
        CancellationToken ct = default,
        IReadOnlyDictionary<string, byte[]>? metadata = null)
    {
        ArgumentNullException.ThrowIfNull(key);
        ArgumentNullException.ThrowIfNull(payload);
        await BoundTransport.SchemaRegistry.ValidateResourceWriteAsync(Name, key, payload, ct).ConfigureAwait(false);
        var op = new JsonObject
        {
            ["kind"] = "put_row",
            ["key_base64"] = Convert.ToBase64String(key),
            ["payload_base64"] = Convert.ToBase64String(payload),
        };
        if (named is { Count: > 0 })
        {
            op["named"] = Wire.NamedValues(named);
        }
        if (metadata is { Count: > 0 })
        {
            var wireMetadata = new JsonObject();
            foreach (var pair in metadata)
            {
                wireMetadata[pair.Key] = Convert.ToBase64String(pair.Value);
            }
            op["metadata_base64"] = wireMetadata;
        }
        var body = new JsonObject
        {
            ["store"] = Name,
            ["mutation_id"] = (mutationId ?? Guid.NewGuid()).ToString(),
            ["op"] = op,
        };
        return Wire.MutationResultOf(await BoundTransport
            .PostAsync("/v1/state-stores/mutate", body, ct).ConfigureAwait(false));
    }

    /// <summary>UTF-8 <paramref name="key"/> convenience for <see cref="GetAsync(byte[], bool, TimeSpan?, CancellationToken)"/>.</summary>
    public Task<StoreRow?> GetAsync(
        string key,
        bool strict = false,
        TimeSpan? wait = null,
        CancellationToken ct = default)
        => GetAsync(Encoding.UTF8.GetBytes(key), strict, wait, ct);

    /// <summary>
    /// Primary-key read with freshness evidence on the returned row; null
    /// when absent. <paramref name="strict"/> bounded-waits
    /// (<paramref name="wait"/>) for the serving replica to apply its
    /// committed frontier rather than answering stale.
    /// </summary>
    public async Task<StoreRow?> GetAsync(
        byte[] key,
        bool strict = false,
        TimeSpan? wait = null,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(key);
        var body = new JsonObject
        {
            ["store"] = Name,
            ["key_base64"] = Convert.ToBase64String(key),
            ["strict"] = strict,
        };
        if (wait.HasValue)
        {
            body["wait_ms"] = (long)wait.Value.TotalMilliseconds;
        }
        var response = await BoundTransport
            .PostAsync("/v1/state-stores/lookup", body, ct).ConfigureAwait(false);
        if (response?["found"]?.GetValue<bool>() != true)
        {
            return null;
        }
        var cursor = response["applied_cursor"]?.GetValue<string>();
        return new StoreRow(
            key,
            Convert.FromBase64String(response["payload_base64"]!.GetValue<string>()),
            string.IsNullOrEmpty(cursor) ? null : cursor,
            Wire.StoreFreshnessOf(response),
            Wire.RowMetadataOf(response),
            Wire.RowLongOf(response, "created_at_ns"),
            Wire.RowLongOf(response, "updated_at_ns"),
            Wire.RowLongOf(response, "update_count"));
    }

    /// <summary>
    /// Named-key lookup: every primary row the value points at, plus the
    /// serving replica's freshness evidence. <paramref name="value"/> is a
    /// typed scalar or an enumerable for multi-component postings.
    /// </summary>
    public async Task<StoreRows> GetByAsync(
        string namedKey,
        object? value,
        int? limit = null,
        bool strict = false,
        TimeSpan? wait = null,
        CancellationToken ct = default)
    {
        var values = new JsonArray();
        if (value is System.Collections.IEnumerable list and not string and not byte[])
        {
            foreach (var component in list)
            {
                values.Add(Wire.IndexValue(component));
            }
        }
        else
        {
            values.Add(Wire.IndexValue(value));
        }
        var body = new JsonObject
        {
            ["store"] = Name,
            ["named_key"] = namedKey,
            ["values"] = values,
            ["strict"] = strict,
        };
        if (limit.HasValue)
        {
            body["limit"] = limit.Value;
        }
        if (wait.HasValue)
        {
            body["wait_ms"] = (long)wait.Value.TotalMilliseconds;
        }
        return Wire.StoreRowsOf(await BoundTransport
            .PostAsync("/v1/state-stores/get-by", body, ct).ConfigureAwait(false));
    }

    /// <summary>UTF-8 <paramref name="key"/> convenience for <see cref="DeleteAsync(byte[], Guid?, CancellationToken)"/>.</summary>
    public Task<MutationResult> DeleteAsync(
        string key, Guid? mutationId = null, CancellationToken ct = default)
        => DeleteAsync(Encoding.UTF8.GetBytes(key), mutationId, ct);

    /// <summary>Remove the row and its named postings.</summary>
    public async Task<MutationResult> DeleteAsync(
        byte[] key, Guid? mutationId = null, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(key);
        var body = new JsonObject
        {
            ["store"] = Name,
            ["mutation_id"] = (mutationId ?? Guid.NewGuid()).ToString(),
            ["op"] = new JsonObject
            {
                ["kind"] = "delete_row",
                ["key_base64"] = Convert.ToBase64String(key),
            },
        };
        return Wire.MutationResultOf(await BoundTransport
            .PostAsync("/v1/state-stores/mutate", body, ct).ConfigureAwait(false));
    }

    /// <summary>
    /// One bounded iteration page in primary-key order — the same row
    /// set replica transfer serves, pinned to <see cref="StorePage.PinnedSeq"/>.
    /// </summary>
    public async Task<StorePage> PageAsync(
        byte[]? afterKey = null, int? limit = null, CancellationToken ct = default)
    {
        var body = new JsonObject { ["store"] = Name };
        if (afterKey != null)
        {
            body["after_key_base64"] = Convert.ToBase64String(afterKey);
        }
        if (limit.HasValue)
        {
            body["limit"] = limit.Value;
        }
        return Wire.StorePageOf(await BoundTransport
            .PostAsync("/v1/state-stores/iterate", body, ct).ConfigureAwait(false));
    }

    /// <summary>Async-enumerate every row in primary-key order across bounded pages.</summary>
    public async IAsyncEnumerable<StoreRow> IterateAsync(
        int? limit = null,
        [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken ct = default)
    {
        byte[]? after = null;
        while (true)
        {
            var page = await PageAsync(after, limit, ct).ConfigureAwait(false);
            foreach (var row in page.Rows)
            {
                yield return row;
            }
            if (page.NextKey == null)
            {
                yield break;
            }
            after = page.NextKey;
        }
    }

    /// <summary>Empty the store as one journaled mutation — durable and
    /// idempotent under <paramref name="mutationId"/> retries (null generates one).</summary>
    public async Task<MutationResult> ClearAsync(Guid? mutationId = null, CancellationToken ct = default)
    {
        var body = new JsonObject
        {
            ["store"] = Name,
            ["mutation_id"] = (mutationId ?? Guid.NewGuid()).ToString(),
        };
        return Wire.MutationResultOf(await BoundTransport
            .PostAsync("/v1/state-stores/clear", body, ct).ConfigureAwait(false));
    }

    /// <summary>Tombstone the store: the name cannot be recreated and
    /// every data path refuses. Applied rows remain on replicas until reclaim.</summary>
    public async Task<ControlExecution> DropAsync(CancellationToken ct = default)
    {
        var body = new JsonObject
        {
            ["request_id"] = Guid.NewGuid().ToString(),
            ["commands"] = new JsonArray(new JsonObject
            {
                ["command"] = "drop",
                ["kind"] = "state_store",
                ["name"] = Name,
            }),
        };
        return Wire.ControlExecution(await BoundTransport
            .PostAsync("/v1/admin/commands", body, ct).ConfigureAwait(false));
    }
}
