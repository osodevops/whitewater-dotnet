using System.Collections.Concurrent;
using System.Globalization;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.RegularExpressions;
using Whitewater.Internal;

namespace Whitewater;

public enum SchemaTarget
{
    Key,
    Message,
}

public enum SchemaType
{
    Json,
    Avro,
    Protobuf,
}

public enum SchemaCompatibility
{
    None,
    Backward,
    BackwardTransitive,
    Forward,
    ForwardTransitive,
    Full,
    FullTransitive,
}

public sealed record SchemaVersion(
    int Version,
    SchemaType Type,
    string Definition,
    long CreatedAtNs);

public sealed record SchemaEntry(
    string Key,
    string Resource,
    SchemaTarget Target,
    SchemaType Type,
    SchemaCompatibility Compatibility,
    int Version,
    string Definition,
    long UpdatedAtNs,
    IReadOnlyList<SchemaVersion> Versions,
    bool ReadOnly = false,
    string? SourceKey = null,
    string? SourceCluster = null,
    IReadOnlyList<string>? LinkedTargets = null);

public sealed record SchemaCompatibilityResult(
    bool Compatible,
    IReadOnlyList<string> Messages);

public sealed class SchemaRegistry
{
    public const string StoreDomain = "whitewater";
    public const string StoreName = "whitewater.schema.registry";
    public static readonly TimeSpan DefaultCacheTtl = TimeSpan.FromMinutes(5);

    private sealed record CachedSlot(SchemaEntry? Entry, Func<byte[], IReadOnlyList<string>>? Validate, long ExpiresAtMs);

    private readonly Transport _transport;
    private readonly ConcurrentDictionary<string, CachedSlot> _slotCache = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, string> _writerFeeds = new(StringComparer.Ordinal);
    private long _cacheTtlMs = (long)DefaultCacheTtl.TotalMilliseconds;
    private long _lookupCount;
    private volatile bool _storeEnsured;

    public SchemaRegistry SetCacheTtl(TimeSpan ttl)
    {
        _cacheTtlMs = Math.Max(0L, (long)ttl.TotalMilliseconds);
        return this;
    }

    public long LookupCount => Interlocked.Read(ref _lookupCount);

    internal SchemaRegistry(Transport transport)
    {
        _transport = transport;
    }

    public static bool IsReservedStoreName(string? name)
    {
        if (string.IsNullOrWhiteSpace(name)) return false;
        var norm = name.Trim().ToLowerInvariant();
        return norm is StoreName or "schema.registry" or "schema-registry" or "whitewater.schema-registry";
    }

    public static string TargetWire(SchemaTarget target) =>
        target == SchemaTarget.Key ? "key" : "message";

    public static SchemaTarget ParseTarget(string? raw) =>
        (raw ?? "message").Trim().ToLowerInvariant() switch
        {
            "key" or "k" => SchemaTarget.Key,
            "message" or "value" or "val" or "msg" or "m" or "v" => SchemaTarget.Message,
            _ => throw new ArgumentException($"unknown schema target: {raw}"),
        };

    public static string TypeWire(SchemaType type) => type switch
    {
        SchemaType.Json => "JSON",
        SchemaType.Avro => "AVRO",
        SchemaType.Protobuf => "PROTOBUF",
        _ => "JSON",
    };

    public static SchemaType ParseType(string? raw) =>
        (raw ?? "JSON").Trim().ToUpperInvariant() switch
        {
            "JSON" or "JSONSCHEMA" or "JSON_SCHEMA" => SchemaType.Json,
            "AVRO" => SchemaType.Avro,
            "PROTOBUF" or "PROTO" or "PROTO2" or "PROTO3" => SchemaType.Protobuf,
            _ => throw new ArgumentException($"unknown schema type: {raw}"),
        };

    public static string CompatibilityWire(SchemaCompatibility compat) => compat switch
    {
        SchemaCompatibility.None => "NONE",
        SchemaCompatibility.Backward => "BACKWARD",
        SchemaCompatibility.BackwardTransitive => "BACKWARD_TRANSITIVE",
        SchemaCompatibility.Forward => "FORWARD",
        SchemaCompatibility.ForwardTransitive => "FORWARD_TRANSITIVE",
        SchemaCompatibility.Full => "FULL",
        SchemaCompatibility.FullTransitive => "FULL_TRANSITIVE",
        _ => "BACKWARD",
    };

    public static SchemaCompatibility ParseCompatibility(string? raw) =>
        (raw ?? "BACKWARD").Trim().ToUpperInvariant() switch
        {
            "NONE" => SchemaCompatibility.None,
            "BACKWARD" => SchemaCompatibility.Backward,
            "BACKWARD_TRANSITIVE" => SchemaCompatibility.BackwardTransitive,
            "FORWARD" => SchemaCompatibility.Forward,
            "FORWARD_TRANSITIVE" => SchemaCompatibility.ForwardTransitive,
            "FULL" => SchemaCompatibility.Full,
            "FULL_TRANSITIVE" => SchemaCompatibility.FullTransitive,
            _ => SchemaCompatibility.Backward,
        };

    public static string ComposeRegistryKey(string resource, SchemaTarget target)
    {
        var norm = WhitewaterClient.DottedName((resource ?? "").Trim().Split('|')[0].Trim());
        return $"{norm}|{TargetWire(target)}";
    }

    internal void RegisterWriterFeed(string writer, string feed)
    {
        if (!string.IsNullOrWhiteSpace(writer) && !string.IsNullOrWhiteSpace(feed))
        {
            _writerFeeds[writer] = feed;
        }
    }

    internal string? FeedForWriter(string writer) =>
        _writerFeeds.TryGetValue(writer, out var f) ? f : null;

    public void RefreshCache() => _slotCache.Clear();

    public async Task ValidateResourceWriteAsync(
        string resource, byte[]? keyBytes, byte[]? messageBytes, CancellationToken ct = default)
    {
        if (string.IsNullOrWhiteSpace(resource) || IsReservedStoreName(resource)) return;
        var norm = WhitewaterClient.DottedName(resource.Trim().Split('|')[0].Trim());
        var violations = new List<string>();
        var keySlot = await ResolveSlotAsync(norm, SchemaTarget.Key, ct).ConfigureAwait(false);
        if (keySlot.Entry != null && keySlot.Validate != null && keyBytes is { Length: > 0 })
        {
            foreach (var err in keySlot.Validate(keyBytes))
            {
                violations.Add($"{norm}|key ({TypeWire(keySlot.Entry.Type)}): {err}");
            }
        }
        var msgSlot = await ResolveSlotAsync(norm, SchemaTarget.Message, ct).ConfigureAwait(false);
        if (msgSlot.Entry != null && msgSlot.Validate != null)
        {
            foreach (var err in msgSlot.Validate(messageBytes ?? Array.Empty<byte>()))
            {
                violations.Add($"{norm}|message ({TypeWire(msgSlot.Entry.Type)}): {err}");
            }
        }
        if (violations.Count > 0)
        {
            throw new WhitewaterException.SchemaValidation(
                $"Schema validation failed for {norm}: {string.Join("; ", violations)}",
                violations);
        }
    }

    private async Task<CachedSlot> ResolveSlotAsync(
        string resource, SchemaTarget target, CancellationToken ct)
    {
        var regKey = ComposeRegistryKey(resource, target);
        var now = Environment.TickCount64;
        if (_slotCache.TryGetValue(regKey, out var cached) && (cached.Entry == null || now < cached.ExpiresAtMs))
        {
            return cached;
        }
        var entry = await LookupDirectAsync(resource, target, ct).ConfigureAwait(false);
        if (entry == null)
        {
            var emptySlot = new CachedSlot(null, null, long.MaxValue);
            _slotCache[regKey] = emptySlot;
            return emptySlot;
        }
        var slot = new CachedSlot(entry, CompileValidator(entry.Type, entry.Definition), now + Interlocked.Read(ref _cacheTtlMs));
        _slotCache[regKey] = slot;
        return slot;
    }

    public Task<SchemaEntry?> GetSchemaAsync(
        string resource, SchemaTarget target, CancellationToken ct = default)
        => LookupDirectAsync(resource, target, ct);

    private async Task<SchemaEntry?> LookupDirectAsync(
        string resource, SchemaTarget target, CancellationToken ct)
    {
        var regKey = ComposeRegistryKey(resource, target);
        Interlocked.Increment(ref _lookupCount);
        try
        {
            var body = new JsonObject
            {
                ["store"] = StoreName,
                ["key_base64"] = Convert.ToBase64String(Encoding.UTF8.GetBytes(regKey)),
                ["strict"] = false,
            };
            var resp = await _transport.PostAsync("/v1/state-stores/lookup", body, ct).ConfigureAwait(false);
            if (resp?["found"]?.GetValue<bool>() != true || resp["payload_base64"] == null)
            {
                return null;
            }
            var bytes = Convert.FromBase64String(resp["payload_base64"]!.GetValue<string>());
            var json = JsonNode.Parse(bytes) as JsonObject;
            if (json == null || string.IsNullOrWhiteSpace(json["definition"]?.GetValue<string>()))
            {
                return null;
            }
            return ParseEntryWire(regKey, json);
        }
        catch
        {
            return null;
        }
    }

    public async Task<SchemaCompatibilityResult> CheckCompatibilityAsync(
        string resource,
        string definition,
        SchemaTarget target,
        SchemaType type,
        CancellationToken ct = default)
    {
        var existing = await LookupDirectAsync(resource, target, ct).ConfigureAwait(false);
        if (existing == null)
        {
            var errs = ValidateDefinition(type, definition);
            return new SchemaCompatibilityResult(errs.Count == 0, errs);
        }
        return EvaluateCompatibility(type, definition, existing.Versions, existing.Compatibility);
    }

    public async Task<SchemaEntry> UpdateSchemaAsync(
        string resource,
        string definition,
        SchemaTarget target,
        SchemaType type,
        SchemaCompatibility? compatibility = null,
        CancellationToken ct = default)
    {
        if (IsReservedStoreName(resource))
        {
            throw new ArgumentException($"{StoreName} is an internal system store");
        }
        var regKey = ComposeRegistryKey(resource, target);
        var normRes = regKey.Split('|')[0];
        var defIssues = ValidateDefinition(type, definition);
        if (defIssues.Count > 0)
        {
            throw new WhitewaterException.SchemaValidation(
                $"Invalid {TypeWire(type)} schema definition: {string.Join("; ", defIssues)}",
                defIssues);
        }
        await EnsureStoreExistsAsync(ct).ConfigureAwait(false);
        var existing = await LookupDirectAsync(normRes, target, ct).ConfigureAwait(false);
        var nowNs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() * 1_000_000L;
        SchemaEntry nextEntry;
        if (existing == null)
        {
            var mode = compatibility ?? SchemaCompatibility.Backward;
            var v1 = new SchemaVersion(1, type, definition, nowNs);
            nextEntry = new SchemaEntry(regKey, normRes, target, type, mode, 1, definition, nowNs, new[] { v1 });
        }
        else
        {
            if (existing.ReadOnly)
            {
                throw new WhitewaterException.SchemaValidation(
                    $"{regKey} is a read-only linked schema (source: {existing.SourceKey ?? existing.Key}) — update the source schema instead");
            }
            var mode = compatibility ?? existing.Compatibility;
            if (existing.Type == type && existing.Definition.Trim() == definition.Trim())
            {
                if (mode == existing.Compatibility)
                {
                    _slotCache[regKey] = new CachedSlot(existing, CompileValidator(existing.Type, existing.Definition), Environment.TickCount64 + Interlocked.Read(ref _cacheTtlMs));
                    return existing;
                }
                nextEntry = existing with { Compatibility = mode, UpdatedAtNs = nowNs };
            }
            else
            {
                var compat = EvaluateCompatibility(type, definition, existing.Versions, mode);
                if (!compat.Compatible)
                {
                    throw new WhitewaterException.SchemaValidation(
                        $"Incompatible schema evolution for {regKey} ({CompatibilityWire(mode)}): {string.Join("; ", compat.Messages)}",
                        compat.Messages);
                }
                var nextV = existing.Version + 1;
                var nextVersions = new List<SchemaVersion>(existing.Versions)
                {
                    new(nextV, type, definition, nowNs),
                };
                nextEntry = new SchemaEntry(regKey, normRes, target, type, mode, nextV, definition, nowNs, nextVersions, false, null, null, existing.LinkedTargets);
            }
        }
        await PutEntryAsync(regKey, nextEntry, ct).ConfigureAwait(false);
        var validator = CompileValidator(nextEntry.Type, nextEntry.Definition);
        _slotCache[regKey] = new CachedSlot(nextEntry, validator, Environment.TickCount64 + Interlocked.Read(ref _cacheTtlMs));
        if (nextEntry.LinkedTargets != null)
        {
            foreach (var lk in nextEntry.LinkedTargets)
            {
                var parts = lk.Split('|', 2);
                var copy = nextEntry with
                {
                    Key = lk,
                    Resource = parts[0],
                    Target = ParseTarget(parts.Length > 1 ? parts[1] : "message"),
                    ReadOnly = true,
                    SourceKey = nextEntry.Key,
                    SourceCluster = null,
                    LinkedTargets = Array.Empty<string>(),
                };
                await PutEntryAsync(lk, copy, ct).ConfigureAwait(false);
                _slotCache[lk] = new CachedSlot(copy, validator, Environment.TickCount64 + Interlocked.Read(ref _cacheTtlMs));
            }
        }
        return nextEntry;
    }

    public async Task<SchemaEntry> UpdateCompatibilityAsync(
        string resource,
        SchemaTarget target,
        SchemaCompatibility compatibility,
        CancellationToken ct = default)
    {
        var regKey = ComposeRegistryKey(resource, target);
        var existing = await LookupDirectAsync(resource, target, ct).ConfigureAwait(false)
            ?? throw new WhitewaterException.Refused(404, "schema.not_found", $"Schema not found for {regKey}");
        var updated = existing with
        {
            Compatibility = compatibility,
            UpdatedAtNs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() * 1_000_000L,
        };
        await PutEntryAsync(regKey, updated, ct).ConfigureAwait(false);
        _slotCache[regKey] = new CachedSlot(updated, CompileValidator(updated.Type, updated.Definition), Environment.TickCount64 + Interlocked.Read(ref _cacheTtlMs));
        return updated;
    }

    public async Task<SchemaEntry> LinkSchemaAsync(
        string sourceResource,
        SchemaTarget sourceTarget,
        string linkedResource,
        SchemaTarget linkedTarget,
        CancellationToken ct = default)
    {
        if (IsReservedStoreName(linkedResource))
        {
            throw new ArgumentException($"{StoreName} is an internal system store");
        }
        var sourceKey = ComposeRegistryKey(sourceResource, sourceTarget);
        var linkedKey = ComposeRegistryKey(linkedResource, linkedTarget);
        var owner = await LookupDirectAsync(sourceResource, sourceTarget, ct).ConfigureAwait(false)
            ?? throw new WhitewaterException.Refused(404, "schema.not_found", $"Source schema not found: {sourceKey}");
        if (owner.ReadOnly)
        {
            throw new WhitewaterException.SchemaValidation($"{sourceKey} is itself a read-only linked schema");
        }
        await EnsureStoreExistsAsync(ct).ConfigureAwait(false);
        var nextTargets = new List<string>(owner.LinkedTargets ?? Array.Empty<string>());
        if (!nextTargets.Contains(linkedKey)) nextTargets.Add(linkedKey);
        var nowNs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() * 1_000_000L;
        var updatedOwner = owner with { UpdatedAtNs = nowNs, LinkedTargets = nextTargets };
        await PutEntryAsync(sourceKey, updatedOwner, ct).ConfigureAwait(false);
        var validator = CompileValidator(updatedOwner.Type, updatedOwner.Definition);
        _slotCache[sourceKey] = new CachedSlot(updatedOwner, validator, Environment.TickCount64 + Interlocked.Read(ref _cacheTtlMs));

        var copy = updatedOwner with
        {
            Key = linkedKey,
            Resource = linkedKey.Split('|')[0],
            Target = linkedTarget,
            ReadOnly = true,
            SourceKey = sourceKey,
            SourceCluster = null,
            LinkedTargets = Array.Empty<string>(),
        };
        await PutEntryAsync(linkedKey, copy, ct).ConfigureAwait(false);
        _slotCache[linkedKey] = new CachedSlot(copy, validator, Environment.TickCount64 + Interlocked.Read(ref _cacheTtlMs));
        return copy;
    }

    public async Task<SchemaEntry> ReplicateEntryAsync(
        SchemaEntry sourceEntry, string sourceCluster, CancellationToken ct = default)
    {
        await EnsureStoreExistsAsync(ct).ConfigureAwait(false);
        var replica = sourceEntry with
        {
            UpdatedAtNs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() * 1_000_000L,
            ReadOnly = true,
            SourceKey = sourceEntry.SourceKey ?? sourceEntry.Key,
            SourceCluster = sourceCluster,
            LinkedTargets = Array.Empty<string>(),
        };
        await PutEntryAsync(replica.Key, replica, ct).ConfigureAwait(false);
        var validator = CompileValidator(replica.Type, replica.Definition);
        _slotCache[replica.Key] = new CachedSlot(replica, validator, Environment.TickCount64 + Interlocked.Read(ref _cacheTtlMs));
        return replica;
    }

    public async Task<bool> RemoveSchemaAsync(
        string resource, SchemaTarget target, CancellationToken ct = default)
    {
        var regKey = ComposeRegistryKey(resource, target);
        var existing = await LookupDirectAsync(resource, target, ct).ConfigureAwait(false);
        if (existing == null)
        {
            _slotCache.TryRemove(regKey, out _);
            return false;
        }
        await EnsureStoreExistsAsync(ct).ConfigureAwait(false);
        var body = new JsonObject
        {
            ["store"] = StoreName,
            ["mutation_id"] = Guid.NewGuid().ToString(),
            ["op"] = new JsonObject
            {
                ["kind"] = "delete_row",
                ["key_base64"] = Convert.ToBase64String(Encoding.UTF8.GetBytes(regKey)),
            },
        };
        await _transport.PostAsync("/v1/state-stores/mutate", body, ct).ConfigureAwait(false);
        _slotCache.TryRemove(regKey, out _);
        return true;
    }

    public async Task<IReadOnlyList<SchemaEntry>> ListSchemasAsync(CancellationToken ct = default)
    {
        var list = new List<SchemaEntry>();
        string? afterKeyB64 = null;
        while (true)
        {
            var body = new JsonObject { ["store"] = StoreName, ["limit"] = 256 };
            if (afterKeyB64 != null) body["after_key_base64"] = afterKeyB64;
            JsonNode? resp;
            try
            {
                resp = await _transport.PostAsync("/v1/state-stores/iterate", body, ct).ConfigureAwait(false);
            }
            catch (WhitewaterException ex) when (ex is WhitewaterException.Refused or WhitewaterException.Unavailable)
            {
                var msg = ex.Message.ToLowerInvariant();
                if (msg.Contains("does not exist") || msg.Contains("not found") || msg.Contains("no mutation-journal"))
                {
                    return Array.Empty<SchemaEntry>();
                }
                throw;
            }
            if (resp?["rows"] is not JsonArray rows || rows.Count == 0) break;
            foreach (var row in rows)
            {
                try
                {
                    var key = Encoding.UTF8.GetString(Convert.FromBase64String(row!["key_base64"]!.GetValue<string>()));
                    var payload = Convert.FromBase64String(row["payload_base64"]!.GetValue<string>());
                    if (JsonNode.Parse(payload) is JsonObject obj)
                    {
                        list.Add(ParseEntryWire(key, obj));
                    }
                }
                catch
                {
                }
            }
            var next = resp["next_after_key_base64"]?.GetValue<string>();
            if (string.IsNullOrEmpty(next)) break;
            afterKeyB64 = next;
        }
        list.Sort((a, b) => string.CompareOrdinal(a.Key, b.Key));
        return list;
    }

    private async Task PutEntryAsync(string regKey, SchemaEntry entry, CancellationToken ct)
    {
        var payload = Encoding.UTF8.GetBytes(SerializeEntryWire(entry).ToJsonString());
        var body = new JsonObject
        {
            ["store"] = StoreName,
            ["mutation_id"] = Guid.NewGuid().ToString(),
            ["op"] = new JsonObject
            {
                ["kind"] = "put_row",
                ["key_base64"] = Convert.ToBase64String(Encoding.UTF8.GetBytes(regKey)),
                ["payload_base64"] = Convert.ToBase64String(payload),
            },
        };
        await _transport.PostAsync("/v1/state-stores/mutate", body, ct).ConfigureAwait(false);
    }

    private async Task EnsureStoreExistsAsync(CancellationToken ct)
    {
        if (_storeEnsured) return;
        try
        {
            await _transport.PostAsync("/v1/admin/commands", new JsonObject
            {
                ["request_id"] = Guid.NewGuid().ToString(),
                ["commands"] = new JsonArray(new JsonObject { ["command"] = "create_domain", ["name"] = StoreDomain }),
            }, ct).ConfigureAwait(false);
        }
        catch (WhitewaterException ex) when (ex.Message.Contains("exist", StringComparison.OrdinalIgnoreCase))
        {
        }
        try
        {
            await _transport.PostAsync("/v1/admin/commands", new JsonObject
            {
                ["request_id"] = Guid.NewGuid().ToString(),
                ["commands"] = new JsonArray(new JsonObject
                {
                    ["command"] = "define_state_store",
                    ["name"] = StoreName,
                    ["source"] = new JsonObject { ["kind"] = "manual" },
                    ["named_keys"] = new JsonArray(),
                }),
            }, ct).ConfigureAwait(false);
        }
        catch (WhitewaterException ex) when (ex.Message.Contains("exist", StringComparison.OrdinalIgnoreCase))
        {
        }
        _storeEnsured = true;
    }

    private static SchemaEntry ParseEntryWire(string fallbackKey, JsonObject obj)
    {
        var key = obj["key"]?.GetValue<string>() ?? fallbackKey;
        var parts = key.Split('|', 2);
        var resource = obj["resource"]?.GetValue<string>() ?? parts[0];
        var target = ParseTarget(obj["target"]?.GetValue<string>() ?? (parts.Length > 1 ? parts[1] : "message"));
        var type = ParseType(obj["type"]?.GetValue<string>() ?? "JSON");
        var compat = ParseCompatibility(obj["compatibility"]?.GetValue<string>());
        var version = Math.Max(1, obj["version"]?.GetValue<int>() ?? 1);
        var definition = obj["definition"]?.GetValue<string>() ?? "";
        var updatedAtNs = long.TryParse(obj["updated_at_ns"]?.ToString(), NumberStyles.Integer, CultureInfo.InvariantCulture, out var ts) ? ts : 0L;
        var versions = new List<SchemaVersion>();
        if (obj["versions"] is JsonArray arr)
        {
            foreach (var item in arr)
            {
                if (item is JsonObject vo)
                {
                    var v = Math.Max(1, vo["version"]?.GetValue<int>() ?? 1);
                    var vt = ParseType(vo["type"]?.GetValue<string>() ?? TypeWire(type));
                    var vd = vo["definition"]?.GetValue<string>() ?? "";
                    var vc = long.TryParse(vo["created_at_ns"]?.ToString(), NumberStyles.Integer, CultureInfo.InvariantCulture, out var cts) ? cts : 0L;
                    versions.Add(new SchemaVersion(v, vt, vd, vc));
                }
            }
        }
        if (versions.Count == 0)
        {
            versions.Add(new SchemaVersion(version, type, definition, updatedAtNs));
        }
        var readOnly = obj["read_only"]?.GetValue<bool>() ?? false;
        var sourceKey = obj["source_key"]?.GetValue<string>();
        var sourceCluster = obj["source_cluster"]?.GetValue<string>();
        var linkedTargets = new List<string>();
        if (obj["linked_targets"] is JsonArray ltArr)
        {
            foreach (var lt in ltArr) if (lt?.GetValue<string>() is { } s) linkedTargets.Add(s);
        }
        return new SchemaEntry(ComposeRegistryKey(resource, target), resource, target, type, compat, version, definition, updatedAtNs, versions, readOnly, sourceKey, sourceCluster, linkedTargets);
    }

    private static JsonObject SerializeEntryWire(SchemaEntry entry)
    {
        var versions = new JsonArray();
        foreach (var v in entry.Versions)
        {
            versions.Add(new JsonObject
            {
                ["version"] = v.Version,
                ["type"] = TypeWire(v.Type),
                ["definition"] = v.Definition,
                ["created_at_ns"] = v.CreatedAtNs.ToString(CultureInfo.InvariantCulture),
            });
        }
        var ltArr = new JsonArray();
        if (entry.LinkedTargets != null)
        {
            foreach (var lt in entry.LinkedTargets) ltArr.Add(lt);
        }
        var node = new JsonObject
        {
            ["key"] = entry.Key,
            ["resource"] = entry.Resource,
            ["target"] = TargetWire(entry.Target),
            ["type"] = TypeWire(entry.Type),
            ["compatibility"] = CompatibilityWire(entry.Compatibility),
            ["version"] = entry.Version,
            ["definition"] = entry.Definition,
            ["updated_at_ns"] = entry.UpdatedAtNs.ToString(CultureInfo.InvariantCulture),
            ["read_only"] = entry.ReadOnly,
            ["linked_targets"] = ltArr,
            ["versions"] = versions,
        };
        if (entry.SourceKey != null) node["source_key"] = entry.SourceKey;
        if (entry.SourceCluster != null) node["source_cluster"] = entry.SourceCluster;
        return node;
    }

    private static readonly HashSet<string> ValidJsonTypes = new(StringComparer.Ordinal)
    {
        "object", "array", "string", "number", "integer", "boolean", "null",
    };

    private static IReadOnlyList<string> ValidateDefinition(SchemaType type, string definition)
    {
        if (string.IsNullOrWhiteSpace(definition))
        {
            return new[] { $"{TypeWire(type)} schema definition must not be empty" };
        }
        if (type == SchemaType.Protobuf)
        {
            var issues = new List<string>();
            if (!Regex.IsMatch(definition, @"syntax\s*=\s*['""]proto[23]['""]\s*;"))
            {
                issues.Add(@"missing syntax declaration, e.g. syntax = ""proto3"";");
            }
            if (!Regex.IsMatch(definition, @"\b(message|enum)\s+[A-Za-z_]\w*"))
            {
                issues.Add("schema defines no 'message' or 'enum'");
            }
            return issues;
        }
        try
        {
            var node = JsonNode.Parse(definition);
            if (node is not JsonObject obj)
            {
                return new[] { "Schema definition must be a JSON object" };
            }
            if (type == SchemaType.Json && obj["type"] is JsonValue tv && tv.TryGetValue<string>(out var ts) && !ValidJsonTypes.Contains(ts))
            {
                return new[] { $"Invalid JSON Schema type '{ts}'" };
            }
            return Array.Empty<string>();
        }
        catch (Exception ex)
        {
            return new[] { $"Invalid JSON in schema definition: {ex.Message}" };
        }
    }

    private static Func<byte[], IReadOnlyList<string>> CompileValidator(SchemaType type, string definition)
    {
        if (type == SchemaType.Protobuf)
        {
            var fields = new Dictionary<string, string>(StringComparer.Ordinal);
            foreach (var rawLine in definition.Split('\n'))
            {
                var m = Regex.Match(rawLine.Trim(), @"^(?:optional|required|repeated)?\s*([A-Za-z_][\w.]*)\s+([A-Za-z_]\w*)\s*=\s*\d+");
                if (m.Success)
                {
                    fields[m.Groups[2].Value] = m.Groups[1].Value;
                }
            }
            return payload =>
            {
                if (payload.Length == 0) return new[] { "Protobuf payload is empty" };
                var text = Encoding.UTF8.GetString(payload).Trim();
                if (!text.StartsWith('{')) return Array.Empty<string>();
                if (JsonNode.Parse(text) is not JsonObject obj) return new[] { "Expected JSON object" };
                var issues = new List<string>();
                foreach (var kv in obj)
                {
                    if (!fields.TryGetValue(kv.Key, out var ft))
                    {
                        issues.Add($"unknown field '{kv.Key}'");
                        continue;
                    }
                    if (kv.Value == null) continue;
                    if (ft.Contains("int") && kv.Value.GetValueKind() != JsonValueKind.Number)
                    {
                        issues.Add($"$.{kv.Key}: expected integer for {ft}");
                    }
                    else if (ft == "string" && kv.Value.GetValueKind() != JsonValueKind.String)
                    {
                        issues.Add($"$.{kv.Key}: expected string");
                    }
                }
                return issues;
            };
        }

        var schemaObj = JsonNode.Parse(definition) as JsonObject ?? new JsonObject();
        return payload =>
        {
            if (payload.Length == 0) return new[] { "Payload is empty" };
            var text = Encoding.UTF8.GetString(payload);
            JsonNode? val;
            try
            {
                val = JsonNode.Parse(text);
            }
            catch
            {
                if (schemaObj["type"]?.GetValue<string>() == "string")
                {
                    val = JsonValue.Create(text);
                }
                else
                {
                    return new[] { "Payload is not valid JSON" };
                }
            }
            var issues = new List<string>();
            ValidateJsonNode(schemaObj, val, "$", issues);
            return issues;
        };
    }

    private static void ValidateJsonNode(JsonObject schema, JsonNode? val, string path, List<string> issues)
    {
        var expectedType = schema["type"]?.GetValue<string>();
        if (expectedType != null && !MatchesJsonType(expectedType, val))
        {
            issues.Add($"{path}: expected type {expectedType}");
            return;
        }
        if (val is JsonValue jv && jv.GetValueKind() == JsonValueKind.String)
        {
            var s = jv.GetValue<string>();
            if (schema["pattern"]?.GetValue<string>() is { } pat && !Regex.IsMatch(s, pat))
            {
                issues.Add($"{path}: string does not match pattern '{pat}'");
            }
        }
        else if (val is JsonValue numVal && numVal.GetValueKind() == JsonValueKind.Number)
        {
            var n = numVal.GetValue<double>();
            if (schema["minimum"] != null && n < schema["minimum"]!.GetValue<double>())
            {
                issues.Add($"{path}: value {n} < minimum {schema["minimum"]}");
            }
        }
        else if (val is JsonObject obj)
        {
            if (schema["required"] is JsonArray reqArr)
            {
                foreach (var r in reqArr)
                {
                    var rf = r?.GetValue<string>();
                    if (rf != null && !obj.ContainsKey(rf))
                    {
                        issues.Add($"{path}: missing required field '{rf}'");
                    }
                }
            }
            if (schema["fields"] is JsonArray avroFields)
            {
                var declared = new HashSet<string>(StringComparer.Ordinal);
                foreach (var item in avroFields)
                {
                    if (item is not JsonObject fo) continue;
                    var fname = fo["name"]?.GetValue<string>();
                    if (string.IsNullOrEmpty(fname)) continue;
                    declared.Add(fname);
                    var hasDefault = fo.ContainsKey("default");
                    var allowsNull = fo["type"] is JsonArray uArr && uArr.Any(x => x?.GetValue<string>() == "null");
                    if (!obj.ContainsKey(fname))
                    {
                        if (!hasDefault && !allowsNull)
                        {
                            issues.Add($"{path}: missing required Avro field '{fname}'");
                        }
                    }
                    else if (fo["type"] is JsonValue ftv && ftv.TryGetValue<string>(out var fts))
                    {
                        if (!MatchesJsonType(fts, obj[fname]))
                        {
                            issues.Add($"{path}.{fname}: expected {fts}");
                        }
                    }
                }
                foreach (var kv in obj)
                {
                    if (!declared.Contains(kv.Key))
                    {
                        issues.Add($"{path}: undeclared Avro field '{kv.Key}'");
                    }
                }
            }
            if (schema["properties"] is JsonObject props)
            {
                foreach (var kv in props)
                {
                    if (obj.ContainsKey(kv.Key) && kv.Value is JsonObject propSchema)
                    {
                        ValidateJsonNode(propSchema, obj[kv.Key], $"{path}.{kv.Key}", issues);
                    }
                }
                if (schema["additionalProperties"] is JsonValue ap && ap.GetValueKind() == JsonValueKind.False)
                {
                    foreach (var kv in obj)
                    {
                        if (!props.ContainsKey(kv.Key))
                        {
                            issues.Add($"{path}: unexpected additional property '{kv.Key}'");
                        }
                    }
                }
            }
        }
    }

    private static bool MatchesJsonType(string expected, JsonNode? val) => expected switch
    {
        "object" or "record" => val is JsonObject,
        "array" => val is JsonArray,
        "string" => val?.GetValueKind() == JsonValueKind.String,
        "integer" or "int" or "long" => val?.GetValueKind() == JsonValueKind.Number && long.TryParse(val.ToJsonString(), out _),
        "number" or "float" or "double" => val?.GetValueKind() == JsonValueKind.Number,
        "boolean" => val?.GetValueKind() is JsonValueKind.True or JsonValueKind.False,
        "null" => val == null,
        _ => true,
    };

    private static SchemaCompatibilityResult EvaluateCompatibility(
        SchemaType candidateType,
        string candidateDef,
        IReadOnlyList<SchemaVersion> targetVersions,
        SchemaCompatibility mode)
    {
        var defErrs = ValidateDefinition(candidateType, candidateDef);
        if (defErrs.Count > 0) return new SchemaCompatibilityResult(false, defErrs);
        if (mode == SchemaCompatibility.None || targetVersions.Count == 0)
        {
            return new SchemaCompatibilityResult(true, Array.Empty<string>());
        }
        var isTransitive = mode is SchemaCompatibility.BackwardTransitive or SchemaCompatibility.ForwardTransitive or SchemaCompatibility.FullTransitive;
        var checksBack = mode is SchemaCompatibility.Backward or SchemaCompatibility.BackwardTransitive or SchemaCompatibility.Full or SchemaCompatibility.FullTransitive;
        var checksFwd = mode is SchemaCompatibility.Forward or SchemaCompatibility.ForwardTransitive or SchemaCompatibility.Full or SchemaCompatibility.FullTransitive;
        var toCheck = isTransitive ? targetVersions : new[] { targetVersions[^1] };
        var issues = new List<string>();
        foreach (var prev in toCheck)
        {
            if (prev.Type != candidateType)
            {
                issues.Add($"schema type changed from {prev.Type} to {candidateType}");
                continue;
            }
            if (checksBack)
            {
                foreach (var m in CheckBackwardPair(candidateType, candidateDef, prev.Definition))
                {
                    issues.Add($"BACKWARD vs v{prev.Version}: {m}");
                }
            }
            if (checksFwd)
            {
                foreach (var m in CheckBackwardPair(candidateType, prev.Definition, candidateDef))
                {
                    issues.Add($"FORWARD vs v{prev.Version}: {m}");
                }
            }
        }
        return new SchemaCompatibilityResult(issues.Count == 0, issues);
    }

    private static IReadOnlyList<string> CheckBackwardPair(SchemaType type, string readerDef, string writerDef)
    {
        var issues = new List<string>();
        if (type == SchemaType.Protobuf)
        {
            static Dictionary<int, string> ParseProtoNums(string src)
            {
                var d = new Dictionary<int, string>();
                foreach (var l in src.Split('\n'))
                {
                    var m = Regex.Match(l.Trim(), @"^(?:optional|required|repeated)?\s*([A-Za-z_][\w.]*)\s+([A-Za-z_]\w*)\s*=\s*(\d+)");
                    if (m.Success) d[int.Parse(m.Groups[3].Value, CultureInfo.InvariantCulture)] = m.Groups[1].Value;
                }
                return d;
            }
            var r = ParseProtoNums(readerDef);
            var w = ParseProtoNums(writerDef);
            foreach (var kv in r)
            {
                if (w.TryGetValue(kv.Key, out var wt) && wt != kv.Value)
                {
                    issues.Add($"field #{kv.Key} changed type from '{wt}' to '{kv.Value}'");
                }
            }
            return issues;
        }
        var ro = JsonNode.Parse(readerDef) as JsonObject;
        var wo = JsonNode.Parse(writerDef) as JsonObject;
        if (type == SchemaType.Avro && ro?["fields"] is JsonArray rFields)
        {
            var wMap = new Dictionary<string, JsonObject>(StringComparer.Ordinal);
            if (wo?["fields"] is JsonArray wFields)
            {
                foreach (var wf in wFields)
                {
                    if (wf is JsonObject wfo && wfo["name"]?.GetValue<string>() is { } wn)
                    {
                        wMap[wn] = wfo;
                    }
                }
            }
            foreach (var rf in rFields)
            {
                if (rf is not JsonObject rfo || rfo["name"]?.GetValue<string>() is not { } rn) continue;
                if (!wMap.TryGetValue(rn, out var wfo))
                {
                    var allowsNull = rfo["type"] is JsonArray uArr && uArr.Any(x => x?.GetValue<string>() == "null");
                    if (!rfo.ContainsKey("default") && !allowsNull)
                    {
                        issues.Add($"reader adds field '{rn}' without default");
                    }
                }
                else if (rfo["type"]?.ToJsonString() != wfo["type"]?.ToJsonString())
                {
                    issues.Add($"field '{rn}' changed type");
                }
            }
            return issues;
        }
        if (ro?["required"] is JsonArray rReq)
        {
            var wSet = new HashSet<string>(StringComparer.Ordinal);
            if (wo?["required"] is JsonArray wReq)
            {
                foreach (var x in wReq) if (x != null) wSet.Add(x.GetValue<string>());
            }
            foreach (var x in rReq)
            {
                var f = x?.GetValue<string>();
                if (f != null && !wSet.Contains(f))
                {
                    issues.Add($"reader requires new field '{f}' without default");
                }
            }
        }
        return issues;
    }
}
