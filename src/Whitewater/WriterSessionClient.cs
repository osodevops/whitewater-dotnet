using System.Buffers.Binary;
using System.Numerics;
using System.Text.Json.Nodes;
using Whitewater.Internal;

namespace Whitewater;

/// <summary>One named-Writer session: idempotent appends fenced by epoch.</summary>
public sealed class WriterSessionClient
{
    internal sealed record RouteEntry(byte[]? EndExclusive, Uri? OwnerUri);

    private static readonly uint[] Blake3Iv =
    [
        0x6A09E667u, 0xBB67AE85u, 0x3C6EF372u, 0xA54FF53Au,
        0x510E527Fu, 0x9B05688Cu, 0x1F83D9ABu, 0x5BE0CD19u
    ];
    private static readonly byte[][] Blake3Sched =
    [
        [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15],
        [2, 6, 3, 10, 7, 0, 4, 13, 1, 11, 12, 5, 9, 14, 15, 8],
        [3, 4, 10, 12, 13, 2, 7, 14, 6, 5, 9, 0, 11, 15, 8, 1],
        [10, 7, 12, 9, 14, 3, 13, 15, 4, 0, 11, 2, 5, 8, 1, 6],
        [12, 13, 9, 11, 15, 10, 14, 8, 7, 2, 5, 3, 0, 1, 6, 4],
        [9, 14, 11, 5, 8, 12, 15, 1, 13, 3, 0, 10, 2, 6, 4, 7],
        [11, 15, 5, 0, 1, 9, 8, 6, 14, 10, 2, 12, 3, 4, 7, 13]
    ];

    private readonly Transport _transport;
    private readonly string _writer;
    private readonly long _sessionEpoch;
    private readonly bool _compression;
    private readonly bool _binaryAppends;
    private volatile IReadOnlyList<RouteEntry> _routes = Array.Empty<RouteEntry>();
    private long _routeEpoch;

    internal WriterSessionClient(
        Transport transport, string writer, long sessionEpoch, bool compression = false, bool binaryAppends = true)
    {
        _transport = transport;
        _writer = writer;
        _sessionEpoch = sessionEpoch;
        _compression = compression;
        _binaryAppends = binaryAppends;
    }

    /// <summary>The session's fencing epoch.</summary>
    public long SessionEpoch => _sessionEpoch;

    /// <summary>Cached Feed route-version token.</summary>
    public long RouteEpoch => Interlocked.Read(ref _routeEpoch);

    internal Task ValidateWriteAsync(byte[]? key, byte[] payload, CancellationToken ct = default)
    {
        var feed = _transport.SchemaRegistry.FeedForWriter(_writer);
        return feed == null
            ? Task.CompletedTask
            : _transport.SchemaRegistry.ValidateResourceWriteAsync(feed, key, payload, ct);
    }

    public WriterSessionClient UseCompression(bool enabled = true) =>
        new(_transport, _writer, _sessionEpoch, enabled, _binaryAppends);

    public WriterSessionClient UseBinary(bool enabled = true) =>
        new(_transport, _writer, _sessionEpoch, _compression, enabled);

    public WriterSessionClient UseJson(bool enabled = true) =>
        UseBinary(!enabled);

    /// <summary>Idempotent single append; the same requestId dedups on the server.</summary>
    public async Task<AppendResult> AppendAsync(
        byte[]? key,
        byte[] payload,
        Guid? requestId = null,
        long? eventTimeNs = null,
        IReadOnlyDictionary<string, byte[]>? metadata = null,
        CancellationToken ct = default)
    {
        if (_transport.SchemaRegistry.FeedForWriter(_writer) is { } feed)
        {
            await _transport.SchemaRegistry.ValidateResourceWriteAsync(feed, key, payload, ct).ConfigureAwait(false);
        }
        var body = Wire.AppendRequest(
            requestId ?? Guid.NewGuid(),
            _writer,
            _sessionEpoch,
            key,
            payload,
            eventTimeNs,
            metadata ?? new Dictionary<string, byte[]>());
        if (_compression) body["use_compression"] = true;
        return Wire.AppendResultOf(await _transport
            .PostAsync("/v1/writers/append", body, ct)
            .ConfigureAwait(false));
    }

    /// <summary>Refresh the cached Active Range route table from POST /v1/writers/routes.</summary>
    public async Task<long> RefreshRoutesAsync(CancellationToken ct = default)
    {
        var response = await _transport
            .PostAsync("/v1/writers/routes", new JsonObject { ["writer"] = _writer }, ct)
            .ConfigureAwait(false);
        await ApplyRouteNodeAsync(response, ct).ConfigureAwait(false);
        return RouteEpoch;
    }

    internal async Task ApplyRouteNodeAsync(JsonNode? node, CancellationToken ct)
    {
        if (node is null) return;
        var epoch = node["route_epoch"]?.GetValue<long>() ?? 0;
        var arr = (node["range_routes"] ?? node["routes"]) as JsonArray;
        if (arr is null || arr.Count == 0) return;
        var list = new List<RouteEntry>(arr.Count);
        foreach (var item in arr)
        {
            if (item is null) continue;
            byte[]? endBytes = null;
            var endHex = item["end_exclusive"]?.GetValue<string>();
            if (!string.IsNullOrEmpty(endHex) && endHex.Length == 32)
            {
                endBytes = Convert.FromHexString(endHex);
            }
            var owner = item["owner"]?.GetValue<string>() ?? "";
            // An owner no configured endpoint reports stays null: the batch
            // goes to any Node, which forwards. Names are never guessed.
            var ownerUri = await _transport.EndpointForNodeAsync(owner, ct).ConfigureAwait(false);
            list.Add(new RouteEntry(endBytes, ownerUri));
        }
        Interlocked.Exchange(ref _routeEpoch, epoch);
        _routes = list;
    }

    private static void B3G(Span<uint> v, int a, int b, int c, int d, uint mx, uint my)
    {
        v[a] = v[a] + v[b] + mx;
        v[d] = BitOperations.RotateRight(v[d] ^ v[a], 16);
        v[c] = v[c] + v[d];
        v[b] = BitOperations.RotateRight(v[b] ^ v[c], 12);
        v[a] = v[a] + v[b] + my;
        v[d] = BitOperations.RotateRight(v[d] ^ v[a], 8);
        v[c] = v[c] + v[d];
        v[b] = BitOperations.RotateRight(v[b] ^ v[c], 7);
    }

    private static byte[] KeyToken(ReadOnlySpan<byte> key)
    {
        int len = Math.Min(key.Length, 64);
        Span<uint> m = stackalloc uint[16];
        for (int i = 0; i < len; i++)
            m[i >> 2] |= (uint)key[i] << ((i & 3) << 3);
        Span<uint> v = stackalloc uint[16]
        {
            Blake3Iv[0], Blake3Iv[1], Blake3Iv[2], Blake3Iv[3],
            Blake3Iv[4], Blake3Iv[5], Blake3Iv[6], Blake3Iv[7],
            Blake3Iv[0], Blake3Iv[1], Blake3Iv[2], Blake3Iv[3],
            0u, 0u, (uint)len, 11u
        };
        for (int r = 0; r < 7; r++)
        {
            var s = Blake3Sched[r];
            B3G(v, 0, 4, 8, 12, m[s[0]], m[s[1]]);
            B3G(v, 1, 5, 9, 13, m[s[2]], m[s[3]]);
            B3G(v, 2, 6, 10, 14, m[s[4]], m[s[5]]);
            B3G(v, 3, 7, 11, 15, m[s[6]], m[s[7]]);
            B3G(v, 0, 5, 10, 15, m[s[8]], m[s[9]]);
            B3G(v, 1, 6, 11, 12, m[s[10]], m[s[11]]);
            B3G(v, 2, 7, 8, 13, m[s[12]], m[s[13]]);
            B3G(v, 3, 4, 9, 14, m[s[14]], m[s[15]]);
        }
        var outBytes = new byte[16];
        for (int i = 0; i < 4; i++)
            BinaryPrimitives.WriteUInt32LittleEndian(outBytes.AsSpan(i * 4, 4), v[i] ^ v[i + 8]);
        return outBytes;
    }

    private static int SelectRouteIndex(IReadOnlyList<RouteEntry> routes, byte[]? key)
    {
        if (routes.Count <= 1 || key is null || key.Length == 0) return 0;
        var token = KeyToken(key);
        for (int i = 0; i < routes.Count; i++)
        {
            var end = routes[i].EndExclusive;
            if (end is null || token.AsSpan().SequenceCompareTo(end) < 0)
            {
                return i;
            }
        }
        return routes.Count - 1;
    }

    /// <summary>One epoch-fenced batch; each record carries its own requestId.</summary>
    public async Task<AppendBatchResult> AppendBatchAsync(
        IReadOnlyList<AppendInput> records, CancellationToken ct = default)
    {
        var routes = _routes;
        var cachedEpoch = RouteEpoch;
        if (routes.Count > 1 && records.Count > 1)
        {
            var idxBuckets = new List<int>[routes.Count];
            var recBuckets = new List<AppendInput>[routes.Count];
            for (int i = 0; i < routes.Count; i++)
            {
                idxBuckets[i] = new List<int>();
                recBuckets[i] = new List<AppendInput>();
            }
            for (int i = 0; i < records.Count; i++)
            {
                var rIdx = SelectRouteIndex(routes, records[i].Key);
                idxBuckets[rIdx].Add(i);
                recBuckets[rIdx].Add(records[i]);
            }
            int nonEmpty = 0;
            foreach (var b in recBuckets)
            {
                if (b.Count > 0) nonEmpty++;
            }
            if (nonEmpty > 1)
            {
                var ordered = new AppendResult[records.Count];
                ServerFeedback? lastFeedback = null;
                for (int rIdx = 0; rIdx < routes.Count; rIdx++)
                {
                    var subRecords = recBuckets[rIdx];
                    if (subRecords.Count == 0) continue;
                    var sub = await SendSubBatchAsync(routes[rIdx].OwnerUri, subRecords, cachedEpoch, ct).ConfigureAwait(false);
                    lastFeedback = sub.Feedback;
                    var indices = idxBuckets[rIdx];
                    for (int j = 0; j < indices.Count; j++)
                    {
                        ordered[indices[j]] = sub.Results[j];
                    }
                }
                return new AppendBatchResult(ordered, lastFeedback ?? Wire.Feedback(null));
            }
        }
        Uri? target = null;
        if (routes.Count > 0 && records.Count > 0)
        {
            target = routes[SelectRouteIndex(routes, records[0].Key)].OwnerUri;
        }
        return await SendSubBatchAsync(target, records, cachedEpoch, ct).ConfigureAwait(false);
    }

    private async Task<AppendBatchResult> SendSubBatchAsync(
        Uri? ownerTarget, IReadOnlyList<AppendInput> records, long cachedEpoch, CancellationToken ct)
    {
        var feed = _transport.SchemaRegistry.FeedForWriter(_writer);
        var prepared = new List<AppendInput>(records.Count);
        foreach (var record in records)
        {
            if (feed != null)
                await _transport.SchemaRegistry.ValidateResourceWriteAsync(feed, record.Key, record.Payload, ct).ConfigureAwait(false);
            prepared.Add(record.RequestId.HasValue ? record : record with { RequestId = Guid.NewGuid() });
        }
        if (_binaryAppends)
        {
            var page = Wire.EncodeAppendFramePage(_writer, _sessionEpoch, _compression, prepared);
            (byte[] Body, string ContentType, long RouteEpoch) reply;
            if (ownerTarget is not null)
            {
                try { reply = await _transport.PostFramesOnAsync(ownerTarget, "/v1/writers/append-batch", page, ct).ConfigureAwait(false); }
                catch (WhitewaterException.Unavailable) { reply = await _transport.PostFramesOnAsync(null, "/v1/writers/append-batch", page, ct).ConfigureAwait(false); }
            }
            else reply = await _transport.PostFramesOnAsync(null, "/v1/writers/append-batch", page, ct).ConfigureAwait(false);
            var batchResult = reply.Body.Length >= 4 && reply.Body[0] == (byte)'F' && reply.Body[1] == (byte)'S' && reply.Body[2] == (byte)'B' && reply.Body[3] == (byte)'1'
                ? Wire.DecodeBatchResponseFrames(reply.Body, reply.RouteEpoch)
                : DecodeBatchJson(reply.Body.Length > 0 ? JsonNode.Parse(reply.Body) : null, reply.RouteEpoch);
            if (batchResult.Feedback.RouteEpoch > 0 && cachedEpoch > 0 && batchResult.Feedback.RouteEpoch != cachedEpoch)
                try { await RefreshRoutesAsync(ct).ConfigureAwait(false); } catch { }
            return batchResult;
        }
        var array = new JsonArray();
        foreach (var record in prepared)
        {
            var body = Wire.AppendRequest(record.RequestId!.Value, _writer, _sessionEpoch, record.Key, record.Payload, record.EventTimeNs, record.Metadata ?? new Dictionary<string, byte[]>());
            if (_compression) body["use_compression"] = true;
            array.Add(body);
        }
        var payload = new JsonObject { ["records"] = array };
        JsonNode? response;
        if (ownerTarget is not null)
        {
            try { response = await _transport.PostOnAsync(ownerTarget, "/v1/writers/append-batch", payload, ct).ConfigureAwait(false); }
            catch (WhitewaterException.Unavailable) { response = await _transport.PostAsync("/v1/writers/append-batch", payload, ct).ConfigureAwait(false); }
        }
        else response = await _transport.PostAsync("/v1/writers/append-batch", payload, ct).ConfigureAwait(false);
        var decoded = DecodeBatchJson(response, 0);
        if (decoded.Feedback.RouteEpoch > 0 && cachedEpoch > 0 && decoded.Feedback.RouteEpoch != cachedEpoch)
            try { await RefreshRoutesAsync(ct).ConfigureAwait(false); } catch { }
        return decoded;
    }

    private static AppendBatchResult DecodeBatchJson(JsonNode? response, long headerRouteEpoch)
    {
        var results = new List<AppendResult>();
        if (response?["results"] is JsonArray resultsNode)
            foreach (var item in resultsNode) results.Add(Wire.AppendResultOf(item));
        var fb = Wire.Feedback(response?["feedback"]);
        if (fb.RouteEpoch == 0 && headerRouteEpoch > 0) fb = fb with { RouteEpoch = headerRouteEpoch };
        return new AppendBatchResult(results, fb);
    }

    /// <summary>One record in a batch append.</summary>
    public sealed record AppendInput(
        byte[]? Key,
        byte[] Payload,
        Guid? RequestId = null,
        long? EventTimeNs = null,
        IReadOnlyDictionary<string, byte[]>? Metadata = null);
}
