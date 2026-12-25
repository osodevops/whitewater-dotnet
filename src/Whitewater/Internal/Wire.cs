using System.Text.Json.Nodes;

namespace Whitewater.Internal;

/// <summary>
/// Wire codec: the only place request/response shapes are interpreted.
/// Binary fields are base64; signed 64-bit nanoseconds are decimal
/// strings; UUIDs serialize as lowercase hyphenated strings; metadata
/// maps to <c>metadata_base64</c> entries.
/// </summary>
internal static class Wire
{
    public static JsonObject AppendRequest(
        Guid requestId,
        string writer,
        long sessionEpoch,
        byte[]? key,
        byte[] payload,
        long? eventTimeNs,
        IReadOnlyDictionary<string, byte[]> metadata)
    {
        var metadataNode = new JsonObject();
        foreach (var (name, value) in metadata)
        {
            metadataNode[name] = Convert.ToBase64String(value);
        }
        var body = new JsonObject
        {
            ["request_id"] = requestId.ToString(),
            ["writer"] = writer,
            ["session_epoch"] = sessionEpoch,
            ["payload_base64"] = Convert.ToBase64String(payload),
            ["metadata_base64"] = metadataNode,
        };
        if (key != null)
        {
            body["key_base64"] = Convert.ToBase64String(key);
        }
        if (eventTimeNs.HasValue)
        {
            body["event_time_ns"] = eventTimeNs.Value.ToString(System.Globalization.CultureInfo.InvariantCulture);
        }
        return body;
    }

    public static JsonObject FeedAppendRequest(string feed, FeedAppend record)
    {
        var metadata = new JsonObject();
        if (record.Metadata != null)
        {
            foreach (var (name, value) in record.Metadata)
            {
                metadata[name] = Convert.ToBase64String(value);
            }
        }
        var body = new JsonObject
        {
            ["request_id"] = record.RequestId.ToString(),
            ["feed"] = feed,
            ["writer_session_id"] = record.WriterSessionId.ToString(),
            ["writer_epoch"] = record.WriterEpoch,
            ["sequence"] = record.Sequence,
            ["key_base64"] = Convert.ToBase64String(record.Key ?? Array.Empty<byte>()),
            ["payload_base64"] = Convert.ToBase64String(record.Payload),
            ["metadata_base64"] = metadata,
        };
        if (record.EventTimeNs.HasValue)
        {
            body["event_time_ns"] = record.EventTimeNs.Value
                .ToString(System.Globalization.CultureInfo.InvariantCulture);
        }
        return body;
    }

    public static TemporaryFetchPage TemporaryFetchPage(JsonNode? node)
    {
        return new TemporaryFetchPage(
            Records(node?["records"]),
            Cursor.Of(node?["next_cursor"]?.GetValue<string>()));
    }

    public static ServerFeedback Feedback(JsonNode? node)
    {
        return new ServerFeedback(
            node?["recommended_batch_count"]?.GetValue<int>() ?? 0,
            node?["recommended_batch_bytes"]?.GetValue<int>() ?? 0,
            node?["pressure"]?.GetValue<double>() ?? 0.0,
            node?["retry_after_ms"]?.GetValue<int>() ?? 0,
            node?["max_frame_bytes"]?.GetValue<long>() ?? 0,
            node?["hot_key"]?.GetValue<bool>() ?? false,
            node?["route_epoch"]?.GetValue<long>() ?? 0,
            node?["queue_depth"]?.GetValue<long>() ?? 0,
            node?["commit_latency_us"]?.GetValue<long>() ?? 0);
    }

    public static AppendResult AppendResultOf(JsonNode? node)
    {
        return new AppendResult(
            Guid.Parse(node?["message_id"]?.GetValue<string>() ?? throw Corrupt("message_id")),
            new Cursor(node["cursor"]!.GetValue<string>()),
            node["deduplicated"]?.GetValue<bool>() ?? false,
            Feedback(node["feedback"]));
    }

    public static FeedRecord Record(JsonNode? node)
    {
        if (node == null)
        {
            throw Corrupt("record");
        }
        var metadata = new Dictionary<string, byte[]>();
        if (node["metadata_base64"] is JsonObject metadataNode)
        {
            foreach (var entry in metadataNode)
            {
                metadata[entry.Key] = Convert.FromBase64String(entry.Value!.GetValue<string>());
            }
        }
        var keyNode = node["key_base64"];
        return new FeedRecord(
            new Cursor(node["cursor"]!.GetValue<string>()),
            Guid.Parse(node["message_id"]!.GetValue<string>()),
            Guid.Parse(node["producer_id"]!.GetValue<string>()),
            node["sequence"]!.GetValue<long>(),
            long.Parse(node["event_time_ns"]!.GetValue<string>(),
                System.Globalization.CultureInfo.InvariantCulture),
            long.Parse(node["ingest_time_ns"]!.GetValue<string>(),
                System.Globalization.CultureInfo.InvariantCulture),
            keyNode == null ? null : Convert.FromBase64String(keyNode.GetValue<string>()),
            Convert.FromBase64String(node["payload_base64"]!.GetValue<string>()),
            metadata);
    }

    public static List<FeedRecord> Records(JsonNode? node)
    {
        if (node is not JsonArray array)
        {
            return new List<FeedRecord>();
        }
        var records = new List<FeedRecord>(array.Count);
        foreach (var item in array)
        {
            records.Add(Record(item));
        }
        return records;
    }

    public static ReaderSession ReaderSession(JsonNode? node)
    {
        return new ReaderSession(
            Guid.Parse(node?["reader_id"]?.GetValue<string>() ?? throw Corrupt("reader_id")),
            Guid.Parse(node["feed_id"]!.GetValue<string>()),
            node["session_epoch"]!.GetValue<long>(),
            node["capacity"]?.GetValue<int>() ?? 0,
            Cursor.Of(node["delivered_cursor"]?.GetValue<string>()),
            Cursor.Of(node["acknowledged_cursor"]?.GetValue<string>()));
    }

    public static ReaderPage ReaderPage(JsonNode? node)
    {
        return new ReaderPage(
            Records(node?["records"]),
            Cursor.Of(node?["delivered_cursor"]?.GetValue<string>()),
            Cursor.Of(node?["acknowledged_cursor"]?.GetValue<string>()),
            node?["recommended_capacity"]?.GetValue<int>() ?? 0,
            node?["retry_after_ms"]?.GetValue<int>() ?? 0);
    }

    public static ControlExecution ControlExecution(JsonNode? node)
    {
        var results = new List<StatementResult>();
        if (node?["results"] is JsonArray array)
        {
            foreach (var item in array)
            {
                results.Add(new StatementResult(
                    item?["statement"]?.GetValue<string>() ?? "",
                    item?["message"]?.GetValue<string>() ?? "",
                    item?["data"]?.DeepClone() ?? new JsonObject()));
            }
        }
        return new ControlExecution(
            Guid.Parse(node?["request_id"]?.GetValue<string>() ?? throw Corrupt("request_id")),
            node?["revision"]?.GetValue<long>() ?? 0,
            node?["authority"]?.GetValue<string>() ?? "",
            node?["warning"]?.GetValue<string>() ?? "",
            results);
    }

    public static MemberPage MemberPage(JsonNode? node)
    {
        var positions = new Dictionary<string, string>();
        if (node?["positions"] is JsonObject positionsNode)
        {
            foreach (var entry in positionsNode)
            {
                positions[entry.Key] = entry.Value!.GetValue<string>();
            }
        }
        return new MemberPage(
            Records(node?["records"]),
            Cursor.Of(node?["cursor"]?.GetValue<string>()),
            positions,
            node?["ownership_epoch"]?.GetValue<long>() ?? 0);
    }

    /// <summary>
    /// One typed StateStore/Index value for the wire: null -> null,
    /// bool -> bool, integral types -> i64, string -> text, byte[] ->
    /// bytes. Floating-point and decimal values are refused — the wire
    /// carries exact i64/text/bytes.
    /// </summary>
    public static JsonObject IndexValue(object? value)
    {
        var node = new JsonObject();
        switch (value)
        {
            case null:
                node["kind"] = "null";
                break;
            case bool flag:
                node["kind"] = "bool";
                node["value"] = flag;
                break;
            case byte or sbyte or short or ushort or int or uint or long:
                node["kind"] = "i64";
                node["value"] = Convert.ToInt64(value, System.Globalization.CultureInfo.InvariantCulture);
                break;
            case ulong unsigned:
                if (unsigned > long.MaxValue)
                {
                    throw new ArgumentException("StateStore i64 value overflows", nameof(value));
                }
                node["kind"] = "i64";
                node["value"] = (long)unsigned;
                break;
            case System.Numerics.BigInteger big:
                if (big > long.MaxValue || big < long.MinValue)
                {
                    throw new ArgumentException("StateStore i64 value overflows", nameof(value));
                }
                node["kind"] = "i64";
                node["value"] = (long)big;
                break;
            case string text:
                node["kind"] = "text";
                node["value"] = text;
                break;
            case byte[] bytes:
                node["kind"] = "bytes";
                node["value_base64"] = Convert.ToBase64String(bytes);
                break;
            default:
                throw new ArgumentException(
                    $"unsupported StateStore value type: {value.GetType().Name}", nameof(value));
        }
        return node;
    }

    /// <summary>{@code { department: "eng", composite: new object[]{ v1, v2 } }}
    /// -> the mutation's named entries.</summary>
    public static JsonArray NamedValues(IReadOnlyDictionary<string, object?> named)
    {
        var array = new JsonArray();
        foreach (var (name, value) in named)
        {
            var values = new JsonArray();
            if (value is System.Collections.IEnumerable list and not string and not byte[])
            {
                foreach (var component in list)
                {
                    values.Add(IndexValue(component));
                }
            }
            else
            {
                values.Add(IndexValue(value));
            }
            array.Add(new JsonObject { ["name"] = name, ["values"] = values });
        }
        return array;
    }

    public static MutationResult MutationResultOf(JsonNode? node)
    {
        return new MutationResult(
            Guid.Parse(node?["store_id"]?.GetValue<string>() ?? throw Corrupt("store_id")),
            Guid.Parse(node["mutation_id"]!.GetValue<string>()),
            node["sequence"]?.GetValue<long>() ?? 0,
            node["deduplicated"]?.GetValue<bool>() ?? false);
    }

    public static StoreFreshness StoreFreshnessOf(JsonNode? node)
    {
        return new StoreFreshness(
            node?["applied_seq"]?.GetValue<long>() ?? 0,
            node?["committed_seq"]?.GetValue<long>() ?? 0,
            node?["behind"]?.GetValue<bool>() ?? false,
            node?["served_by"]?.GetValue<string>() ?? "");
    }

    public static StoreRow StoreRowOf(JsonNode? node, StoreFreshness? freshness)
    {
        var cursor = node?["applied_cursor"]?.GetValue<string>();
        return new StoreRow(
            Convert.FromBase64String(node?["key_base64"]?.GetValue<string>() ?? ""),
            Convert.FromBase64String(node?["payload_base64"]?.GetValue<string>() ?? ""),
            string.IsNullOrEmpty(cursor) ? null : cursor,
            freshness,
            RowMetadataOf(node),
            RowLongOf(node, "created_at_ns"),
            RowLongOf(node, "updated_at_ns"),
            RowLongOf(node, "update_count"));
    }

    /// <summary>Parses a row's optional metadata_base64 object, tolerating
    /// servers that predate the field; null when absent.</summary>
    public static IReadOnlyDictionary<string, byte[]>? RowMetadataOf(JsonNode? node)
    {
        if (node?["metadata_base64"] is not JsonObject metadata)
        {
            return null;
        }
        var result = new Dictionary<string, byte[]>();
        foreach (var pair in metadata)
        {
            if (pair.Value is JsonValue value && value.TryGetValue<string>(out var text))
            {
                result[pair.Key] = Convert.FromBase64String(text);
            }
        }
        return result.Count > 0 ? result : null;
    }

    /// <summary>Parses the row write time from its decimal-string (or numeric)
    /// JSON form, tolerating servers that predate the field; zero when absent.</summary>
    public static long RowLongOf(JsonNode? node, string field)
    {
        var value = node?[field];
        if (value is null)
        {
            return 0;
        }
        if (value is JsonValue scalar)
        {
            if (scalar.TryGetValue<long>(out var number))
            {
                return number;
            }
            if (scalar.TryGetValue<string>(out var text) && long.TryParse(text, out var parsed))
            {
                return parsed;
            }
        }
        return 0;
    }

    public static StoreRows StoreRowsOf(JsonNode? node)
    {
        var freshness = StoreFreshnessOf(node);
        var rows = new List<StoreRow>();
        if (node?["rows"] is JsonArray array)
        {
            foreach (var item in array)
            {
                rows.Add(StoreRowOf(item, freshness));
            }
        }
        return new StoreRows(rows, freshness);
    }

    public static StorePage StorePageOf(JsonNode? node)
    {
        var rows = new List<StoreRow>();
        if (node?["rows"] is JsonArray array)
        {
            foreach (var item in array)
            {
                rows.Add(StoreRowOf(item, null));
            }
        }
        var next = node?["next_key_base64"]?.GetValue<string>();
        return new StorePage(
            rows,
            string.IsNullOrEmpty(next) ? null : Convert.FromBase64String(next),
            node?["pinned_seq"]?.GetValue<long>() ?? 0,
            node?["served_by"]?.GetValue<string>() ?? "");
    }

    private static InvalidOperationException Corrupt(string field)
    {
        return new InvalidOperationException($"Riverbed response missing {field}");
    }

    internal const string FramesMediaType = "application/vnd.whitewater.frames";
    private static readonly uint[] Crc32Table = BuildCrc32Table();
    private static uint[] BuildCrc32Table()
    {
        var table = new uint[256];
        for (uint i = 0; i < 256; i++)
        {
            uint c = i;
            for (int k = 0; k < 8; k++) c = (c & 1) != 0 ? 0xEDB88320u ^ (c >> 1) : c >> 1;
            table[i] = c;
        }
        return table;
    }
    internal static uint Crc32(ReadOnlySpan<byte> data)
    {
        uint crc = 0xFFFFFFFFu;
        foreach (byte b in data) crc = Crc32Table[(crc ^ b) & 0xFF] ^ (crc >> 8);
        return crc ^ 0xFFFFFFFFu;
    }
    private static void WriteU16Be(MemoryStream s, ushort v) { Span<byte> b = stackalloc byte[2]; System.Buffers.Binary.BinaryPrimitives.WriteUInt16BigEndian(b, v); s.Write(b); }
    private static void WriteU32Be(MemoryStream s, uint v) { Span<byte> b = stackalloc byte[4]; System.Buffers.Binary.BinaryPrimitives.WriteUInt32BigEndian(b, v); s.Write(b); }
    private static void WriteU64Be(MemoryStream s, ulong v) { Span<byte> b = stackalloc byte[8]; System.Buffers.Binary.BinaryPrimitives.WriteUInt64BigEndian(b, v); s.Write(b); }
    private static void WriteI64Be(MemoryStream s, long v) { Span<byte> b = stackalloc byte[8]; System.Buffers.Binary.BinaryPrimitives.WriteInt64BigEndian(b, v); s.Write(b); }

    internal static byte[] EncodeAppendFramePage(
        string writer, long sessionEpoch, bool compression, IReadOnlyList<WriterSessionClient.AppendInput> records)
    {
        var wb = System.Text.Encoding.UTF8.GetBytes(writer);
        if (wb.Length > ushort.MaxValue) throw new ArgumentException($"writer name too long: {wb.Length}");
        using var page = new MemoryStream(4 + records.Count * 128);
        WriteU32Be(page, (uint)records.Count);
        foreach (var r in records)
        {
            using var body = new MemoryStream(128);
            body.Write("FSA1"u8);
            WriteU16Be(body, (ushort)wb.Length);
            body.Write(wb);
            body.Write((r.RequestId ?? Guid.NewGuid()).ToByteArray(bigEndian: true));
            WriteU64Be(body, (ulong)sessionEpoch);
            byte flags = (byte)((r.EventTimeNs.HasValue ? 1 : 0) | (compression ? 2 : 0));
            body.WriteByte(flags);
            if (r.EventTimeNs.HasValue) WriteI64Be(body, r.EventTimeNs.Value);
            var key = r.Key ?? Array.Empty<byte>();
            WriteU32Be(body, (uint)key.Length);
            body.Write(key);
            WriteU32Be(body, (uint)r.Payload.Length);
            body.Write(r.Payload);
            if (r.Metadata is { Count: > 0 } meta)
            {
                var keys = meta.Keys.OrderBy(k => k, StringComparer.Ordinal).ToList();
                WriteU16Be(body, (ushort)keys.Count);
                foreach (var k in keys)
                {
                    var kb = System.Text.Encoding.UTF8.GetBytes(k);
                    var vb = meta[k];
                    WriteU16Be(body, (ushort)kb.Length);
                    WriteU32Be(body, (uint)vb.Length);
                    body.Write(kb);
                    body.Write(vb);
                }
            }
            else WriteU16Be(body, 0);
            var raw = body.ToArray();
            WriteU32Be(page, (uint)raw.Length);
            page.Write(raw);
            WriteU32Be(page, Crc32(raw));
        }
        return page.ToArray();
    }

    internal static AppendBatchResult DecodeBatchResponseFrames(byte[] body, long routeEpoch)
    {
        if (body.Length < 41 || body[0] != (byte)'F' || body[1] != (byte)'S' || body[2] != (byte)'B' || body[3] != (byte)'1')
            throw new InvalidOperationException("invalid FSB1 batch response");
        var span = body.AsSpan();
        int count = (int)System.Buffers.Binary.BinaryPrimitives.ReadUInt32BigEndian(span.Slice(4, 4));
        var fb = new ServerFeedback(
            (int)System.Buffers.Binary.BinaryPrimitives.ReadUInt32BigEndian(span.Slice(8, 4)),
            (int)System.Buffers.Binary.BinaryPrimitives.ReadUInt32BigEndian(span.Slice(12, 4)),
            System.Buffers.Binary.BinaryPrimitives.ReadDoubleBigEndian(span.Slice(16, 8)),
            (int)System.Buffers.Binary.BinaryPrimitives.ReadUInt64BigEndian(span.Slice(24, 8)),
            (long)System.Buffers.Binary.BinaryPrimitives.ReadUInt64BigEndian(span.Slice(32, 8)),
            span[40] != 0, routeEpoch, 0, 0);
        int pos = 41;
        var results = new List<AppendResult>(count);
        for (int i = 0; i < count; i++)
        {
            if (body.Length - pos < 20) throw new InvalidOperationException("truncated FSB1 result");
            var msgId = new Guid(span.Slice(pos, 16), bigEndian: true); pos += 16;
            bool dedup = span[pos++] != 0;
            bool hotKey = span[pos++] != 0;
            int curLen = System.Buffers.Binary.BinaryPrimitives.ReadUInt16BigEndian(span.Slice(pos, 2)); pos += 2;
            if (body.Length - pos < curLen) throw new InvalidOperationException("truncated FSB1 cursor");
            var cursor = new Cursor(System.Text.Encoding.UTF8.GetString(span.Slice(pos, curLen))); pos += curLen;
            results.Add(new AppendResult(msgId, cursor, dedup, fb with { HotKey = hotKey }));
        }
        if (pos != body.Length) throw new InvalidOperationException("trailing bytes in FSB1 response");
        return new AppendBatchResult(results, fb);
    }

    internal static JsonObject DecodeAppendFramePageToJson(byte[] bytes)
    {
        var span = bytes.AsSpan();
        if (span.Length < 4) throw new InvalidOperationException("truncated FSA1 page");
        int count = (int)System.Buffers.Binary.BinaryPrimitives.ReadUInt32BigEndian(span.Slice(0, 4));
        int pos = 4;
        var records = new JsonArray();
        for (int i = 0; i < count; i++)
        {
            int bodyLen = (int)System.Buffers.Binary.BinaryPrimitives.ReadUInt32BigEndian(span.Slice(pos, 4)); pos += 4;
            var fb = span.Slice(pos, bodyLen); pos += bodyLen;
            uint crc = System.Buffers.Binary.BinaryPrimitives.ReadUInt32BigEndian(span.Slice(pos, 4)); pos += 4;
            if (Crc32(fb) != crc) throw new InvalidOperationException("corrupt FSA1 checksum");
            int p = 0;
            if (fb.Length < 4 || fb[0] != (byte)'F' || fb[1] != (byte)'S' || fb[2] != (byte)'A' || fb[3] != (byte)'1')
                throw new InvalidOperationException("not an FSA1 frame");
            p += 4;
            int wLen = System.Buffers.Binary.BinaryPrimitives.ReadUInt16BigEndian(fb.Slice(p, 2)); p += 2;
            var writer = System.Text.Encoding.UTF8.GetString(fb.Slice(p, wLen)); p += wLen;
            var reqId = new Guid(fb.Slice(p, 16), bigEndian: true); p += 16;
            long epoch = (long)System.Buffers.Binary.BinaryPrimitives.ReadUInt64BigEndian(fb.Slice(p, 8)); p += 8;
            byte flags = fb[p++];
            var rec = new JsonObject { ["request_id"] = reqId.ToString(), ["writer"] = writer, ["session_epoch"] = epoch };
            if ((flags & 0x01) != 0)
            {
                long ev = System.Buffers.Binary.BinaryPrimitives.ReadInt64BigEndian(fb.Slice(p, 8)); p += 8;
                rec["event_time_ns"] = ev.ToString(System.Globalization.CultureInfo.InvariantCulture);
            }
            if ((flags & 0x02) != 0) rec["use_compression"] = true;
            int kLen = (int)System.Buffers.Binary.BinaryPrimitives.ReadUInt32BigEndian(fb.Slice(p, 4)); p += 4;
            if (kLen > 0) rec["key_base64"] = Convert.ToBase64String(fb.Slice(p, kLen)); p += kLen;
            int pLen = (int)System.Buffers.Binary.BinaryPrimitives.ReadUInt32BigEndian(fb.Slice(p, 4)); p += 4;
            rec["payload_base64"] = Convert.ToBase64String(fb.Slice(p, pLen)); p += pLen;
            int mCount = System.Buffers.Binary.BinaryPrimitives.ReadUInt16BigEndian(fb.Slice(p, 2)); p += 2;
            var meta = new JsonObject();
            for (int m = 0; m < mCount; m++)
            {
                int nLen = System.Buffers.Binary.BinaryPrimitives.ReadUInt16BigEndian(fb.Slice(p, 2)); p += 2;
                int vLen = (int)System.Buffers.Binary.BinaryPrimitives.ReadUInt32BigEndian(fb.Slice(p, 4)); p += 4;
                var name = System.Text.Encoding.UTF8.GetString(fb.Slice(p, nLen)); p += nLen;
                meta[name] = Convert.ToBase64String(fb.Slice(p, vLen)); p += vLen;
            }
            rec["metadata_base64"] = meta;
            if (p != fb.Length) throw new InvalidOperationException("trailing FSA1 bytes");
            records.Add(rec);
        }
        return new JsonObject { ["records"] = records };
    }

    internal static byte[] EncodeBatchResponseFrames(JsonNode reply)
    {
        var results = reply["results"] as JsonArray ?? new JsonArray();
        var feedback = reply["feedback"] as JsonObject;
        using var ms = new MemoryStream(41 + results.Count * 64);
        ms.Write("FSB1"u8);
        WriteU32Be(ms, (uint)results.Count);
        WriteU32Be(ms, (uint)(feedback?["recommended_batch_count"]?.GetValue<int>() ?? 0));
        WriteU32Be(ms, (uint)(feedback?["recommended_batch_bytes"]?.GetValue<int>() ?? 0));
        Span<byte> db = stackalloc byte[8];
        System.Buffers.Binary.BinaryPrimitives.WriteDoubleBigEndian(db, feedback?["pressure"]?.GetValue<double>() ?? 0.0);
        ms.Write(db);
        WriteU64Be(ms, (ulong)(feedback?["retry_after_ms"]?.GetValue<long>() ?? 0));
        WriteU64Be(ms, (ulong)(feedback?["max_frame_bytes"]?.GetValue<long>() ?? 0));
        ms.WriteByte((feedback?["hot_key"]?.GetValue<bool>() ?? false) ? (byte)1 : (byte)0);
        foreach (var item in results)
        {
            var id = Guid.Parse(item?["message_id"]?.GetValue<string>() ?? Guid.Empty.ToString());
            ms.Write(id.ToByteArray(bigEndian: true));
            ms.WriteByte((item?["deduplicated"]?.GetValue<bool>() ?? false) ? (byte)1 : (byte)0);
            ms.WriteByte((item?["feedback"]?["hot_key"]?.GetValue<bool>() ?? false) ? (byte)1 : (byte)0);
            var cur = System.Text.Encoding.UTF8.GetBytes(item?["cursor"]?.GetValue<string>() ?? "");
            WriteU16Be(ms, (ushort)cur.Length);
            ms.Write(cur);
        }
        return ms.ToArray();
    }
}
