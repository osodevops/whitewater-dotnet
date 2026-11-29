using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using System.Numerics;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using Whitewater;

internal static class Program
{
    private static readonly uint[] Blake3Iv = {
        0x6A09E667u, 0xBB67AE85u, 0x3C6EF372u, 0xA54FF53Au,
        0x510E527Fu, 0x9B05688Cu, 0x1F83D9ABu, 0x5BE0CD19u
    };
    private static readonly int[][] Blake3Sched = {
        new[] {0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15},
        new[] {2, 6, 3, 10, 7, 0, 4, 13, 1, 11, 12, 5, 9, 14, 15, 8},
        new[] {3, 4, 10, 12, 13, 2, 7, 14, 6, 5, 9, 0, 11, 15, 8, 1},
        new[] {10, 7, 12, 9, 14, 3, 13, 15, 4, 0, 11, 2, 5, 8, 1, 6},
        new[] {12, 13, 9, 11, 15, 10, 14, 8, 7, 2, 5, 3, 0, 1, 6, 4},
        new[] {9, 14, 11, 5, 8, 12, 15, 1, 13, 3, 0, 10, 2, 6, 4, 7},
        new[] {11, 15, 5, 0, 1, 9, 8, 6, 14, 10, 2, 12, 3, 4, 7, 13}
    };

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
        Span<uint> v = stackalloc uint[16] {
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

    private static readonly uint[] CrcTable = BuildCrcTable();
    private static uint[] BuildCrcTable()
    {
        var t = new uint[256];
        for (uint i = 0; i < 256; i++)
        {
            uint c = i;
            for (int k = 0; k < 8; k++) c = (c & 1) != 0 ? (0xEDB88320u ^ (c >> 1)) : (c >> 1);
            t[i] = c;
        }
        return t;
    }

    private static uint Crc32(ReadOnlySpan<byte> span)
    {
        uint c = 0xFFFFFFFFu;
        foreach (byte b in span) c = CrcTable[(c ^ b) & 0xFF] ^ (c >> 8);
        return c ^ 0xFFFFFFFFu;
    }

    private static byte[] EncodeAppendPage(string writerStr, long epoch, List<(byte[] Key, long EventTimeNs)> recs, byte[] payload)
    {
        byte[] wb = Encoding.UTF8.GetBytes(writerStr);
        int wLen = wb.Length;
        int pLen = payload.Length;
        int total = 4;
        foreach (var r in recs)
            total += 4 + (4 + 2 + wLen + 16 + 8 + 1 + 8 + 4 + r.Key.Length + 4 + pLen + 2) + 4;
        var buf = new byte[total];
        BinaryPrimitives.WriteUInt32BigEndian(buf.AsSpan(0, 4), (uint)recs.Count);
        int pos = 4;
        var rng = Random.Shared;
        foreach (var r in recs)
        {
            int bodyLen = 4 + 2 + wLen + 16 + 8 + 1 + 8 + 4 + r.Key.Length + 4 + pLen + 2;
            BinaryPrimitives.WriteUInt32BigEndian(buf.AsSpan(pos, 4), (uint)bodyLen);
            pos += 4;
            int bodyStart = pos;
            buf[pos] = (byte)'F'; buf[pos + 1] = (byte)'S'; buf[pos + 2] = (byte)'A'; buf[pos + 3] = (byte)'1';
            pos += 4;
            BinaryPrimitives.WriteUInt16BigEndian(buf.AsSpan(pos, 2), (ushort)wLen);
            pos += 2;
            Buffer.BlockCopy(wb, 0, buf, pos, wLen);
            pos += wLen;
            BinaryPrimitives.WriteUInt64BigEndian(buf.AsSpan(pos, 8), ((ulong)rng.NextInt64() & ~0xF000UL) | 0x4000UL);
            BinaryPrimitives.WriteUInt64BigEndian(buf.AsSpan(pos + 8, 8), ((ulong)rng.NextInt64() & ~(3UL << 62)) | (2UL << 62));
            pos += 16;
            BinaryPrimitives.WriteUInt64BigEndian(buf.AsSpan(pos, 8), (ulong)epoch);
            pos += 8;
            buf[pos++] = 1;
            BinaryPrimitives.WriteInt64BigEndian(buf.AsSpan(pos, 8), r.EventTimeNs);
            pos += 8;
            BinaryPrimitives.WriteUInt32BigEndian(buf.AsSpan(pos, 4), (uint)r.Key.Length);
            pos += 4;
            Buffer.BlockCopy(r.Key, 0, buf, pos, r.Key.Length);
            pos += r.Key.Length;
            BinaryPrimitives.WriteUInt32BigEndian(buf.AsSpan(pos, 4), (uint)pLen);
            pos += 4;
            Buffer.BlockCopy(payload, 0, buf, pos, pLen);
            pos += pLen;
            buf[pos] = 0; buf[pos + 1] = 0;
            pos += 2;
            uint crc = Crc32(buf.AsSpan(bodyStart, pos - bodyStart));
            BinaryPrimitives.WriteUInt32BigEndian(buf.AsSpan(pos, 4), crc);
            pos += 4;
        }
        return buf;
    }

    private static byte[] FastKey(long idx)
    {
        var b = new byte[16];
        b[0] = (byte)'k'; b[1] = (byte)'e'; b[2] = (byte)'y'; b[3] = (byte)'-';
        long v = idx;
        for (int i = 15; i >= 4; i--) { b[i] = (byte)('0' + (v % 10)); v /= 10; }
        return b;
    }

    private static string MapOwner(string? ownerId, string[] eps)
    {
        if (!string.IsNullOrEmpty(ownerId))
        {
            for (int i = 0; i < eps.Length; i++)
            {
                string s = (i + 1).ToString(CultureInfo.InvariantCulture);
                if (ownerId.EndsWith("node" + s) || ownerId.EndsWith("-" + s)) return eps[i];
            }
        }
        return eps[0];
    }

    private static int CompareUnsigned(byte[] a, byte[] b)
    {
        for (int i = 0; i < 16; i++)
        {
            if (a[i] != b[i]) return a[i] < b[i] ? -1 : 1;
        }
        return 0;
    }

    public static async Task Main()
    {
        int records = int.TryParse(Environment.GetEnvironmentVariable("BENCH_RECORDS"), out int r) ? r : 300000;
        int recBytes = int.TryParse(Environment.GetEnvironmentVariable("BENCH_BYTES"), out int b) ? b : 1024;
        int writers = int.TryParse(Environment.GetEnvironmentVariable("BENCH_WRITERS"), out int wCount) ? wCount : 16;
        int batch = int.TryParse(Environment.GetEnvironmentVariable("BENCH_BATCH"), out int bSize) ? bSize : 512;
        int ranges = int.TryParse(Environment.GetEnvironmentVariable("BENCH_RANGES"), out int rngCount) ? rngCount : 1;
        int inFlight = int.TryParse(Environment.GetEnvironmentVariable("BENCH_IN_FLIGHT"), out int inf) ? inf : 5;
        int pageLimit = int.TryParse(Environment.GetEnvironmentVariable("BENCH_PAGE_LIMIT"), out int pl) ? pl : 16384;
        bool useSchema = (int.TryParse(Environment.GetEnvironmentVariable("BENCH_SCHEMA"), out int sc) ? sc : 0) != 0;
        string mode = Environment.GetEnvironmentVariable("BENCH_MODE") ?? "all";
        string[] eps = (Environment.GetEnvironmentVariable("WHITEWATER_ENDPOINTS") ?? "http://localhost:7771,http://localhost:7772,http://localhost:7773")
            .Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)
            .Select(e => e.TrimEnd('/')).ToArray();
        string apiKey = Environment.GetEnvironmentVariable("WHITEWATER_API_KEY") ?? "whitewater-local-development-admin-key";

        var client = new WhitewaterClient(apiKey, eps.Select(e => new Uri(e)).ToList());
        string suffix = (DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() % 10000000000L).ToString(CultureInfo.InvariantCulture);
        string domainName = "csbench" + suffix;
        string fullFeed = domainName + ".events";

        var sb = new StringBuilder($"CREATE DOMAIN {domainName}; CREATE FEED {fullFeed}; ");
        for (int w = 0; w < writers; w++)
            sb.Append($"CREATE WRITER {domainName}.benchw{w} TO {fullFeed}; ");
        await client.WclAsync(sb.ToString());

        using var http = new HttpClient(new SocketsHttpHandler { MaxConnectionsPerServer = 128 });
        http.DefaultRequestHeaders.Add("Authorization", $"Bearer {apiKey}");

        if (ranges > 1)
        {
            BigInteger two128 = BigInteger.One << 128;
            for (int i = 1; i < ranges; i++)
            {
                string tok = ((two128 * i) / ranges).ToString("x32", CultureInfo.InvariantCulture).PadLeft(32, '0');
                if (tok.Length > 32) tok = tok.Substring(tok.Length - 32);
                string reqJson = JsonSerializer.Serialize(new { request_id = Guid.NewGuid().ToString(), feed = fullFeed, split_at = tok });
                var resp = await http.PostAsync(eps[0] + "/v1/admin/ranges/split", new StringContent(reqJson, Encoding.UTF8, "application/json"));
                resp.EnsureSuccessStatusCode();
            }
        }

        byte[] payload;
        if (useSchema)
        {
            string schemaDef = "{\"type\":\"object\",\"required\":[\"id\",\"amount\",\"currency\",\"pad\"],\"properties\":{\"id\":{\"type\":\"string\",\"minLength\":3},\"amount\":{\"type\":\"number\",\"minimum\":0},\"currency\":{\"type\":\"string\",\"minLength\":3},\"pad\":{\"type\":\"string\"}},\"additionalProperties\":false}";
            await client.UpdateSchemaAsync(fullFeed, schemaDef, SchemaTarget.Message, SchemaType.Json, SchemaCompatibility.Backward);
            client.Schemas.SetCacheTtl(TimeSpan.FromSeconds(60));
            string prefix = "{\"id\":\"ord-000001\",\"amount\":125.5,\"currency\":\"EUR\",\"pad\":\"";
            string sfx = "\"}";
            int padLen = Math.Max(0, recBytes - prefix.Length - sfx.Length);
            payload = Encoding.UTF8.GetBytes(prefix + new string('a', padLen) + sfx);
        }
        else
        {
            payload = new byte[recBytes];
            Array.Fill(payload, (byte)0xAB);
        }

        var plc = await client.WclAsync($"INSPECT PLACEMENT FOR FEED {fullFeed};");
        var pData = plc.Results[0].Data;
        var routes = new List<(byte[]? EndExclusive, string OwnerUri)>();
        var routesArr = pData?["range_map"]?["routes"] as JsonArray;
        var assignsArr = pData?["range_assignments"] as JsonArray;
        if (routesArr == null || routesArr.Count == 0)
        {
            routes.Add((null, MapOwner(pData?["owner"]?.GetValue<string>(), eps)));
        }
        else
        {
            var ownerMap = new Dictionary<string, string>();
            if (assignsArr != null)
            {
                foreach (var a in assignsArr)
                {
                    if (a is JsonObject ao)
                        ownerMap[ao["range_id"]!.ToString()] = MapOwner(ao["owner"]?.GetValue<string>(), eps);
                }
            }
            foreach (var rn in routesArr)
            {
                if (rn is JsonObject ro)
                {
                    string rid = ro["range_id"]!.ToString();
                    string? endHex = ro["bounds"]?["end_exclusive"]?.GetValue<string>();
                    byte[]? endB = (!string.IsNullOrEmpty(endHex) && endHex.Length == 32) ? Convert.FromHexString(endHex) : null;
                    routes.Add((endB, ownerMap.GetValueOrDefault(rid, eps[0])));
                }
            }
        }

        int RouteIdx(byte[] keyB)
        {
            if (routes.Count <= 1) return 0;
            byte[] tok = KeyToken(keyB);
            for (int i = 0; i < routes.Count; i++)
            {
                if (routes[i].EndExclusive == null || CompareUnsigned(tok, routes[i].EndExclusive!) < 0) return i;
            }
            return routes.Count - 1;
        }

        if (mode == "write" || mode == "all")
        {
            var openSb = new StringBuilder();
            for (int w = 0; w < writers; w++) openSb.Append($"OPEN WRITER SESSION {domainName}.benchw{w}; ");
            var opened = await client.WclAsync(openSb.ToString());
            long[] epochs = opened.Results.Select(res => res.Data!["session_epoch"]!.GetValue<long>()).ToArray();
            if (useSchema) await client.Schemas.ValidateResourceWriteAsync(fullFeed, null, payload);

            var latencies = new ConcurrentBag<double>();
            long acked = 0;
            long errors = 0;
            int per = records / writers;
            int extra = records % writers;
            var sw = Stopwatch.StartNew();
            var tasks = new List<Task>();

            for (int w = 0; w < writers; w++)
            {
                int share = per + (w < extra ? 1 : 0);
                long offset = (long)w * records;
                string wName = $"{domainName}.benchw{w}";
                long epoch = epochs[w];
                tasks.Add(Task.Run(async () =>
                {
                    using var sem = new SemaphoreSlim(inFlight);
                    var batchTasks = new List<Task>();
                    var buckets = Enumerable.Range(0, routes.Count).Select(_ => new List<(byte[] Key, long EventTimeNs)>(batch)).ToList();

                    void Flush(int rIdx, List<(byte[] Key, long EventTimeNs)> recs)
                    {
                        var copy = new List<(byte[] Key, long EventTimeNs)>(recs);
                        recs.Clear();
                        string ownerUri = routes[rIdx].OwnerUri;
                        if (useSchema)
                        {
                            client.Schemas.ValidateResourceWriteAsync(fullFeed, copy[0].Key, payload).GetAwaiter().GetResult();
                        }
                        byte[] page = EncodeAppendPage(wName, epoch, copy, payload);
                        sem.Wait();
                        var t0 = Stopwatch.GetTimestamp();
                        batchTasks.Add(Task.Run(async () =>
                        {
                            try
                            {
                                var content = new ByteArrayContent(page);
                                content.Headers.ContentType = new System.Net.Http.Headers.MediaTypeHeaderValue("application/vnd.whitewater.frames");
                                using var req = new HttpRequestMessage(HttpMethod.Post, ownerUri + "/v1/writers/append-batch") { Content = content };
                                req.Headers.Accept.Add(new System.Net.Http.Headers.MediaTypeWithQualityHeaderValue("application/vnd.whitewater.frames"));
                                using var resp = await http.SendAsync(req);
                                _ = await resp.Content.ReadAsByteArrayAsync();
                                latencies.Add(Stopwatch.GetElapsedTime(t0).TotalMilliseconds);
                                if (resp.IsSuccessStatusCode) Interlocked.Add(ref acked, copy.Count);
                                else Interlocked.Add(ref errors, copy.Count);
                            }
                            finally
                            {
                                sem.Release();
                            }
                        }));
                    }

                    for (int i = 0; i < share; i++)
                    {
                        long idx = offset + i;
                        byte[] k = FastKey(idx);
                        int rIdx = RouteIdx(k);
                        buckets[rIdx].Add((k, 1700000000000000000L + idx));
                        if (buckets[rIdx].Count >= batch) Flush(rIdx, buckets[rIdx]);
                    }
                    for (int rIdx = 0; rIdx < routes.Count; rIdx++)
                    {
                        if (buckets[rIdx].Count > 0) Flush(rIdx, buckets[rIdx]);
                    }
                    await Task.WhenAll(batchTasks);
                }));
            }
            await Task.WhenAll(tasks);
            double sec = sw.Elapsed.TotalSeconds;
            var sorted = latencies.OrderBy(x => x).ToArray();
            double Pct(double q) => sorted.Length == 0 ? 0 : sorted[Math.Min(sorted.Length - 1, (int)Math.Round(q * (sorted.Length - 1)))];
            Console.WriteLine("BENCH_RESULT " + JsonSerializer.Serialize(new {
                system = "whitewater-dotnet", mode = "write", records = acked, record_bytes = recBytes, schema = useSchema,
                seconds = Math.Round(sec, 3), records_per_sec = Math.Round(acked / sec, 1),
                mib_per_sec = Math.Round((acked * (double)recBytes) / sec / 1048576.0, 2),
                p50_ms = Math.Round(Pct(0.50), 2), p95_ms = Math.Round(Pct(0.95), 2), p99_ms = Math.Round(Pct(0.99), 2), errors
            }));
        }

        if (mode == "read" || mode == "all")
        {
            var sw = Stopwatch.StartNew();
            long count = 0;
            long bytesRead = 0;
            string? after = null;
            int step = 0;
            async Task<(int Count, string? NextCur, HttpResponseMessage Resp, Stream Stream)> StartPageAsync(string? cur)
            {
                string reqJson = cur == null
                    ? JsonSerializer.Serialize(new { feed = fullFeed, limit = pageLimit })
                    : JsonSerializer.Serialize(new { feed = fullFeed, after = cur, limit = pageLimit });
                var req = new HttpRequestMessage(HttpMethod.Post, eps[Interlocked.Increment(ref step) % eps.Length] + "/v1/readers/temporary/fetch")
                {
                    Content = new StringContent(reqJson, Encoding.UTF8, "application/json")
                };
                req.Headers.Accept.Add(new System.Net.Http.Headers.MediaTypeWithQualityHeaderValue("application/vnd.whitewater.frames"));
                var resp = await http.SendAsync(req, HttpCompletionOption.ResponseHeadersRead);
                var st = await resp.Content.ReadAsStreamAsync();
                byte[] hdr = new byte[8];
                int got = 0;
                while (got < 8)
                {
                    int n = await st.ReadAsync(hdr.AsMemory(got, 8 - got));
                    if (n <= 0) break;
                    got += n;
                }
                if (got < 8) { resp.Dispose(); return (0, null, resp, st); }
                int pageCount = (int)BinaryPrimitives.ReadUInt32LittleEndian(hdr.AsSpan(0, 4));
                int nextLen = (int)BinaryPrimitives.ReadUInt32LittleEndian(hdr.AsSpan(4, 4));
                if (pageCount == 0) { resp.Dispose(); return (0, null, resp, st); }
                byte[] nextB = new byte[nextLen];
                int gotNext = 0;
                while (gotNext < nextLen)
                {
                    int n = await st.ReadAsync(nextB.AsMemory(gotNext, nextLen - gotNext));
                    if (n <= 0) break;
                    gotNext += n;
                }
                string? nextCur = nextLen > 0 ? Encoding.Latin1.GetString(nextB) : null;
                return (pageCount, nextCur, resp, st);
            }

            var drainTasks = new List<Task<long>>();
            var curTask = StartPageAsync(null);
            while (count < records && curTask != null)
            {
                var (pageCount, nextCur, resp, st) = await curTask;
                if (pageCount == 0) break;
                Task<(int, string?, HttpResponseMessage, Stream)>? nextTask = null;
                if (!string.IsNullOrEmpty(nextCur) && nextCur != after && (count + pageCount) < records)
                {
                    nextTask = StartPageAsync(nextCur);
                }
                int pc = pageCount;
                drainTasks.Add(Task.Run(async () =>
                {
                    using (resp)
                    using (st)
                    {
                        using var ms = new MemoryStream(pc * 1100);
                        await st.CopyToAsync(ms);
                        byte[] tail = ms.GetBuffer();
                        int pos = 0;
                        long b = 0;
                        for (int i = 0; i < pc; i++)
                        {
                            int curLen = (int)BinaryPrimitives.ReadUInt32LittleEndian(tail.AsSpan(pos, 4));
                            pos += 4 + curLen;
                            int frameLen = (int)BinaryPrimitives.ReadUInt32LittleEndian(tail.AsSpan(pos, 4));
                            pos += 4;
                            b += BinaryPrimitives.ReadUInt32BigEndian(tail.AsSpan(pos + 68, 4));
                            pos += frameLen;
                        }
                        return b;
                    }
                }));
                count += pageCount;
                after = nextCur;
                curTask = nextTask;
            }
            foreach (var dt in drainTasks) bytesRead += await dt;
            double sec = sw.Elapsed.TotalSeconds;
            Console.WriteLine("BENCH_RESULT " + JsonSerializer.Serialize(new {
                system = "whitewater-dotnet", mode = "read", records = count,
                seconds = Math.Round(sec, 3), records_per_sec = Math.Round(count / sec, 1),
                mib_per_sec = Math.Round(bytesRead / sec / 1048576.0, 2)
            }));
        }
    }
}
