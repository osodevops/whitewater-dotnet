using System.Collections.Concurrent;
using System.Net;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using Whitewater;
using Xunit;

namespace Whitewater.Tests;

/// <summary>FeedWriter.WriteAsync()/WriteEventAsync() — the always-async
/// coalesced write path. Mirrors the Java FeedWriter tests: per-record
/// tasks complete on majority commit, the sender coalesces queued writes
/// into one append-batch, StaleSession reopens resubmit identical
/// request ids, and a short-covering reply fails the batch whole.</summary>
public class WriterAsyncTests : IDisposable
{
    private sealed record Order(string Id, int Total);

    private readonly HttpListener _listener;
    private readonly WhitewaterClient _client;
    private readonly CancellationTokenSource _stop = new();
    private readonly ConcurrentQueue<(string Path, string Body)> _calls = new();
    private readonly ConcurrentQueue<(int Status, string Body)> _batchScript = new();

    private const string WclSession = """
        {
          "request_id": "00000000-0000-7000-8000-000000000010",
          "revision": 1, "authority": "control_plane", "warning": null,
          "results": [{"statement": "s", "message": "ok",
                       "data": {"session_epoch": 42}}]
        }
        """;

    private const string AppendOk = """
        {"message_id": "00000000-0000-7000-8000-000000000009",
         "cursor": "c1", "deduplicated": false,
         "feedback": {"recommended_batch_count": 8, "pressure": 0.1}}
        """;

    public WriterAsyncTests()
    {
        _listener = new HttpListener();
        var probe = new System.Net.Sockets.TcpListener(IPAddress.Loopback, 0);
        probe.Start();
        var port = ((IPEndPoint)probe.LocalEndpoint).Port;
        probe.Stop();
        _listener.Prefixes.Add($"http://127.0.0.1:{port}/");
        _listener.Start();
        _client = new WhitewaterClient(
            "test-key", new[] { new Uri($"http://127.0.0.1:{port}") });
        _ = Task.Run(Serve);
    }

    public void Dispose()
    {
        _stop.Cancel();
        _listener.Stop();
        _listener.Close();
    }

    private async Task Serve()
    {
        while (!_stop.IsCancellationRequested)
        {
            HttpListenerContext context;
            try
            {
                context = await _listener.GetContextAsync();
            }
            catch
            {
                return;
            }
            var path = context.Request.Url?.AbsolutePath ?? "";
            using var ms = new MemoryStream();
            await context.Request.InputStream.CopyToAsync(ms);
            var raw = ms.ToArray();
            var body = context.Request.ContentType != null && context.Request.ContentType.StartsWith(Whitewater.Internal.Wire.FramesMediaType, StringComparison.OrdinalIgnoreCase)
                ? Whitewater.Internal.Wire.DecodeAppendFramePageToJson(raw).ToJsonString()
                : Encoding.UTF8.GetString(raw);
            _calls.Enqueue((path, body));
            var (status, response) = Route(path, body);
            var bytes = Encoding.UTF8.GetBytes(response);
            context.Response.StatusCode = status;
            context.Response.ContentType = "application/json";
            context.Response.ContentLength64 = bytes.Length;
            await context.Response.OutputStream.WriteAsync(bytes);
            context.Response.Close();
        }
    }

    private (int, string) Route(string path, string body) => path switch
    {
        "/v1/admin/wcl" or "/v1/admin/commands" => (200, WclSession),
        "/v1/writers/append" or "/v1/feeds/append" => (200, AppendOk),
        "/v1/writers/append-batch" => Batch(body),
        _ => (200, "{}"),
    };

    private (int, string) Batch(string body)
    {
        if (_batchScript.TryDequeue(out var scripted))
        {
            return scripted;
        }
        var records = JsonNode.Parse(body)!["records"]!.AsArray();
        var results = new JsonArray();
        for (var i = 0; i < records.Count; i++)
        {
            results.Add(new JsonObject
            {
                ["message_id"] = $"00000000-0000-7000-8000-{i + 1:D12}",
                ["cursor"] = $"c{i + 1}",
                ["deduplicated"] = false,
            });
        }
        return (200, new JsonObject
        {
            ["results"] = results,
            ["feedback"] = new JsonObject(),
        }.ToJsonString());
    }

    private JsonNode[] Bodies(string path) => _calls
        .Where(c => c.Path == path)
        .Select(c => JsonNode.Parse(c.Body)!)
        .ToArray();

    private int Count(string path) => _calls.Count(c => c.Path == path);

    [Fact]
    public async Task WriteCoalescesIntoOneBatch()
    {
        var writer = await _client
            .Feed("orders.events", Codecs.Json<Order>())
            .WriterAsync("ingest");
        var coalesced = writer.Linger(TimeSpan.FromMilliseconds(50));
        var pending = Enumerable.Range(0, 3)
            .Select(i => coalesced.WriteAsync($"order-{i}", new Order($"order-{i}", i)))
            .ToArray();
        var results = await Task.WhenAll(pending);
        Assert.All(results, r => Assert.NotEqual(Guid.Empty, r.MessageId));
        var batches = Bodies("/v1/writers/append-batch");
        var batch = Assert.Single(batches);
        Assert.Equal(3, batch["records"]!.AsArray().Count);
        foreach (var record in batch["records"]!.AsArray())
        {
            Assert.False(string.IsNullOrEmpty(record!["request_id"]!.GetValue<string>()));
        }
        await writer.CloseAsync();
    }

    [Fact]
    public async Task WriteSplitsOnMaxBatchRecords()
    {
        var writer = await _client
            .Feed("orders.events", Codecs.Json<Order>())
            .WriterAsync("ingest");
        var split = writer
            .Linger(TimeSpan.FromSeconds(30))
            .MaxBatchRecords(2);
        var pending = Enumerable.Range(0, 3)
            .Select(i => split.WriteAsync($"o-{i}", new Order("o", i)))
            .ToArray();
        await Task.WhenAll(pending);
        var sizes = Bodies("/v1/writers/append-batch")
            .Select(b => b["records"]!.AsArray().Count)
            .ToArray();
        Assert.Equal(new[] { 2, 1 }, sizes);
        await writer.CloseAsync();
    }

    [Fact]
    public async Task StaleSessionReopensAndResubmitsSameRequestId()
    {
        _batchScript.Enqueue((409, """{"error": "fenced", "code": "stale_epoch"}"""));
        var writer = await _client
            .Feed("orders.events", Codecs.Json<Order>())
            .WriterAsync("ingest");
        var result = await writer.WriteAsync("order-1", new Order("o", 1));
        Assert.NotEqual(Guid.Empty, result.MessageId);
        var batches = Bodies("/v1/writers/append-batch");
        Assert.Equal(2, batches.Length);
        var first = batches[0]["records"]![0]!["request_id"]!.GetValue<string>();
        var second = batches[1]["records"]![0]!["request_id"]!.GetValue<string>();
        Assert.Equal(first, second);
        await writer.CloseAsync();
    }

    [Fact]
    public async Task UnavailableRetriesThenSucceeds()
    {
        _batchScript.Enqueue((503, """{"error": "down", "code": "unavailable"}"""));
        var writer = await _client
            .Feed("orders.events", Codecs.Json<Order>())
            .WriterAsync("ingest");
        await writer.WriteAsync("order-1", new Order("o", 1));
        Assert.Equal(2, Count("/v1/writers/append-batch"));
        await writer.CloseAsync();
    }

    [Fact]
    public async Task RefusalFailsEveryPendingWrite()
    {
        _batchScript.Enqueue((400, """{"error": "bad", "code": "refused"}"""));
        _batchScript.Enqueue((400, """{"error": "bad", "code": "refused"}"""));
        var writer = await _client
            .Feed("orders.events", Codecs.Json<Order>())
            .WriterAsync("ingest");
        var pending = Enumerable.Range(0, 2)
            .Select(i => writer.WriteAsync("o", new Order("o", i)))
            .ToArray();
        foreach (var task in pending)
        {
            await Assert.ThrowsAnyAsync<WhitewaterException>(() => task);
        }
        await writer.CloseAsync();
    }

    [Fact]
    public async Task ShortCoveringReplyFailsTheBatch()
    {
        _batchScript.Enqueue((200, """
            {"results": [{"message_id": "00000000-0000-7000-8000-000000000011",
                          "cursor": "c1", "deduplicated": false}],
             "feedback": {}}
            """));
        var writer = await _client
            .Feed("orders.events", Codecs.Json<Order>())
            .WriterAsync("ingest");
        var coalesced = writer.Linger(TimeSpan.FromMilliseconds(50));
        var pending = Enumerable.Range(0, 2)
            .Select(i => coalesced.WriteAsync("o", new Order("o", i)))
            .ToArray();
        foreach (var task in pending)
        {
            var error = await Assert.ThrowsAnyAsync<WhitewaterException>(() => task);
            Assert.Contains("cover every record", error.Message);
        }
        await writer.CloseAsync();
    }

    [Fact]
    public async Task CloseFlushesQueuedWrites()
    {
        var writer = await _client
            .Feed("orders.events", Codecs.Json<Order>())
            .WriterAsync("ingest");
        var held = writer.Linger(TimeSpan.FromSeconds(30));
        var pending = held.WriteAsync("order-1", new Order("order-1", 1));
        await held.CloseAsync();
        var result = await pending;
        Assert.NotEqual(Guid.Empty, result.MessageId);
        Assert.Equal(1, Count("/v1/writers/append-batch"));
    }

    [Fact]
    public async Task WriteAfterCloseThrows()
    {
        var writer = await _client
            .Feed("orders.events", Codecs.Json<Order>())
            .WriterAsync("ingest");
        await writer.CloseAsync();
        await Assert.ThrowsAnyAsync<WhitewaterException>(
            () => writer.WriteAsync("o", new Order("o", 1)));
    }
}
