using Whitewater;
using Whitewater.Testing;
using Xunit;

namespace Whitewater.Tests;

/// <summary>Owner routing by Node identity, code-based "exists", and the
/// default page size.</summary>
public sealed class RoutingDefaultsTests
{
    [Fact]
    public void AlreadyExistsIsDecidedByCodeNotLooseText()
    {
        Assert.True(new WhitewaterException.Refused(400, "resource.exists", "anything").IsAlreadyExists);
        Assert.False(new WhitewaterException.Refused(400, "refused", "resource already exists: x").IsAlreadyExists);
        Assert.True(new WhitewaterException.Refused(400, null, "resource already exists: Feed a.b").IsAlreadyExists);
        Assert.False(new WhitewaterException.Refused(400, null, "acknowledgement exists but mismatched").IsAlreadyExists);
        Assert.Equal(1000, ReaderSessionClient.DefaultMaxPageSize);
    }

    [Fact]
    public async Task OwnersMapToTheEndpointReportingThatIdentity()
    {
        await using var riverbed = new FakeRiverbed();
        var client = new WhitewaterClient("test-key", riverbed.Endpoints);
        var reported = await client.Transport.EndpointForNodeAsync(
            (await client.Transport.GetAsync("/health"))!["storage_node_id"]!.GetValue<string>());
        Assert.Equal(riverbed.Endpoint, reported);
        Assert.Null(await client.Transport.EndpointForNodeAsync("whitewater-node1"));
    }

    [Fact]
    public async Task DeclaringAnExistingWriterOrReaderIsTolerated()
    {
        await using var riverbed = new FakeRiverbed();
        var client = new WhitewaterClient("test-key", riverbed.Endpoints);
        var feed = client.Domain("orders").Feed("events");
        await using (await feed.WriterAsync("ingest")) { }
        await using (await feed.WriterAsync("ingest")) { }
        await using (await feed.ReaderAsync("audit")) { }
        await using (await feed.ReaderAsync("audit")) { }
    }

    private const string TestCaPem = """
        -----BEGIN CERTIFICATE-----
        MIIBkDCCATWgAwIBAgIUJZKgQ+Eh6WiVGBOR+Tr2gz0naRkwCgYIKoZIzj0EAwIw
        HTEbMBkGA1UEAwwSV2hpdGV3YXRlciBUZXN0IENBMB4XDTI2MTIyNTExMTc0MloX
        DTM2MTIyMjExMTc0MlowHTEbMBkGA1UEAwwSV2hpdGV3YXRlciBUZXN0IENBMFkw
        EwYHKoZIzj0CAQYIKoZIzj0DAQcDQgAE6M7Fzw2aLYTaauFFT046I0tCq0vIAdJn
        B+DzBdiTkm8WxG99tQLaCibXcJxV1DFxXBb3PiSnyGSUrxzSYs5mG6NTMFEwHQYD
        VR0OBBYEFG43C/P0PmG0asuM31tsnHIPgpOoMB8GA1UdIwQYMBaAFG43C/P0PmG0
        asuM31tsnHIPgpOoMA8GA1UdEwEB/wQFMAMBAf8wCgYIKoZIzj0EAwIDSQAwRgIh
        AKB7V56pB12N1RvFK1UaOKL5M3aSZ5RfwoVqrko64DT/AiEAivRlGH6SIAhzWqSt
        OMmYbGyu8DY6Mpv57HW/NuaNx88=
        -----END CERTIFICATE-----
        """;

    [Fact]
    public async Task BatchAppendsDefaultToBinaryAndRefreshRoutesOnEpochChange()
    {
        await using var riverbed = new FakeRiverbed();
        var client = new WhitewaterClient("test-key", riverbed.Endpoints);
        var feed = client.Domain("orders").Feed("events");
        await using var writer = await feed.WriterAsync("ingest");
        var raw = new WriterSessionClient(client.Transport, "orders.ingest", writer.SessionEpoch);
        await raw.RefreshRoutesAsync();
        Assert.Equal(1, raw.RouteEpoch);

        riverbed.SetRouteEpoch(2);
        var batch = await raw.AppendBatchAsync(new[]
        {
            new WriterSessionClient.AppendInput(System.Text.Encoding.UTF8.GetBytes("k1"), System.Text.Encoding.UTF8.GetBytes("v1")),
        });
        Assert.Single(batch.Results);
        Assert.Equal(1, riverbed.BinaryAppendBatches);
        Assert.Equal(2, raw.RouteEpoch);

        var jsonWriter = raw.UseJson(true);
        await jsonWriter.AppendBatchAsync(new[]
        {
            new WriterSessionClient.AppendInput(System.Text.Encoding.UTF8.GetBytes("k2"), System.Text.Encoding.UTF8.GetBytes("v2")),
        });
        Assert.Equal(1, riverbed.BinaryAppendBatches);
    }

    [Fact]
    public void CustomTlsCaPemAcceptsValidCertAndRejectsInvalidInput()
    {
        var client = WhitewaterClient.WithTlsCaPem("k", new[] { new Uri("https://localhost:7371") }, TestCaPem);
        Assert.NotNull(client);
        Assert.Throws<ArgumentException>(() => WhitewaterClient.WithTlsCaPem("k", new[] { new Uri("https://localhost:7371") }, ""));
        Assert.Throws<ArgumentException>(() => WhitewaterClient.WithTlsCaPem("k", new[] { new Uri("https://localhost:7371") }, "not-a-pem"));
        Assert.Throws<ArgumentException>(() => WhitewaterClient.WithTlsCaCertPath("k", new[] { new Uri("https://localhost:7371") }, "/nonexistent/ca.pem"));
    }
}
