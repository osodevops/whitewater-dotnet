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
}
