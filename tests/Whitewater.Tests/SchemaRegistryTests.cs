using System.Text;
using Whitewater;
using Whitewater.Testing;
using Xunit;

namespace Whitewater.Tests;

public class SchemaRegistryTests
{
    [Fact]
    public async Task RejectsDirectAccessToInternalSchemaRegistryStore()
    {
        await using var riverbed = new FakeRiverbed();
        var client = new WhitewaterClient("test-key", riverbed.Endpoints);
        var ww = await client.CreateDomainAsync("whitewater");

        Assert.Throws<ArgumentException>(() => ww.StateStore("schema.registry"));
        await Assert.ThrowsAsync<ArgumentException>(
            () => ww.DefineStateStoreAsync(StateStore.Named("schema.registry")));
    }

    [Fact]
    public async Task ValidatesFeedSyncAndAsyncWritesAgainstKeyAndMessageSchemas()
    {
        await using var riverbed = new FakeRiverbed();
        var client = new WhitewaterClient("test-key", riverbed.Endpoints);
        var orders = await client.CreateDomainAsync("orders");
        await orders.CreateFeedAsync("events");
        var feed = orders.Feed("events");

        await client.UpdateSchemaAsync(
            "orders.events",
            @"{""type"":""string"",""pattern"":""^ord-""}",
            SchemaTarget.Key,
            SchemaType.Json);

        var entry = await client.UpdateSchemaAsync(
            "orders.events",
            @"{""type"":""object"",""required"":[""orderId"",""total""],""properties"":{""orderId"":{""type"":""string""},""total"":{""type"":""number"",""minimum"":0}},""additionalProperties"":false}",
            SchemaTarget.Message,
            SchemaType.Json);

        Assert.Equal("orders.events|message", entry.Key);
        Assert.Equal(1, entry.Version);

        await using var writer = await feed.WriterAsync("ingest");
        var ok = await writer.AppendAsync("ord-1", @"{""orderId"":""ord-1"",""total"":25}");
        Assert.NotEqual(Guid.Empty, ok.MessageId);

        await Assert.ThrowsAsync<WhitewaterException.SchemaValidation>(
            () => writer.AppendAsync("bad-key", @"{""orderId"":""ord-1"",""total"":25}"));

        await Assert.ThrowsAsync<WhitewaterException.SchemaValidation>(
            () => writer.AppendAsync("ord-2", @"{""orderId"":""ord-2"",""total"":-5}"));

        await Assert.ThrowsAsync<WhitewaterException.SchemaValidation>(
            () => writer.WriteAsync("ord-3", @"{""orderId"":""ord-3""}"));

        var okAsync = await writer.WriteAsync("ord-4", @"{""orderId"":""ord-4"",""total"":99}");
        Assert.NotEqual(Guid.Empty, okAsync.MessageId);
    }

    [Fact]
    public async Task ValidatesStateStorePutsAndEnforcesBackwardCompatibility()
    {
        await using var riverbed = new FakeRiverbed();
        var client = new WhitewaterClient("test-key", riverbed.Endpoints);
        var shop = await client.CreateDomainAsync("shop");
        var store = await shop.DefineStateStoreAsync(StateStore.Named("customers"));

        await client.UpdateSchemaAsync(
            "shop.customers",
            "syntax = \"proto3\";\nmessage Customer {\n  string id = 1;\n  int32 tier = 2;\n}",
            SchemaTarget.Message,
            SchemaType.Protobuf);

        await store.PutAsync("c1", Encoding.UTF8.GetBytes(@"{""id"":""c1"",""tier"":2}"));
        await Assert.ThrowsAsync<WhitewaterException.SchemaValidation>(
            () => store.PutAsync("c2", Encoding.UTF8.GetBytes(@"{""id"":""c2"",""tier"":""bad""}")));

        await Assert.ThrowsAsync<WhitewaterException.SchemaValidation>(
            () => client.UpdateSchemaAsync(
                "shop.customers",
                "syntax = \"proto3\";\nmessage Customer {\n  string id = 1;\n  string tier = 2;\n}",
                SchemaTarget.Message,
                SchemaType.Protobuf));

        var v2 = await client.UpdateSchemaAsync(
            "shop.customers",
            "syntax = \"proto3\";\nmessage Customer {\n  string id = 1;\n  int32 tier = 2;\n  string email = 3;\n}",
            SchemaTarget.Message,
            SchemaType.Protobuf);
        Assert.Equal(2, v2.Version);
    }

    [Fact]
    public async Task SupportsAvroValidationAndBackwardForwardFullCompatibility()
    {
        await using var riverbed = new FakeRiverbed();
        var client = new WhitewaterClient("test-key", riverbed.Endpoints);
        var billing = await client.CreateDomainAsync("billing");
        await billing.CreateFeedAsync("invoices");
        var feed = billing.Feed("invoices");

        var v1 = @"{""type"":""record"",""name"":""Invoice"",""fields"":[{""name"":""id"",""type"":""string""},{""name"":""amount"",""type"":""long""}]}";
        await client.UpdateSchemaAsync("billing.invoices", v1, SchemaTarget.Message, SchemaType.Avro, SchemaCompatibility.Backward);

        var addReq = @"{""type"":""record"",""name"":""Invoice"",""fields"":[{""name"":""id"",""type"":""string""},{""name"":""amount"",""type"":""long""},{""name"":""currency"",""type"":""string""}]}";
        Assert.False((await client.CheckSchemaCompatibilityAsync("billing.invoices", addReq, SchemaTarget.Message, SchemaType.Avro)).Compatible);

        // Switch to FORWARD: adding a required field is forward-compatible, but dropping 'amount' fails
        await client.UpdateSchemaCompatibilityAsync("billing.invoices", SchemaTarget.Message, SchemaCompatibility.Forward);
        Assert.True((await client.CheckSchemaCompatibilityAsync("billing.invoices", addReq, SchemaTarget.Message, SchemaType.Avro)).Compatible);

        var dropAmount = @"{""type"":""record"",""name"":""Invoice"",""fields"":[{""name"":""id"",""type"":""string""}]}";
        Assert.False((await client.CheckSchemaCompatibilityAsync("billing.invoices", dropAmount, SchemaTarget.Message, SchemaType.Avro)).Compatible);

        // Switch to FULL: adding a field with default succeeds
        await client.UpdateSchemaCompatibilityAsync("billing.invoices", SchemaTarget.Message, SchemaCompatibility.Full);
        var goodFull = @"{""type"":""record"",""name"":""Invoice"",""fields"":[{""name"":""id"",""type"":""string""},{""name"":""amount"",""type"":""long""},{""name"":""currency"",""type"":""string"",""default"":""EUR""}]}";
        var v2 = await client.UpdateSchemaAsync("billing.invoices", goodFull, SchemaTarget.Message, SchemaType.Avro, SchemaCompatibility.Full);
        Assert.Equal(2, v2.Version);

        await using var writer = await feed.WriterAsync("w");
        await writer.AppendAsync("k1", @"{""id"":""inv-1"",""amount"":500}");
        await Assert.ThrowsAsync<WhitewaterException.SchemaValidation>(
            () => writer.AppendAsync("k2", @"{""id"":""inv-2"",""amount"":""bad""}"));
        await Assert.ThrowsAsync<WhitewaterException.SchemaValidation>(
            () => writer.AppendAsync("k3", @"{""id"":""inv-3"",""amount"":10,""extra"":1}"));
    }

    [Fact]
    public async Task CachesLookupsAndRefreshesVersionAfterTtlExpires()
    {
        await using var riverbed = new FakeRiverbed();
        var admin = new WhitewaterClient("test-key", riverbed.Endpoints);
        var ops = await admin.CreateDomainAsync("ops");
        await ops.CreateFeedAsync("metrics");

        var v1 = @"{""type"":""object"",""required"":[""host""],""properties"":{""host"":{""type"":""string""},""cpu"":{""type"":""number""}},""additionalProperties"":false}";
        await admin.UpdateSchemaAsync("ops.metrics", v1, SchemaTarget.Message, SchemaType.Json, SchemaCompatibility.None);

        var producer = new WhitewaterClient("test-key", riverbed.Endpoints);
        producer.Schemas.SetCacheTtl(TimeSpan.FromMilliseconds(40));
        await using var writer = await producer.Domain("ops").Feed("metrics").WriterAsync("p1");

        var before = producer.Schemas.LookupCount;
        await writer.AppendAsync("k1", @"{""host"":""n1""}");
        var afterFirst = producer.Schemas.LookupCount;
        Assert.Equal(before + 2, afterFirst);

        // Subsequent writes within TTL hit cache with 0 remote lookups
        await writer.AppendAsync("k2", @"{""host"":""n2""}");
        await writer.AppendAsync("k3", @"{""host"":""n3""}");
        Assert.Equal(afterFirst, producer.Schemas.LookupCount);

        // Admin evolves schema to v2 requiring 'cpu'
        var v2 = @"{""type"":""object"",""required"":[""host"",""cpu""],""properties"":{""host"":{""type"":""string""},""cpu"":{""type"":""number""}},""additionalProperties"":false}";
        var evolved = await admin.UpdateSchemaAsync("ops.metrics", v2, SchemaTarget.Message, SchemaType.Json, SchemaCompatibility.None);
        Assert.Equal(2, evolved.Version);

        await Task.Delay(70);

        // Next write checks for new version and enforces v2
        await Assert.ThrowsAsync<WhitewaterException.SchemaValidation>(
            () => writer.AppendAsync("k4", @"{""host"":""n4""}"));
        await writer.AppendAsync("k4", @"{""host"":""n4"",""cpu"":0.85}");
    }

    [Fact]
    public async Task SupportsReadOnlyLinkedTargetsAndCrossClusterReplication()
    {
        await using var riverbed = new FakeRiverbed();
        var client = new WhitewaterClient("test-key", riverbed.Endpoints);
        await client.CreateDomainAsync("common");
        var billing = await client.CreateDomainAsync("billing");
        await billing.CreateFeedAsync("orders");

        var v1 = @"{""type"":""object"",""required"":[""orderId""],""properties"":{""orderId"":{""type"":""string""},""total"":{""type"":""number""}},""additionalProperties"":false}";
        await client.UpdateSchemaAsync("common.order", v1, SchemaTarget.Message, SchemaType.Json, SchemaCompatibility.None);

        var linked = await client.LinkSchemaAsync("common.order", SchemaTarget.Message, "billing.orders", SchemaTarget.Message);
        Assert.True(linked.ReadOnly);
        Assert.Equal("common.order|message", linked.SourceKey);

        await Assert.ThrowsAsync<WhitewaterException.SchemaValidation>(
            () => client.UpdateSchemaAsync("billing.orders", v1, SchemaTarget.Message, SchemaType.Json));

        var v2 = @"{""type"":""object"",""required"":[""orderId"",""total""],""properties"":{""orderId"":{""type"":""string""},""total"":{""type"":""number""}},""additionalProperties"":false}";
        await client.UpdateSchemaAsync("common.order", v2, SchemaTarget.Message, SchemaType.Json, SchemaCompatibility.None);
        Assert.Equal(2, (await client.GetSchemaAsync("billing.orders", SchemaTarget.Message))!.Version);

        await using var drRiverbed = new FakeRiverbed();
        var drClient = new WhitewaterClient("test-key", drRiverbed.Endpoints);
        var replica = await client.ReplicateSchemaToAsync(drClient, "prod-eu", "billing.orders", SchemaTarget.Message);
        Assert.True(replica.ReadOnly);
        Assert.Equal("prod-eu", replica.SourceCluster);
        Assert.Equal(2, replica.Version);
        await Assert.ThrowsAsync<WhitewaterException.SchemaValidation>(
            () => drClient.UpdateSchemaAsync("billing.orders", v1, SchemaTarget.Message, SchemaType.Json));
    }
}
