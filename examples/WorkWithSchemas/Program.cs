using System.Text;
using Whitewater;

// End-to-end walkthrough of the Whitewater Schema Registry
// (whitewater.schema.registry):
// - Setting up JSON Schema, Avro, and Protobuf schemas on Feeds (key & message)
//   and StateStores
// - Automatic client-side validation on sync AppendAsync, async WriteAsync, and
//   StateStore.PutAsync — showing where WhitewaterException.SchemaValidation
//   errors surface
// - BACKWARD, FORWARD, and FULL schema evolution compatibility checks
// - Sharing a schema across Feeds with read-only linked targets (LinkSchemaAsync)
//
// Run against a local Riverbed (ports 7371–7373):
//   dotnet run --project examples/WorkWithSchemas

var client = new WhitewaterClient(
    "whitewater-local-development-admin-key",
    new[]
    {
        new Uri("http://localhost:7371"),
        new Uri("http://localhost:7372"),
        new Uri("http://localhost:7373"),
    });

var shop = await client.CreateDomainAsync("shop");
await shop.CreateFeedAsync("orders");
await shop.CreateFeedAsync("invoices");
var orders = shop.Feed("orders");
var customers = await shop.DefineStateStoreAsync(StateStore.Named("customers"));

// 1. Invalid schema definition is rejected immediately on registration
try
{
    await client.UpdateSchemaAsync("shop.orders", "{not-valid-json", SchemaTarget.Message, SchemaType.Json);
}
catch (WhitewaterException.SchemaValidation ex)
{
    Console.WriteLine($"Caught invalid schema definition: {string.Join("; ", ex.Violations)}");
}

// 2. Register JSON Schema on shop.orders (both Key and Message)
await client.UpdateSchemaAsync(
    "shop.orders",
    @"{""type"":""string"",""pattern"":""^ord-[0-9]+$""}",
    SchemaTarget.Key,
    SchemaType.Json);

var orderEntry = await client.UpdateSchemaAsync(
    "shop.orders",
    @"{""type"":""object"",""required"":[""orderId"",""total""],""properties"":{""orderId"":{""type"":""string""},""total"":{""type"":""number"",""minimum"":0}},""additionalProperties"":false}",
    SchemaTarget.Message,
    SchemaType.Json,
    SchemaCompatibility.Backward);
Console.WriteLine($"Registered {orderEntry.Key} v{orderEntry.Version}");

// 3. Produce valid & invalid records (sync AppendAsync + async WriteAsync)
await using (var writer = await orders.WriterAsync("order-ingest"))
{
    await writer.AppendAsync("ord-100", @"{""orderId"":""ord-100"",""total"":49.95}");

    try
    {
        await writer.AppendAsync("bad-key", @"{""orderId"":""ord-101"",""total"":10}");
    }
    catch (WhitewaterException.SchemaValidation ex)
    {
        Console.WriteLine($"Caught invalid key on AppendAsync: {string.Join("; ", ex.Violations)}");
    }

    try
    {
        await writer.AppendAsync("ord-102", @"{""orderId"":""ord-102"",""total"":-5}");
    }
    catch (WhitewaterException.SchemaValidation ex)
    {
        Console.WriteLine($"Caught invalid message on AppendAsync: {string.Join("; ", ex.Violations)}");
    }

    // Async WriteAsync: invalid record faults its Task without poisoning valid records in the batch
    var badTask = writer.WriteAsync("ord-103", @"{""orderId"":""ord-103""}");
    var goodTask = writer.WriteAsync("ord-104", @"{""orderId"":""ord-104"",""total"":120}");
    try
    {
        await badTask;
    }
    catch (WhitewaterException.SchemaValidation ex)
    {
        Console.WriteLine($"Caught invalid async WriteAsync: {string.Join("; ", ex.Violations)}");
    }
    var goodAck = await goodTask;
    Console.WriteLine($"Valid async WriteAsync committed: {goodAck.MessageId}");
}

// 4. Avro schema on shop.invoices + BACKWARD / FORWARD / FULL compatibility
var avroV1 = @"{""type"":""record"",""name"":""Invoice"",""fields"":[{""name"":""id"",""type"":""string""},{""name"":""amount"",""type"":""long""}]}";
await client.UpdateSchemaAsync("shop.invoices", avroV1, SchemaTarget.Message, SchemaType.Avro, SchemaCompatibility.Backward);

var avroAddReqNoDefault = @"{""type"":""record"",""name"":""Invoice"",""fields"":[{""name"":""id"",""type"":""string""},{""name"":""amount"",""type"":""long""},{""name"":""currency"",""type"":""string""}]}";
var backCheck = await client.CheckSchemaCompatibilityAsync("shop.invoices", avroAddReqNoDefault, SchemaTarget.Message, SchemaType.Avro);
Console.WriteLine($"Avro BACKWARD check (new required field without default): compatible={backCheck.Compatible}");

await client.UpdateSchemaCompatibilityAsync("shop.invoices", SchemaTarget.Message, SchemaCompatibility.Forward);
var avroDropAmount = @"{""type"":""record"",""name"":""Invoice"",""fields"":[{""name"":""id"",""type"":""string""}]}";
var fwdCheck = await client.CheckSchemaCompatibilityAsync("shop.invoices", avroDropAmount, SchemaTarget.Message, SchemaType.Avro);
Console.WriteLine($"Avro FORWARD check (dropping required field): compatible={fwdCheck.Compatible}");

await client.UpdateSchemaCompatibilityAsync("shop.invoices", SchemaTarget.Message, SchemaCompatibility.Full);
var avroGoodV2 = @"{""type"":""record"",""name"":""Invoice"",""fields"":[{""name"":""id"",""type"":""string""},{""name"":""amount"",""type"":""long""},{""name"":""currency"",""type"":""string"",""default"":""EUR""}]}";
var invV2 = await client.UpdateSchemaAsync("shop.invoices", avroGoodV2, SchemaTarget.Message, SchemaType.Avro, SchemaCompatibility.Full);
Console.WriteLine($"Evolved {invV2.Key} to v{invV2.Version}");

// 5. Protobuf schema on StateStore shop.customers
var protoV1 = "syntax = \"proto3\";\nmessage Customer {\n  string id = 1;\n  string email = 2;\n  int32 tier = 3;\n}";
await client.UpdateSchemaAsync("shop.customers", protoV1, SchemaTarget.Message, SchemaType.Protobuf);
await customers.PutAsync("cust-1", Encoding.UTF8.GetBytes(@"{""id"":""cust-1"",""email"":""alice@example.com"",""tier"":2}"));
try
{
    await customers.PutAsync("cust-2", Encoding.UTF8.GetBytes(@"{""id"":""cust-2"",""tier"":""not-an-int""}"));
}
catch (WhitewaterException.SchemaValidation ex)
{
    Console.WriteLine($"Caught invalid StateStore.PutAsync payload: {string.Join("; ", ex.Violations)}");
}

// 6. Read-only linked schema across feeds
var audit = await client.CreateDomainAsync("audit");
await audit.CreateFeedAsync("orders");
var linked = await client.LinkSchemaAsync("shop.orders", SchemaTarget.Message, "audit.orders", SchemaTarget.Message);
Console.WriteLine($"Linked read-only schema {linked.Key} -> {linked.SourceKey}");
