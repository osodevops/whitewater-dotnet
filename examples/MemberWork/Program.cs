using Whitewater;

var client = new WhitewaterClient(
    "whitewater-local-development-admin-key",
    new[]
    {
        new Uri("http://localhost:7371"),
        new Uri("http://localhost:7372"),
        new Uri("http://localhost:7373"),
    });

var demo = await client.CreateDomainAsync("demo");
await demo.CreateFeedAsync("work");
await demo.CreateSubscriptionAsync("audit", "work", ReaderStart.Beginning());

var member = demo.Member("audit");
var joined = await member.JoinAsync(Guid.NewGuid());
Console.WriteLine($"joined subscription epoch {joined.OwnershipEpoch}");
