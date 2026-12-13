using System.Text.Json.Nodes;
using Whitewater;

var client = new WhitewaterClient(
    "whitewater-local-development-admin-key",
    new[]
    {
        new Uri("http://localhost:7371"),
        new Uri("http://localhost:7372"),
        new Uri("http://localhost:7373"),
    });

await client.WclAsync("""
    CREATE DOMAIN ops;
    CREATE FEED ops.audit;
    CREATE READER ops.audit.tail FROM ops.audit START AT BEGINNING;
    """);

var exec = await client.CommandsAsync(new[]
{
    new JsonObject { ["command"] = "show", ["kind"] = "feeds" },
});
Console.WriteLine($"executed {exec.Results.Count} commands at revision {exec.Revision}");
