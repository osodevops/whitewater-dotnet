using Whitewater;

var client = new WhitewaterClient(
    "whitewater-local-development-admin-key",
    new[] { new Uri("http://localhost:7371") });

var accounts = await client.CreateDomainAsync("accounts");
var spec = StateStore.Named("employees")
    .AddUniqueKey("passport")
    .AddNonUniqueKey("department");
await accounts.DefineStateStoreAsync(spec);

var store = accounts.Store("employees", Codecs.Json<Employee>());
await store.PutAsync("emp-1", new Employee("alice", "eng", "P111"),
    PassportKeySet.With("P111", "eng"));

var row = await store.GetAsync("emp-1", strict: true, wait: TimeSpan.FromSeconds(5));
if (row is not null)
{
    Console.WriteLine($"{row.Value.Name} works in {row.Value.Department} (created={row.CreatedAtNs}, updates={row.UpdateCount})");
}
await store.ClearAsync();
await store.DropAsync();

public sealed record Employee(string Name, string Department, string Passport);

public sealed class PassportKeySet : AbstractStoreKeySet
{
    public PassportKeySet WithPassport(string v) => Put<PassportKeySet>("passport", v);
    public PassportKeySet WithDepartment(string v) => Put<PassportKeySet>("department", v);
    public static PassportKeySet With(string passport, string department)
        => new PassportKeySet().WithPassport(passport).WithDepartment(department);
}
