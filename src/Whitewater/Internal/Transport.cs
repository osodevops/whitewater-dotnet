using System.Net.Http.Headers;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;

namespace Whitewater.Internal;

/// <summary>
/// Minimal JSON-over-HTTP transport: round-robins the configured Node
/// endpoints, attaches the bearer key, and maps (status, code) pairs to
/// typed exceptions via <see cref="WhitewaterException.MapError"/>.
/// </summary>
internal sealed class Transport
{
    private static readonly JsonSerializerOptions JsonOptions = new()
    {
        PropertyNamingPolicy = JsonNamingPolicy.SnakeCaseLower,
        DictionaryKeyPolicy = JsonNamingPolicy.SnakeCaseLower,
    };

    internal static JsonSerializerOptions Json => JsonOptions;

    private readonly IReadOnlyList<Uri> _endpoints;
    private readonly HttpClient _http;
    private int _next;
    public SchemaRegistry SchemaRegistry { get; }
    public IReadOnlyList<Uri> Endpoints => _endpoints;

    // storage_node_id -> the configured endpoint that reported it on /health.
    private readonly Dictionary<string, Uri> _nodeIdentities = new(StringComparer.Ordinal);
    private readonly SemaphoreSlim _identityGate = new(1, 1);
    private DateTime _identitiesProbedAt = DateTime.MinValue;
    private static readonly TimeSpan IdentityReprobe = TimeSpan.FromSeconds(30);

    /// <summary>The configured endpoint whose <c>GET /health</c> reports
    /// <paramref name="storageNodeId"/> — how a range owner maps to an
    /// address this client can reach — or null when none does (send
    /// anywhere; the Node forwards). Probes lazily, at most once per 30s.</summary>
    public async Task<Uri?> EndpointForNodeAsync(string? storageNodeId, CancellationToken ct = default)
    {
        if (string.IsNullOrEmpty(storageNodeId)) return null;
        await _identityGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            if (_nodeIdentities.TryGetValue(storageNodeId, out var known)) return known;
            if (DateTime.UtcNow - _identitiesProbedAt < IdentityReprobe) return null;
            foreach (var endpoint in _endpoints)
            {
                try
                {
                    using var probe = CancellationTokenSource.CreateLinkedTokenSource(ct);
                    probe.CancelAfter(TimeSpan.FromSeconds(5));
                    using var response = await _http.GetAsync(new Uri(endpoint, "/health"), probe.Token)
                        .ConfigureAwait(false);
                    if (!response.IsSuccessStatusCode) continue;
                    var health = JsonNode.Parse(await response.Content.ReadAsStringAsync(probe.Token).ConfigureAwait(false));
                    var id = health?["storage_node_id"]?.GetValue<string>();
                    if (!string.IsNullOrEmpty(id)) _nodeIdentities[id] = endpoint;
                }
                catch (Exception error) when (error is HttpRequestException or OperationCanceledException
                                              or System.Text.Json.JsonException or InvalidOperationException)
                {
                    ct.ThrowIfCancellationRequested();
                    // An unreachable Node stays unmapped until the next probe.
                }
            }
            _identitiesProbedAt = DateTime.UtcNow;
            return _nodeIdentities.TryGetValue(storageNodeId, out var found) ? found : null;
        }
        finally
        {
            _identityGate.Release();
        }
    }

    public Transport(IReadOnlyList<Uri> endpoints, string apiKey, TimeSpan timeout, string? tlsCaPem = null)
    {
        if (endpoints.Count == 0)
            throw new ArgumentException("at least one endpoint is required", nameof(endpoints));
        _endpoints = endpoints;
        if (tlsCaPem is not null)
        {
            var roots = ParseCaPem(tlsCaPem);
            var handler = new SocketsHttpHandler();
            handler.SslOptions.RemoteCertificateValidationCallback = (_, cert, chain, errors) =>
            {
                if (errors == System.Net.Security.SslPolicyErrors.None) return true;
                if (cert is null) return false;
                using var custom = new System.Security.Cryptography.X509Certificates.X509Chain();
                custom.ChainPolicy.TrustMode = System.Security.Cryptography.X509Certificates.X509ChainTrustMode.CustomRootTrust;
                custom.ChainPolicy.RevocationMode = System.Security.Cryptography.X509Certificates.X509RevocationMode.NoCheck;
                custom.ChainPolicy.CustomTrustStore.AddRange(roots);
                if (chain is not null)
                    foreach (var el in chain.ChainElements) custom.ChainPolicy.ExtraStore.Add(el.Certificate);
                return custom.Build(new System.Security.Cryptography.X509Certificates.X509Certificate2(cert));
            };
            _http = new HttpClient(handler) { Timeout = timeout };
        }
        else _http = new HttpClient { Timeout = timeout };
        _http.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", apiKey);
        _http.DefaultRequestHeaders.Accept.ParseAdd("application/json");
        SchemaRegistry = new SchemaRegistry(this);
    }

    internal static System.Security.Cryptography.X509Certificates.X509Certificate2Collection ParseCaPem(string pem)
    {
        if (string.IsNullOrWhiteSpace(pem))
            throw new ArgumentException("TLS CA PEM must not be blank", nameof(pem));
        var roots = new System.Security.Cryptography.X509Certificates.X509Certificate2Collection();
        try { roots.ImportFromPem(pem); }
        catch (Exception ex) { throw new ArgumentException($"invalid TLS CA PEM: {ex.Message}", nameof(pem), ex); }
        if (roots.Count == 0)
            throw new ArgumentException("TLS CA PEM contains no X.509 certificates", nameof(pem));
        return roots;
    }

    public async Task<(byte[] Body, string ContentType, long RouteEpoch)> PostFramesOnAsync(
        Uri? target, string path, byte[] frameBody, CancellationToken ct = default)
    {
        var baseUri = target ?? Endpoint();
        HttpResponseMessage response;
        using (var request = new HttpRequestMessage(HttpMethod.Post, new Uri(baseUri, path)))
        {
            request.Content = new ByteArrayContent(frameBody);
            request.Content.Headers.ContentType = new MediaTypeHeaderValue(Wire.FramesMediaType);
            request.Headers.Accept.Clear();
            request.Headers.Accept.Add(new MediaTypeWithQualityHeaderValue(Wire.FramesMediaType));
            try { response = await _http.SendAsync(request, ct).ConfigureAwait(false); }
            catch (Exception error) when (error is HttpRequestException or TaskCanceledException)
            { throw new WhitewaterException.Unavailable(0, null, $"Node unreachable: {error.Message}"); }
        }
        using (response)
        {
            var bytes = await response.Content.ReadAsByteArrayAsync(ct).ConfigureAwait(false);
            var status = (int)response.StatusCode;
            if (status is >= 200 and < 300)
            {
                long routeEpoch = 0;
                if (response.Headers.TryGetValues("x-whitewater-route-epoch", out var vals))
                    long.TryParse(vals.FirstOrDefault(), System.Globalization.CultureInfo.InvariantCulture, out routeEpoch);
                return (bytes, response.Content.Headers.ContentType?.MediaType ?? "", routeEpoch);
            }
            throw WhitewaterException.MapError(status, Parse(bytes) as JsonObject);
        }
    }

    private Uri Endpoint()
    {
        var index = (int)((uint)Interlocked.Increment(ref _next) % (uint)_endpoints.Count);
        return _endpoints[index];
    }

    public async Task<JsonNode?> GetAsync(string path, CancellationToken ct = default)
    {
        return await RoundTrip(() => new HttpRequestMessage(HttpMethod.Get, new Uri(Endpoint(), path)), ct)
            .ConfigureAwait(false);
    }

    public async Task<JsonNode?> PostAsync(string path, JsonNode body, CancellationToken ct = default)
        => await PostOnAsync(Endpoint(), path, body, ct).ConfigureAwait(false);

    public async Task<JsonNode?> PostOnAsync(Uri target, string path, JsonNode body, CancellationToken ct = default)
    {
        return await RoundTrip(() =>
        {
            var request = new HttpRequestMessage(HttpMethod.Post, new Uri(target, path))
            {
                Content = new StringContent(body.ToJsonString(), Encoding.UTF8, "application/json"),
            };
            return request;
        }, ct).ConfigureAwait(false);
    }

    private async Task<JsonNode?> RoundTrip(
        Func<HttpRequestMessage> requestFactory,
        CancellationToken ct)
    {
        HttpResponseMessage response;
        using (var request = requestFactory())
        {
            try
            {
                response = await _http.SendAsync(request, ct).ConfigureAwait(false);
            }
            catch (Exception error) when (error is HttpRequestException or TaskCanceledException)
            {
                throw new WhitewaterException.Unavailable(0, null, $"Node unreachable: {error.Message}");
            }
        }
        using (response)
        {
            var bytes = await response.Content.ReadAsByteArrayAsync(ct).ConfigureAwait(false);
            var body = Parse(bytes);
            var status = (int)response.StatusCode;
            if (status is >= 200 and < 300)
            {
                return body;
            }
            throw WhitewaterException.MapError(status, body as JsonObject);
        }
    }

    private static JsonNode? Parse(byte[] bytes)
    {
        if (bytes.Length == 0)
        {
            return null;
        }
        try
        {
            return JsonNode.Parse(bytes);
        }
        catch (JsonException)
        {
            return null;
        }
    }
}
