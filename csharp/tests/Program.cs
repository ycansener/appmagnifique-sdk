using System.Net;
using System.Security.Cryptography.X509Certificates;
using System.Text.Json;
using AppMagnifique.Sdk;

static ClientOptions Options(string url = "https://telemetry.example/prefix/", string? secret = null,
    string? project = null, TimeSpan? timeout = null, string distroId = " test-distro ") => new()
    {
        BaseUrl = url,
        Project = project,
        Secret = secret ?? "test-project-secret-only",
        ClientId = " test-client ",
        ClientPublicKey = " PUBLIC\nKEY ",
        DistroId = distroId,
        Timeout = timeout ?? TimeSpan.FromSeconds(10)
    };
static void Check(bool valid, string message)
{
    if (!valid) throw new Exception(message);
}
static async Task<T> Throws<T>(Func<Task> action) where T : Exception
{
    try { await action(); }
    catch (T error) { return error; }
    throw new Exception($"Expected {typeof(T).Name}");
}

if (args.Contains("--integration"))
{
    var handler = new SocketsHttpHandler { AllowAutoRedirect = false };
    var root = new X509Certificate2(Environment.GetEnvironmentVariable("APPMAGNIFIQUE_CA_FILE")!);
    handler.SslOptions.CertificateChainPolicy = new X509ChainPolicy
    {
        TrustMode = X509ChainTrustMode.CustomRootTrust,
        RevocationMode = X509RevocationMode.NoCheck
    };
    handler.SslOptions.CertificateChainPolicy.CustomTrustStore.Add(root);
    using var client = new Client(Options(Environment.GetEnvironmentVariable("APPMAGNIFIQUE_BASE_URL")!), handler);
    Check((await client.CheckClientStatusAsync("sdk-unknown-client")).Status == ClientState.NotFound,
        "Unknown client must return NotFound");
    Check((await client.CheckClientStatusAsync("sdk-banned-client")).Status == ClientState.Banned,
        "Banned client must return Banned");
    var result = await client.EmitAsync("sdk.integration", new Dictionary<string, object?> { ["language"] = "csharp" });
    Check(result.Queued && result.EventId is not null, "Integration queued acknowledgment missing");
    await client.FlushAsync();
    Check((await client.CheckClientStatusAsync()).Status == ClientState.Allowed, "Known client must be allowed");
    using var rejectedHandler = new SocketsHttpHandler { AllowAutoRedirect = false };
    rejectedHandler.SslOptions.CertificateChainPolicy = handler.SslOptions.CertificateChainPolicy;
    using var rejected = new Client(Options(Environment.GetEnvironmentVariable("APPMAGNIFIQUE_BASE_URL")!,
        "wrong-project-secret-only"), rejectedHandler);
    var error = await Throws<ApiException>(() => rejected.EmitAsync("sdk.integration", new Dictionary<string, object?>(), sendImmediately: true));
    Check(error.StatusCode == 401, "Wrong secret must return 401");
    Console.WriteLine("PASS C# real-server HTTPS integration");
    return;
}

var recorded = new RecordingHandler(async request =>
{
    Check(request.RequestUri!.AbsoluteUri ==
        "https://telemetry.example/prefix/v1/projects/SDK%20%2F%20caf%C3%A9%3F%23/telemetry", "Project encoding");
    Check(request.Method == HttpMethod.Post, "HTTP method");
    Check(request.Headers.Authorization!.ToString() == "Bearer test-project-secret-only", "Authorization");
    using var body = JsonDocument.Parse(await request.Content!.ReadAsStringAsync());
    Check(body.RootElement.GetProperty("client_id").GetString() == "test-client", "Client ID");
    Check(body.RootElement.GetProperty("client_public_key").GetString() == "PUBLIC\nKEY", "Public key");
    Check(body.RootElement.GetProperty("distro_id").GetString() == "test-distro", "Distro ID");
    Check(!body.RootElement.TryGetProperty("distroId", out _), "No camel-case distro ID field");
    Check(body.RootElement.GetProperty("type").GetString() == "request.completed", "Event type");
    return new(HttpStatusCode.Created) { Content = new StringContent("{\"id\":42,\"received_at\":\"now\"}") };
});
using (var client = new Client(Options(project: "SDK / café?#"), recorded))
{
    var result = await client.EmitAsync(" request.completed ", new Dictionary<string, object?> { ["duration_ms"] = 42 }, sendImmediately: true);
    Check(result.Id == 42 && recorded.Calls == 1, "Receipt");
}
using (var client = new Client(new ClientOptions
{
    BaseUrl = "https://telemetry.example/prefix/",
    Secret = "test-project-secret-only",
    ClientId = "test-client",
    ClientPublicKey = "PUBLIC\nKEY",
    DistroId = "test-distro"
}, new RecordingHandler(request =>
{
    Check(request.RequestUri!.AbsoluteUri == "https://telemetry.example/prefix/v1/telemetry",
        "Secret-only endpoint");
    Check(request.Headers.Authorization!.ToString() == "Bearer test-project-secret-only", "Secret-only authorization");
    return Task.FromResult(new HttpResponseMessage(HttpStatusCode.Created)
    {
        Content = new StringContent("{\"id\":42,\"received_at\":\"now\"}")
    });
})))
{
    Check((await client.EmitAsync("event", new Dictionary<string, object?>(), sendImmediately: true)).Id == 42, "Secret-only receipt");
}
foreach (var url in new[] { "http://localhost", "https://user:secret@example.com", "https://example.com?q=1", "https://example.com#x" })
    await Throws<ArgumentException>(() => { using var _ = new Client(Options(url)); return Task.CompletedTask; });
await Throws<ArgumentException>(() => { using var _ = new Client(Options(project: "..")); return Task.CompletedTask; });
foreach (var distroId in new[] { "", "   ", new string('x', 257) })
    await Throws<ArgumentException>(() => { using var _ = new Client(Options(distroId: distroId)); return Task.CompletedTask; });

var unused = new RecordingHandler(_ => throw new Exception("Should not send"));
using (var client = new Client(Options(), unused))
{
    foreach (var payload in new[]
    {
        new Dictionary<string, object?> { ["value"] = double.NaN },
        new Dictionary<string, object?> { ["value"] = new string('é', 256 * 1024) }
    }) await Throws<ArgumentException>(() => client.EmitAsync("event", payload));
    await Throws<ArgumentException>(() => client.EmitAsync("", new Dictionary<string, object?>()));
    Check(unused.Calls == 0, "Invalid inputs must not send");
}
foreach (var status in new[] { 301, 302, 307, 400, 401, 403, 413, 500 })
{
    var transport = new RecordingHandler(_ => Task.FromResult(new HttpResponseMessage((HttpStatusCode)status)
    {
        Content = new StringContent("test-project-secret-only")
    }));
    using var client = new Client(Options(), transport);
    var error = await Throws<ApiException>(() => client.EmitAsync("event", new Dictionary<string, object?>(), sendImmediately: true));
    Check(error.StatusCode == status && transport.Calls == 1 && !error.Message.Contains("test-project-secret-only"),
        "Status, retry, or redaction");
}
foreach (var body in new[] { "bad", "{}", "{\"id\":true,\"received_at\":\"now\"}", new string('x', 65537) })
{
    using var client = new Client(Options(), new RecordingHandler(_ => Task.FromResult(
        new HttpResponseMessage(HttpStatusCode.Created) { Content = new StringContent(body) })));
    await Throws<TransportException>(() => client.EmitAsync("event", new Dictionary<string, object?>(), sendImmediately: true));
}
using (var client = new Client(Options(), new RecordingHandler(_ =>
    throw new HttpRequestException("test-project-secret-only"))))
{
    var error = await Throws<TransportException>(() => client.EmitAsync("event", new Dictionary<string, object?>(), sendImmediately: true));
    Check(!error.Message.Contains("test-project-secret-only"), "Transport redaction");
}
using (var handler = new HttpClientHandler { AllowAutoRedirect = true })
{
    using var client = new Client(Options(), handler);
    Check(!handler.AllowAutoRedirect, "Redirects must be disabled");
}
using (var client = new Client(Options(timeout: TimeSpan.FromMilliseconds(5)), new BlockingHandler()))
    await Throws<TransportException>(() => client.EmitAsync("event", new Dictionary<string, object?>(), sendImmediately: true));
using (var client = new Client(Options(), new BlockingHandler()))
{
    using var cancellation = new CancellationTokenSource();
    cancellation.Cancel();
    var error = await Throws<OperationCanceledException>(() =>
        client.EmitAsync("event", new Dictionary<string, object?>(), cancellationToken: cancellation.Token, sendImmediately: true));
    Check(error.CancellationToken == cancellation.Token, "Caller cancellation must be preserved");
}
await BatchingTests.RunAsync();
await ClientIdTests.RunAsync();
await ClientStatusTests.RunAsync();
Console.WriteLine("PASS C# contract, validation, batching, outbox, shutdown, errors, and redirect policy");

sealed class RecordingHandler(Func<HttpRequestMessage, Task<HttpResponseMessage>> respond) : HttpMessageHandler
{
    public int Calls { get; private set; }
    protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
    {
        Calls++;
        return respond(request);
    }
}

sealed class BlockingHandler : HttpMessageHandler
{
    protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
    {
        await Task.Delay(System.Threading.Timeout.Infinite, cancellationToken);
        throw new Exception("A blocked request must be cancelled.");
    }
}
