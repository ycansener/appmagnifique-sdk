using System.Net;
using System.Text.Json;
using AppMagnifique.Sdk;

static class ClientStatusTests
{
    private static ClientOptions Options(TimeSpan? timeout = null) => new()
    {
        BaseUrl = "https://telemetry.example/prefix/",
        Project = "SDK / café?#",
        Secret = "test-project-secret-only",
        ClientId = " test-client ",
        ClientPublicKey = "public",
        DistroId = "release",
        FlushInterval = TimeSpan.FromHours(1),
        Timeout = timeout ?? TimeSpan.FromSeconds(10)
    };

    private static void Check(bool value, string message)
    {
        if (!value) throw new Exception(message);
    }

    private static async Task<T> Throws<T>(Func<Task> action) where T : Exception
    {
        try { await action(); }
        catch (T error) { return error; }
        throw new Exception($"Expected {typeof(T).Name}");
    }

    public static async Task RunAsync()
    {
        foreach (var (code, state, wire) in new[]
        {
            (200, ClientState.Allowed, "allowed"), (403, ClientState.Banned, "banned"),
            (404, ClientState.NotFound, "not_found")
        })
        {
            var selected = code == 200 ? "test-client" : "user /?&%+#café";
            var handler = new RecordingHandler(async request =>
            {
                if (request.Method == HttpMethod.Post)
                {
                    using var body = JsonDocument.Parse(await request.Content!.ReadAsStringAsync());
                    return new HttpResponseMessage(HttpStatusCode.OK)
                    {
                        Content = new StringContent(JsonSerializer.Serialize(new
                        {
                            results = body.RootElement.GetProperty("events").EnumerateArray().Select((e, i) => new
                            {
                                event_id = e.GetProperty("event_id").GetString(),
                                status = 201,
                                id = i + 1,
                                received_at = "now"
                            })
                        }))
                    };
                }
                Check(request.Method == HttpMethod.Get && request.Content is null, "Body-free GET required.");
                Check(request.RequestUri!.AbsolutePath == "/prefix/v1/clients/status", "Shared status route required.");
                Check(request.RequestUri.Query == "?client_id=" + Uri.EscapeDataString(selected), "Client ID encoding.");
                Check(request.Headers.Authorization!.ToString() == "Bearer test-project-secret-only", "Bearer auth.");
                return new HttpResponseMessage((HttpStatusCode)code)
                {
                    Content = new StringContent(JsonSerializer.Serialize(new
                    {
                        client_id = selected,
                        status = wire,
                        error = "test-project-secret-only"
                    }))
                };
            });
            await using var client = new Client(Options(), handler);
            await client.EmitAsync("event", new Dictionary<string, object?>());
            var result = code == 200 ? await client.CheckClientStatusAsync() :
                await client.CheckClientStatusAsync(" " + selected + " ");
            Check(result == new ClientStatus(selected, state), "Typed client status mismatch.");
            Check(handler.Calls == 1 && client.PendingCount == 1, "Status check must not flush or discard queued events.");
        }

        foreach (var (code, body) in new[]
        {
            (200, "bad"), (200, "null"), (200, "[]"), (200, new string('x', 65537)),
            (200, """{"client_id":"wrong","status":"allowed"}"""),
            (403, """{"client_id":"test-client","status":"allowed"}"""),
            (404, """{"error":"Not found."}""")
        })
        {
            await using var client = new Client(Options(), new RecordingHandler(_ => Task.FromResult(
                new HttpResponseMessage((HttpStatusCode)code) { Content = new StringContent(body) })));
            await Throws<TransportException>(() => client.CheckClientStatusAsync());
        }
        foreach (var code in new[] { 301, 307, 400, 401, 429, 500 })
        {
            var handler = new RecordingHandler(_ => Task.FromResult(
                new HttpResponseMessage((HttpStatusCode)code) { Content = new StringContent("test-project-secret-only") }));
            await using var client = new Client(Options(), handler);
            var error = await Throws<ApiException>(() => client.CheckClientStatusAsync());
            Check(error.StatusCode == code && !error.Message.Contains("secret") && handler.Calls == 1,
                "HTTP errors must be sanitized and never retried.");
        }
        var unused = new RecordingHandler(_ => throw new Exception("Invalid requests must not send."));
        var closed = new Client(Options(), unused);
        foreach (var id in new[] { "", " ", new string('x', 257) })
            await Throws<ArgumentException>(() => closed.CheckClientStatusAsync(id));
        using var cancelled = new CancellationTokenSource();
        cancelled.Cancel();
        await Throws<OperationCanceledException>(() => closed.CheckClientStatusAsync(cancellationToken: cancelled.Token));
        await closed.DisposeAsync();
        await Throws<ObjectDisposedException>(() => closed.CheckClientStatusAsync());
        Check(unused.Calls == 0, "Invalid requests must not send.");
        await using var slow = new Client(Options(TimeSpan.FromMilliseconds(5)), new BlockingHandler());
        await Throws<TransportException>(() => slow.CheckClientStatusAsync());
        await using var failed = new Client(Options(), new RecordingHandler(_ =>
            throw new HttpRequestException("test-project-secret-only")));
        var failure = await Throws<TransportException>(() => failed.CheckClientStatusAsync());
        Check(!failure.Message.Contains("secret"), "Transport errors must be sanitized.");
    }
}
