using System.Net;
using System.Text.Json;
using AppMagnifique.Sdk;

static class ClientIdTests
{
    private static ClientOptions Options(bool allow = true, string? directory = null) => new()
    {
        BaseUrl = "https://telemetry.example",
        Secret = "test-only-ingestion-secret",
        ClientId = "service",
        ClientPublicKey = "public",
        DistroId = "release",
        AllowClientIdOverrides = allow,
        FlushInterval = TimeSpan.FromHours(1),
        OutboxDirectory = directory
    };

    private static void Check(bool value, string message)
    {
        if (!value) throw new Exception(message);
    }

    private static async Task Throws<T>(Func<Task> action) where T : Exception
    {
        try { await action(); }
        catch (T) { return; }
        throw new Exception($"Expected {typeof(T).Name}");
    }

    private static RecordingHandler Handler(List<string> ids) => new(async request =>
    {
        using var body = JsonDocument.Parse(await request.Content!.ReadAsStringAsync());
        if (body.RootElement.TryGetProperty("events", out var batch))
        {
            var events = batch.EnumerateArray().ToArray();
            ids.AddRange(events.Select(e => e.GetProperty("client_id").GetString()!));
            return new HttpResponseMessage(HttpStatusCode.OK)
            {
                Content = new StringContent(JsonSerializer.Serialize(new
                {
                    results = events.Select((e, i) => new
                    {
                        event_id = e.GetProperty("event_id").GetString(),
                        status = 201,
                        id = i + 1,
                        received_at = "now"
                    })
                }))
            };
        }
        ids.Add(body.RootElement.GetProperty("client_id").GetString()!);
        return new HttpResponseMessage(HttpStatusCode.Created)
        {
            Content = new StringContent("""{"id":1,"received_at":"now"}""")
        };
    });

    public static async Task RunAsync()
    {
        var ids = new List<string>();
        await using (var client = new Client(Options(), Handler(ids)))
        {
            await client.EmitAsync("event", new Dictionary<string, object?>(), clientId: " user-a ");
            await client.EmitAsync("event", new Dictionary<string, object?>(), clientId: "user-b");
            await client.EmitAsync("event", new Dictionary<string, object?>());
            await client.FlushAsync();
            await client.EmitAsync("event", new Dictionary<string, object?>(), sendImmediately: true, clientId: "user-c");
            await client.EmitAsync("event", new Dictionary<string, object?>(), sendImmediately: true);
            foreach (var invalid in new[] { "", "  ", new string('x', 257) })
                await Throws<ArgumentException>(() =>
                    client.EmitAsync("event", new Dictionary<string, object?>(), clientId: invalid));
        }
        Check(ids.SequenceEqual(["user-a", "user-b", "service", "user-c", "service"]),
            "Per-event IDs must not change defaults or other buffered events.");
        await using (var client = new Client(Options(allow: false), Handler(ids)))
            await Throws<ArgumentException>(() =>
                client.EmitAsync("event", new Dictionary<string, object?>(), clientId: "user-a"));

        var directory = Path.Combine(Path.GetTempPath(), "sdk-client-ids-" + Guid.NewGuid().ToString("N"));
        try
        {
            var failed = new Client(Options(directory: directory), new RecordingHandler(_ =>
                Task.FromResult(new HttpResponseMessage(HttpStatusCode.ServiceUnavailable))));
            await failed.EmitAsync("event", new Dictionary<string, object?>(), clientId: "user-a");
            await failed.EmitAsync("event", new Dictionary<string, object?>(), clientId: "user-b");
            await Throws<ApiException>(() => failed.CloseAsync());
            await Throws<OutboxException>(() =>
            {
                using var _ = new Client(Options(allow: false, directory: directory));
                return Task.CompletedTask;
            });
            ids.Clear();
            await using (var recovered = new Client(Options(directory: directory), Handler(ids)))
                await recovered.FlushAsync();
            Check(ids.Order().SequenceEqual(["user-a", "user-b"]), "Outbox must preserve per-event IDs.");
            Check(Directory.GetFiles(directory).Length == 0, "Recovered events must be acknowledged.");
        }
        finally
        {
            if (Directory.Exists(directory)) Directory.Delete(directory, true);
        }
    }
}
