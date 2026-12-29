using System.Net;
using System.Text.Json;
using AppMagnifique.Sdk;

static class BatchingTests
{
    private static ClientOptions Options(int maxPending = 1000, int batchSize = 100,
        TimeSpan? interval = null, string? outbox = null, Action<Exception>? errorHandler = null) => new()
        {
            BaseUrl = "https://telemetry.example/",
            Project = "legacy",
            Secret = "test-project-secret-only",
            ClientId = "test-client",
            ClientPublicKey = "PUBLIC\nKEY",
            DistroId = "test-distro",
            MaxPending = maxPending,
            BatchSize = batchSize,
            FlushInterval = interval ?? TimeSpan.FromHours(1),
            RetryInitialBackoff = TimeSpan.FromMilliseconds(20),
            RetryMaxBackoff = TimeSpan.FromMilliseconds(40),
            OutboxDirectory = outbox,
            ErrorHandler = errorHandler
        };
    private static void Check(bool valid, string message)
    {
        if (!valid) throw new Exception(message);
    }
    private static async Task<T> Throws<T>(Func<Task> action) where T : Exception
    {
        try { await action(); }
        catch (T error) { return error; }
        throw new Exception($"Expected {typeof(T).Name}");
    }
    private static async Task<JsonElement[]> ReadBatch(HttpRequestMessage request)
    {
        Check(request.RequestUri!.AbsolutePath == "/v1/telemetry/batch", "Batch ignores legacy project");
        Check(request.Headers.Authorization!.ToString() == "Bearer test-project-secret-only", "Batch bearer");
        var raw = await request.Content!.ReadAsByteArrayAsync();
        Check(raw.Length <= 256 * 1024, "Batch UTF-8 byte limit");
        using var document = JsonDocument.Parse(raw);
        var events = document.RootElement.GetProperty("events").EnumerateArray().Select(e => e.Clone()).ToArray();
        Check(events.Length is >= 1 and <= 100, "Batch count limit");
        return events;
    }
    private static HttpResponseMessage Accept(JsonElement[] events) => new(HttpStatusCode.OK)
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

    public static async Task RunAsync()
    {
        await SnapshotAsync();
        await RetryAndInvalidReceiptsAsync();
        await PartialRejectionAsync();
        await BoundAndBytesAsync();
        await WorkerAsync();
        await DiskAsync();
        await ShutdownAsync();
        await ConcurrentFlushAsync();
        await CancellationAndInFlightShutdownAsync();
        foreach (var options in new[] { Options(batchSize: 101), Options(maxPending: 0), Options(interval: TimeSpan.Zero) })
            await Throws<ArgumentException>(() => { using var _ = new Client(options); return Task.CompletedTask; });
    }

    private static async Task SnapshotAsync()
    {
        var handler = new RecordingHandler(async request =>
        {
            var events = await ReadBatch(request);
            Check(events.Length == 2, "Two buffered events in one batch");
            Check(events[0].GetProperty("payload").GetProperty("nested").GetProperty("value").GetString() == "original",
                "Payload deep copy");
            foreach (var e in events)
            {
                Check(e.GetProperty("type").GetString() == "event" &&
                    e.GetProperty("client_id").GetString() == "test-client" &&
                    e.GetProperty("client_public_key").GetString() == "PUBLIC\nKEY" &&
                    e.GetProperty("distro_id").GetString() == "test-distro" &&
                    e.GetProperty("timestamp").GetString()!.Length > 0, "Full event metadata");
                Check(Guid.TryParse(e.GetProperty("event_id").GetString(), out _), "UUID generated on enqueue");
            }
            return Accept(events);
        });
        await using var client = new Client(Options(), handler);
        var nested = new Dictionary<string, object?> { ["value"] = "original" };
        var first = await client.EmitAsync("event", new Dictionary<string, object?> { ["nested"] = nested });
        nested["value"] = "changed";
        var second = await client.EmitAsync("event", new Dictionary<string, object?>());
        Check(first.Queued && second.Queued && first.EventId != second.EventId && first.Id == 0 && handler.Calls == 0,
            "Queued ack and no immediate send");
        await client.FlushAsync();
        Check(client.PendingCount == 0 && handler.Calls == 1, "Flush drained queue");
    }

    private static async Task RetryAndInvalidReceiptsAsync()
    {
        foreach (var failure in new[] { "429", "500", "transport", "missing", "reordered", "bad-second", "wrong-status", "bad-json" })
        {
            string? original = null;
            var calls = 0;
            var handler = new RecordingHandler(async request =>
            {
                var raw = await request.Content!.ReadAsStringAsync();
                var events = await ReadBatch(request);
                if (++calls == 1)
                {
                    original = raw;
                    switch (failure)
                    {
                        case "429": return new(HttpStatusCode.TooManyRequests);
                        case "500": return new(HttpStatusCode.InternalServerError);
                        case "transport": throw new HttpRequestException("test-project-secret-only");
                        case "missing": return new(HttpStatusCode.OK) { Content = new StringContent("{\"results\":[]}") };
                        case "bad-json": return new(HttpStatusCode.OK) { Content = new StringContent("{\"results\":") };
                    }
                    var results = events.Select((e, i) => new Dictionary<string, object?>
                    {
                        ["event_id"] = e.GetProperty("event_id").GetString(),
                        ["status"] = 201,
                        ["id"] = i + 1,
                        ["received_at"] = "now"
                    }).ToArray();
                    if (failure == "reordered") Array.Reverse(results);
                    if (failure == "bad-second") results[1]["id"] = 0;
                    if (failure == "wrong-status") results[1]["status"] = 503;
                    return new(HttpStatusCode.OK) { Content = new StringContent(JsonSerializer.Serialize(new { results })) };
                }
                Check(raw == original, "Retry must preserve full bytes and IDs");
                return Accept(events);
            });
            await using var client = new Client(Options(), handler);
            for (var i = 0; i < 2; i++) await client.EmitAsync("event", new Dictionary<string, object?>());
            await Throws<Exception>(() => client.FlushAsync());
            Check(client.PendingCount == 2 && calls == 1 && client.LastError is not null,
                "Invalid receipt retained all events; Flush did not retry");
            await client.FlushAsync();
            Check(client.PendingCount == 0 && calls == 2, "Retry delivered");
        }
    }

    private static async Task PartialRejectionAsync()
    {
        var handler = new RecordingHandler(async request =>
        {
            var events = await ReadBatch(request);
            var results = new List<Dictionary<string, object?>>
            {
                new() { ["event_id"] = events[0].GetProperty("event_id").GetString(), ["status"] = 201,
                    ["id"] = 1, ["received_at"] = "now" }
            };
            foreach (var (status, i) in new[] { (400, 1), (403, 2), (409, 3) })
                results.Add(new()
                {
                    ["event_id"] = events[i].GetProperty("event_id").GetString(),
                    ["status"] = status,
                    ["error"] = "test-project-secret-only"
                });
            return new(HttpStatusCode.OK) { Content = new StringContent(JsonSerializer.Serialize(new { results })) };
        });
        await using var client = new Client(Options(), handler);
        for (var i = 0; i < 4; i++) await client.EmitAsync("event", new Dictionary<string, object?>());
        var error = await Throws<AggregateException>(() => client.FlushAsync());
        Check(error.InnerExceptions.Count == 3 && error.InnerExceptions.All(e => e is BatchException) &&
            client.PendingCount == 0 && !error.ToString().Contains("test-project-secret-only"),
            "Successful and permanently rejected events removed; errors sanitized");
    }

    private static async Task BoundAndBytesAsync()
    {
        var handler = new RecordingHandler(async request =>
        {
            var events = await ReadBatch(request);
            Check(events.Length == 1, "Byte limit splits large events");
            return Accept(events);
        });
        await using var client = new Client(Options(maxPending: 2), handler);
        for (var i = 0; i < 2; i++)
            await client.EmitAsync("event", new Dictionary<string, object?> { ["value"] = new string('x', 140000) });
        await Throws<QueueFullException>(() => client.EmitAsync("event", new Dictionary<string, object?>()));
        await client.FlushAsync();
        Check(handler.Calls == 2 && client.PendingCount == 0, "Byte split drained");
        await Throws<ArgumentException>(() => client.EmitAsync("event",
            new Dictionary<string, object?> { ["value"] = new string('x', 256 * 1024) }));
    }

    private static async Task WorkerAsync()
    {
        foreach (var mode in new[] { "count", "interval", "retry" })
        {
            var delivered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var reported = new TaskCompletionSource<Exception>(TaskCreationOptions.RunContinuationsAsynchronously);
            var calls = 0;
            string? id = null;
            var handler = new RecordingHandler(async request =>
            {
                var events = await ReadBatch(request);
                var current = events[0].GetProperty("event_id").GetString();
                if (id is null) id = current;
                Check(id == current, "Background retry kept ID");
                if (++calls == 1 && mode == "retry") return new(HttpStatusCode.ServiceUnavailable);
                delivered.TrySetResult();
                return Accept(events);
            });
            await using var client = new Client(Options(batchSize: mode == "count" ? 2 : 100,
                interval: mode == "count" ? TimeSpan.FromHours(1) : TimeSpan.FromMilliseconds(20),
                errorHandler: e => reported.TrySetResult(e)), handler);
            await client.EmitAsync("event", new Dictionary<string, object?>());
            if (mode == "count") await client.EmitAsync("event", new Dictionary<string, object?>());
            await delivered.Task.WaitAsync(TimeSpan.FromSeconds(3));
            await client.FlushAsync();
            Check(client.PendingCount == 0, "Worker drained");
            if (mode == "retry")
            {
                var error = await reported.Task.WaitAsync(TimeSpan.FromSeconds(3));
                Check(error is ApiException { StatusCode: 503 } && calls == 2, "Background failures observable");
            }
        }
    }

    private static async Task DiskAsync()
    {
        var directory = Path.Combine(Directory.GetCurrentDirectory(), "outbox-test-" + Guid.NewGuid());
        Directory.CreateDirectory(directory);
        try
        {
            var unrelated = Path.Combine(directory, "unrelated.txt");
            File.WriteAllText(unrelated, "keep");
            string? savedId = null;
            var client = new Client(Options(outbox: directory), new RecordingHandler(async request =>
            {
                var events = await ReadBatch(request);
                Check(events[0].GetProperty("event_id").GetString() == savedId, "Shutdown retained ID");
                return new(HttpStatusCode.ServiceUnavailable);
            }));
            var ack = await client.EmitAsync("event", new Dictionary<string, object?> { ["value"] = "original" });
            savedId = ack.EventId;
            var path = Path.Combine(directory, savedId + ".json");
            Check(File.Exists(path) && !File.ReadAllText(path).Contains("test-project-secret-only"), "Persisted before ack; no credentials");
            await Throws<ApiException>(() => client.CloseAsync());
            await Throws<ObjectDisposedException>(() => client.EmitAsync("event", new Dictionary<string, object?>()));
            var replay = new Client(Options(outbox: directory), new RecordingHandler(async request =>
            {
                var events = await ReadBatch(request);
                Check(events[0].GetProperty("event_id").GetString() == savedId, "Restart preserved stable ID");
                return Accept(events);
            }));
            Check(replay.PendingCount == 1, "Loaded durable outbox");
            await replay.DisposeAsync();
            Check(!File.Exists(path) && File.ReadAllText(unrelated) == "keep", "Only acknowledged outbox record deleted");
            var permanentlyRejected = new Client(Options(outbox: directory), new RecordingHandler(async request =>
            {
                var events = await ReadBatch(request);
                return new(HttpStatusCode.OK)
                {
                    Content = new StringContent(JsonSerializer.Serialize(new
                    {
                        results = events.Select(e => new
                        {
                            event_id = e.GetProperty("event_id").GetString(),
                            status = 403,
                            error = "denied"
                        })
                    }))
                };
            }));
            var rejectedAck = await permanentlyRejected.EmitAsync("event", new Dictionary<string, object?>());
            await Throws<BatchException>(() => permanentlyRejected.CloseAsync());
            Check(!File.Exists(Path.Combine(directory, rejectedAck.EventId + ".json")), "Permanent rejection deletes disk record");
            File.WriteAllText(path, "{broken");
            await Throws<OutboxException>(() => { using var _ = new Client(Options(outbox: directory)); return Task.CompletedTask; });
            Check(File.Exists(path), "Malformed record not silently deleted");
            File.Delete(path);
            // Loading more records than the configured capacity must fail without deleting either.
            var failed = new Client(Options(outbox: directory), new RecordingHandler(_ =>
                Task.FromResult(new HttpResponseMessage(HttpStatusCode.ServiceUnavailable))));
            await failed.EmitAsync("event", new Dictionary<string, object?>());
            await failed.EmitAsync("event", new Dictionary<string, object?>());
            await Throws<ApiException>(() => failed.CloseAsync());
            await Throws<QueueFullException>(() => { using var _ = new Client(Options(maxPending: 1, outbox: directory)); return Task.CompletedTask; });
            Check(Directory.GetFiles(directory, "*.json").Length == 2, "Capacity error preserves records");
            var missingDirectory = Path.Combine(directory, "write-failure");
            var writeFailed = new Client(Options(outbox: missingDirectory));
            Directory.Delete(missingDirectory);
            await Throws<OutboxException>(() => writeFailed.EmitAsync("event", new Dictionary<string, object?>()));
            Check(writeFailed.PendingCount == 0, "Outbox write failure cannot enqueue");
            await writeFailed.DisposeAsync();
        }
        finally { Directory.Delete(directory, true); }
    }

    private static async Task ShutdownAsync()
    {
        var handler = new RecordingHandler(async request => Accept(await ReadBatch(request)));
        var client = new Client(Options(), handler);
        await client.EmitAsync("event", new Dictionary<string, object?>());
        await client.DisposeAsync();
        Check(client.PendingCount == 0 && handler.Calls == 1, "Graceful shutdown flushes");
        await client.CloseAsync();
        var failedHandler = new RecordingHandler(_ => Task.FromResult(new HttpResponseMessage(HttpStatusCode.ServiceUnavailable)));
        var failed = new Client(Options(), failedHandler);
        await failed.EmitAsync("event", new Dictionary<string, object?>());
        await Throws<ApiException>(() => failed.CloseAsync());
        var count = failedHandler.Calls;
        await Task.Delay(100);
        Check(failedHandler.Calls == count && failed.PendingCount == 1 && failed.LastError is not null,
            "Worker stops even when shutdown fails");
    }

    private static async Task ConcurrentFlushAsync()
    {
        var active = 0;
        var handler = new RecordingHandler(async request =>
        {
            Check(Interlocked.Increment(ref active) == 1, "One active flush");
            await Task.Delay(20);
            var events = await ReadBatch(request);
            Interlocked.Decrement(ref active);
            return Accept(events);
        });
        await using var client = new Client(Options(), handler);
        var enqueues = Enumerable.Range(0, 20).Select(_ => client.EmitAsync("event", new Dictionary<string, object?>()));
        await Task.WhenAll(enqueues);
        await Task.WhenAll(client.FlushAsync(), client.FlushAsync(), client.FlushAsync());
        Check(client.PendingCount == 0 && handler.Calls == 1, "Serialized flushes do not resend");
    }

    private static async Task CancellationAndInFlightShutdownAsync()
    {
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var calls = 0;
        string? originalId = null;
        var handler = new CancellableHandler(async (request, token) =>
        {
            var events = await ReadBatch(request);
            if (Interlocked.Increment(ref calls) == 1)
            {
                originalId = events[0].GetProperty("event_id").GetString();
                started.TrySetResult();
                await Task.Delay(System.Threading.Timeout.InfiniteTimeSpan, token);
            }
            Check(originalId == events[0].GetProperty("event_id").GetString(), "Shutdown retry kept ID");
            return Accept(events);
        });
        var client = new Client(Options(interval: TimeSpan.FromMilliseconds(10)), handler);
        await client.EmitAsync("event", new Dictionary<string, object?>());
        await started.Task.WaitAsync(TimeSpan.FromSeconds(3));
        using var cancellation = new CancellationTokenSource(TimeSpan.FromMilliseconds(20));
        await Throws<OperationCanceledException>(() => client.FlushAsync(cancellation.Token));
        await client.CloseAsync().WaitAsync(TimeSpan.FromSeconds(3));
        Check(client.PendingCount == 0 && calls == 2, "Shutdown cancelled worker and gracefully flushed");
    }

    private sealed class CancellableHandler(
        Func<HttpRequestMessage, CancellationToken, Task<HttpResponseMessage>> respond) : HttpMessageHandler
    {
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
            => respond(request, cancellationToken);
    }
}
