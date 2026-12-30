using System.Net;
using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;

namespace AppMagnifique.Sdk;

public sealed class QueueFullException() : Exception("Telemetry pending queue is full.");
public sealed class OutboxException() : Exception("Unable to read or update telemetry outbox.");
public sealed class BatchException(string eventId, int statusCode)
    : Exception($"Telemetry event {eventId} rejected (HTTP {statusCode}).")
{
    public string EventId { get; } = eventId;
    public int StatusCode { get; } = statusCode;
}

public sealed partial class Client
{
    private const int MaxBodyBytes = 256 * 1024;
    private static readonly Regex EventFile = new(
        @"^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}\.json$",
        RegexOptions.CultureInvariant);
    private sealed record QueuedEvent(string Id, byte[] Body);
    private readonly ClientOptions options;
    private readonly Uri batchEndpoint;
    private readonly object gate = new();
    private readonly SemaphoreSlim flushGate = new(1, 1);
    private readonly SemaphoreSlim wake = new(0, 1);
    private readonly CancellationTokenSource stop = new();
    private readonly List<QueuedEvent> pending = [];
    private readonly Task worker;
    private Task? closeTask;
    private bool closing;
    private bool disposed;
    private Exception? lastError;

    public int PendingCount { get { lock (gate) return pending.Count; } }
    public Exception? LastError { get { lock (gate) return lastError; } }

    private static void ValidateBatchOptions(ClientOptions options)
    {
        if (options.MaxPending < 1 || options.BatchSize is < 1 or > 100 ||
            options.FlushInterval <= TimeSpan.Zero || options.FlushInterval.TotalMilliseconds > int.MaxValue ||
            options.RetryInitialBackoff <= TimeSpan.Zero ||
            options.RetryMaxBackoff < options.RetryInitialBackoff ||
            options.RetryMaxBackoff > TimeSpan.FromSeconds(60))
            throw new ArgumentException("Invalid queue, batch, interval, or retry configuration.");
    }

    private void LoadOutbox()
    {
        if (options.OutboxDirectory is null) return;
        try
        {
            Directory.CreateDirectory(options.OutboxDirectory);
            foreach (var path in Directory.EnumerateFiles(options.OutboxDirectory).Order(StringComparer.Ordinal))
            {
                var name = Path.GetFileName(path);
                if (!EventFile.IsMatch(name)) continue;
                if ((File.GetAttributes(path) & FileAttributes.ReparsePoint) != 0) throw new OutboxException();
                if (new FileInfo(path).Length + 13 > MaxBodyBytes) throw new OutboxException();
                var body = File.ReadAllBytes(path);
                using var document = JsonDocument.Parse(body);
                var e = document.RootElement;
                if (e.ValueKind != JsonValueKind.Object ||
                    e.GetProperty("event_id").GetString() + ".json" != name ||
                    e.GetProperty("payload").ValueKind != JsonValueKind.Object ||
                    (!options.AllowClientIdOverrides && e.GetProperty("client_id").GetString() != clientId) ||
                    e.GetProperty("client_public_key").GetString() != clientPublicKey ||
                    e.GetProperty("distro_id").GetString() != distroId ||
                    !DateTimeOffset.TryParse(e.GetProperty("timestamp").GetString(), out _))
                    throw new OutboxException();
                Text(e.GetProperty("type").GetString()!, "EventType", 100);
                Text(e.GetProperty("client_id").GetString()!, "ClientId", 256);
                if (pending.Count >= options.MaxPending) throw new QueueFullException();
                pending.Add(new QueuedEvent(name[..^5], body));
            }
            foreach (var path in Directory.EnumerateDirectories(options.OutboxDirectory))
                if (EventFile.IsMatch(Path.GetFileName(path))) throw new OutboxException();
        }
        catch (Exception error) when (error is IOException or UnauthorizedAccessException or JsonException or
            KeyNotFoundException or InvalidOperationException or ArgumentException)
        {
            throw new OutboxException();
        }
    }

    private Receipt Enqueue(QueuedEvent e)
    {
        lock (gate)
        {
            ObjectDisposedException.ThrowIf(closing, this);
            if (pending.Count >= options.MaxPending) throw new QueueFullException();
            if (options.OutboxDirectory is not null)
            {
                var path = Path.Combine(options.OutboxDirectory, e.Id + ".json");
                var stage = path + ".pending";
                var created = false;
                try
                {
                    using (var file = new FileStream(stage, FileMode.CreateNew, FileAccess.Write, FileShare.None))
                    {
                        created = true;
                        file.Write(e.Body);
                        file.Flush(true);
                    }
                    File.Move(stage, path);
                }
                catch (Exception error) when (error is IOException or UnauthorizedAccessException)
                {
                    if (created) { try { File.Delete(stage); } catch (IOException) { } catch (UnauthorizedAccessException) { } }
                    throw new OutboxException();
                }
            }
            pending.Add(e);
            if (pending.Count >= options.BatchSize && wake.CurrentCount == 0) wake.Release();
            return new Receipt(0, "", e.Id, true);
        }
    }

    private void Observe(Exception error)
    {
        lock (gate) lastError = error;
        if (options.ErrorHandler is not null)
            _ = Task.Run(() => { try { options.ErrorHandler(error); } catch { /* Callback failures must not stop delivery. */ } });
    }

    /// <summary>Drains batches with one attempt each, stopping at the first failure.</summary>
    public async Task FlushAsync(CancellationToken cancellationToken = default)
    {
        lock (gate) ObjectDisposedException.ThrowIf(closing, this);
        try { await FlushCoreAsync(cancellationToken).ConfigureAwait(false); }
        catch (Exception error) { Observe(error); throw; }
    }

    private async Task FlushCoreAsync(CancellationToken cancellationToken)
    {
        await flushGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            lock (gate) ObjectDisposedException.ThrowIf(disposed, this);
            while (true)
            {
                cancellationToken.ThrowIfCancellationRequested();
                List<QueuedEvent> batch = [];
                using var body = new MemoryStream();
                body.Write(Encoding.UTF8.GetBytes("{\"events\":["));
                lock (gate)
                {
                    foreach (var e in pending)
                    {
                        var extra = e.Body.Length + (batch.Count > 0 ? 1 : 0);
                        if (batch.Count == options.BatchSize || body.Length + extra + 2 > MaxBodyBytes) break;
                        if (batch.Count > 0) body.WriteByte((byte)',');
                        body.Write(e.Body);
                        batch.Add(e);
                    }
                }
                if (batch.Count == 0) return;
                body.Write(Encoding.UTF8.GetBytes("]}"));
                var raw = await SendAsync(batchEndpoint, body.ToArray(), HttpStatusCode.OK, cancellationToken)
                    .ConfigureAwait(false);
                List<(string Id, int Status)> validated = [];
                try
                {
                    using var document = JsonDocument.Parse(raw);
                    var results = document.RootElement.GetProperty("results");
                    if (results.ValueKind != JsonValueKind.Array || results.GetArrayLength() != batch.Count)
                        throw InvalidReceipt();
                    var index = 0;
                    foreach (var result in results.EnumerateArray())
                    {
                        var id = result.GetProperty("event_id").GetString();
                        var status = result.GetProperty("status").GetInt32();
                        if (id != batch[index++].Id) throw InvalidReceipt();
                        if (status == 201)
                        {
                            if (result.GetProperty("id").GetInt64() <= 0 ||
                                string.IsNullOrEmpty(result.GetProperty("received_at").GetString()))
                                throw InvalidReceipt();
                        }
                        else if (status is 400 or 403 or 409)
                        {
                            if (string.IsNullOrEmpty(result.GetProperty("error").GetString())) throw InvalidReceipt();
                        }
                        else throw InvalidReceipt();
                        validated.Add((id!, status));
                    }
                }
                catch (Exception error) when (error is JsonException or KeyNotFoundException or
                    InvalidOperationException or FormatException or OverflowException)
                { throw InvalidReceipt(); }
                List<Exception> failures = [];
                lock (gate)
                {
                    foreach (var result in validated)
                    {
                        if (options.OutboxDirectory is not null)
                        {
                            try { File.Delete(Path.Combine(options.OutboxDirectory, result.Id + ".json")); }
                            catch (Exception error) when (error is IOException or UnauthorizedAccessException)
                            { failures.Add(new OutboxException()); continue; }
                        }
                        pending.RemoveAll(e => e.Id == result.Id);
                        if (result.Status != 201) failures.Add(new BatchException(result.Id, result.Status));
                    }
                }
                if (failures.Count == 1) throw failures[0];
                if (failures.Count > 1) throw new AggregateException("Telemetry batch failed.", failures);
            }
        }
        finally { flushGate.Release(); }
    }

    private async Task WorkerAsync()
    {
        var delay = options.FlushInterval;
        var backoff = options.RetryInitialBackoff;
        var retrying = false;
        while (!stop.IsCancellationRequested)
        {
            try
            {
                if (retrying) await Task.Delay(delay, stop.Token).ConfigureAwait(false);
                else await wake.WaitAsync(delay, stop.Token).ConfigureAwait(false);
                stop.Token.ThrowIfCancellationRequested();
                await FlushAsync(stop.Token).ConfigureAwait(false);
                retrying = false;
                delay = options.FlushInterval;
                backoff = options.RetryInitialBackoff;
            }
            catch (OperationCanceledException) when (stop.IsCancellationRequested) { return; }
            catch (Exception)
            {
                retrying = true;
                delay = backoff;
                backoff = TimeSpan.FromTicks(Math.Min(backoff.Ticks * 2, options.RetryMaxBackoff.Ticks));
            }
        }
    }

    /// <summary>Stops accepting events and flushes, stopping the worker even if delivery fails.</summary>
    public Task CloseAsync(CancellationToken cancellationToken = default)
    {
        lock (gate)
        {
            if (closeTask is not null) return closeTask;
            closing = true;
            stop.Cancel();
            closeTask = Task.Run(() => CloseCoreAsync(cancellationToken));
            return closeTask;
        }
    }

    private async Task CloseCoreAsync(CancellationToken cancellationToken)
    {
        try
        {
            await worker.ConfigureAwait(false);
            try { await FlushCoreAsync(cancellationToken).ConfigureAwait(false); }
            catch (Exception error) { Observe(error); throw; }
        }
        finally
        {
            lock (gate) disposed = true;
            http.Dispose();
        }
    }

    public void Dispose() => CloseAsync().GetAwaiter().GetResult();
    public ValueTask DisposeAsync() => new(CloseAsync());
}
