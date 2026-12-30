using System.Net;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;

namespace AppMagnifique.Sdk;

public sealed class ClientOptions
{
    public required string BaseUrl { get; init; }
    public string? Project { get; init; }
    public required string Secret { get; init; }
    public required string ClientId { get; init; }
    public bool AllowClientIdOverrides { get; init; }
    public required string ClientPublicKey { get; init; }
    public required string DistroId { get; init; }
    public TimeSpan Timeout { get; init; } = TimeSpan.FromSeconds(10);
    public int MaxPending { get; init; } = 1000;
    public int BatchSize { get; init; } = 100;
    public TimeSpan FlushInterval { get; init; } = TimeSpan.FromSeconds(5);
    public TimeSpan RetryInitialBackoff { get; init; } = TimeSpan.FromSeconds(1);
    public TimeSpan RetryMaxBackoff { get; init; } = TimeSpan.FromSeconds(60);
    public string? OutboxDirectory { get; init; }
    public Action<Exception>? ErrorHandler { get; init; }
}

public sealed record Receipt(
    [property: JsonPropertyName("id")] long Id,
    [property: JsonPropertyName("received_at")] string ReceivedAt,
    [property: JsonPropertyName("event_id")] string? EventId = null,
    [property: JsonPropertyName("queued")] bool Queued = false);

public sealed class ApiException(int statusCode)
    : Exception($"Telemetry request failed (HTTP {statusCode}).")
{
    public int StatusCode { get; } = statusCode;
}

public sealed class TransportException(string message) : Exception(message);

public enum ClientState { Allowed, Banned, NotFound }

public sealed record ClientStatus(string ClientId, ClientState Status);

public sealed partial class Client : IDisposable, IAsyncDisposable
{
    private readonly HttpClient http;
    private readonly string secret;
    private readonly string clientId;
    private readonly string clientPublicKey;
    private readonly string distroId;
    private readonly TimeSpan timeout;
    private readonly Uri statusEndpoint;
    public Uri Endpoint { get; }

    // A supplied handler is owned by this client and must keep TLS verification enabled.
    public Client(ClientOptions options, HttpMessageHandler? handler = null)
    {
        if (!Uri.TryCreate(options.BaseUrl, UriKind.Absolute, out var url) ||
            url.Scheme != Uri.UriSchemeHttps || url.UserInfo.Length != 0 ||
            url.Query.Length != 0 || url.Fragment.Length != 0)
            throw new ArgumentException("BaseUrl must be HTTPS without credentials, query, or fragment.");
        var route = "/v1/telemetry";
        if (options.Project is not null)
        {
            var project = Text(options.Project, "Project", 100);
            if (project is "." or "..") throw new ArgumentException("Use the project ID for a dot-only project name.");
            if (project.Any(c => c < 32)) throw new ArgumentException("Project contains control characters.");
            route = "/v1/projects/" + Uri.EscapeDataString(project) + "/telemetry";
        }
        if (options.Secret is null || options.Secret.Length is < 16 or > 256 ||
            options.Secret.Any(c => c is < (char)33 or > (char)126))
            throw new ArgumentException("Secret must be 16-256 printable ASCII characters without spaces.");
        if (options.Timeout <= TimeSpan.Zero || options.Timeout.TotalMilliseconds > int.MaxValue)
            throw new ArgumentException("Timeout must be a positive finite timer duration.");
        ValidateBatchOptions(options);
        Endpoint = new Uri(url.AbsoluteUri.TrimEnd('/') + route);
        batchEndpoint = new Uri(url.AbsoluteUri.TrimEnd('/') + "/v1/telemetry/batch");
        statusEndpoint = new Uri(url.AbsoluteUri.TrimEnd('/') + "/v1/clients/status");
        this.options = options;
        secret = options.Secret;
        clientId = Text(options.ClientId, "ClientId", 256);
        clientPublicKey = Text(options.ClientPublicKey, "ClientPublicKey", 16384);
        distroId = Text(options.DistroId, "distro_id", 256);
        timeout = options.Timeout;
        if (handler is HttpClientHandler configured) configured.AllowAutoRedirect = false;
        if (handler is SocketsHttpHandler sockets) sockets.AllowAutoRedirect = false;
        http = new HttpClient(handler ?? new HttpClientHandler { AllowAutoRedirect = false })
        {
            Timeout = System.Threading.Timeout.InfiniteTimeSpan
        };
        try { LoadOutbox(); }
        catch { http.Dispose(); throw; }
        worker = Task.Run(WorkerAsync);
    }

    private static string Text(string value, string name, int limit)
    {
        if (value is null || value.Trim().EnumerateRunes().Count() < 1 ||
            value.Trim().EnumerateRunes().Count() > limit)
            throw new ArgumentException($"{name} must contain 1-{limit} characters.");
        return value.Trim();
    }

    public async Task<Receipt> EmitAsync(
        string eventType, IReadOnlyDictionary<string, object?> payload,
        DateTimeOffset? timestamp = null, CancellationToken cancellationToken = default,
        bool sendImmediately = false, string? clientId = null)
    {
        cancellationToken.ThrowIfCancellationRequested();
        lock (gate) { ObjectDisposedException.ThrowIf(closing, this); }
        eventType = Text(eventType, "EventType", 100);
        ArgumentNullException.ThrowIfNull(payload);
        if (clientId is not null && !options.AllowClientIdOverrides)
            throw new ArgumentException("Enable AllowClientIdOverrides to supply a per-event client ID.");
        var eventClientId = clientId is null ? this.clientId : Text(clientId, "ClientId", 256);
        var eventId = Guid.NewGuid().ToString("D");
        byte[] body;
        try
        {
            body = JsonSerializer.SerializeToUtf8Bytes(new
            {
                event_id = eventId,
                type = eventType,
                payload,
                client_id = eventClientId,
                client_public_key = clientPublicKey,
                distro_id = distroId,
                timestamp = (timestamp ?? DateTimeOffset.UtcNow).ToUniversalTime().ToString("O")
            });
        }
        catch (Exception error) when (error is JsonException or NotSupportedException or ArgumentException)
        {
            throw new ArgumentException("Payload must contain valid finite JSON values.");
        }
        if (body.Length > MaxBodyBytes || (!sendImmediately && body.Length + 13 > MaxBodyBytes))
            throw new ArgumentException("The event exceeds the 256 KiB request limit.");
        if (!sendImmediately) return Enqueue(new QueuedEvent(eventId, body));
        await flushGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            lock (gate) ObjectDisposedException.ThrowIf(closing, this);
            var raw = await SendAsync(Endpoint, body, HttpStatusCode.Created, cancellationToken).ConfigureAwait(false);
            Receipt? receipt;
            try { receipt = JsonSerializer.Deserialize<Receipt>(raw); }
            catch (JsonException) { throw InvalidReceipt(); }
            if (receipt is null || receipt.Id <= 0 || string.IsNullOrEmpty(receipt.ReceivedAt))
                throw InvalidReceipt();
            return receipt;
        }
        finally { flushGate.Release(); }
    }

    private static TransportException InvalidReceipt() => new("The server returned an invalid ingestion receipt.");

    public async Task<ClientStatus> CheckClientStatusAsync(string? clientId = null,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        lock (gate) ObjectDisposedException.ThrowIf(closing, this);
        var selected = clientId is null ? this.clientId : Text(clientId, "ClientId", 256);
        var endpoint = new Uri(statusEndpoint.AbsoluteUri + "?client_id=" + Uri.EscapeDataString(selected));
        var (status, body) = await SendRequestAsync(HttpMethod.Get, endpoint, null, cancellationToken,
            HttpStatusCode.OK, HttpStatusCode.Forbidden, HttpStatusCode.NotFound).ConfigureAwait(false);
        var state = status switch
        {
            HttpStatusCode.OK => ClientState.Allowed,
            HttpStatusCode.Forbidden => ClientState.Banned,
            _ => ClientState.NotFound
        };
        var wireState = state switch
        {
            ClientState.Allowed => "allowed",
            ClientState.Banned => "banned",
            _ => "not_found"
        };
        try
        {
            using var document = JsonDocument.Parse(body);
            var value = document.RootElement;
            if (value.ValueKind != JsonValueKind.Object ||
                !value.TryGetProperty("client_id", out var id) || id.ValueKind != JsonValueKind.String ||
                id.GetString() != selected ||
                !value.TryGetProperty("status", out var result) || result.ValueKind != JsonValueKind.String ||
                result.GetString() != wireState)
                throw new TransportException("The server returned an invalid client status.");
        }
        catch (JsonException)
        {
            throw new TransportException("The server returned an invalid client status.");
        }
        return new ClientStatus(selected, state);
    }

    private async Task<byte[]> SendAsync(Uri endpoint, byte[] body, HttpStatusCode expected,
        CancellationToken cancellationToken)
    {
        return (await SendRequestAsync(HttpMethod.Post, endpoint, body, cancellationToken, expected)
            .ConfigureAwait(false)).Body;
    }

    private async Task<(HttpStatusCode Status, byte[] Body)> SendRequestAsync(HttpMethod method,
        Uri endpoint, byte[]? body, CancellationToken cancellationToken, params HttpStatusCode[] expected)
    {
        using var request = new HttpRequestMessage(method, endpoint);
        request.Headers.Authorization = new("Bearer", secret);
        request.Headers.Accept.ParseAdd("application/json");
        request.Headers.UserAgent.ParseAdd("appmagnifique-csharp/0.4.0");
        if (body is not null)
        {
            request.Content = new ByteArrayContent(body);
            request.Content.Headers.ContentType = new("application/json");
        }
        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        deadline.CancelAfter(timeout);
        try
        {
            using var response = await http.SendAsync(request,
                HttpCompletionOption.ResponseHeadersRead, deadline.Token).ConfigureAwait(false);
            if (!expected.Contains(response.StatusCode))
                throw new ApiException((int)response.StatusCode);
            using var stream = await response.Content.ReadAsStreamAsync(deadline.Token).ConfigureAwait(false);
            using var buffer = new MemoryStream();
            var chunk = new byte[4096];
            int count;
            while ((count = await stream.ReadAsync(chunk, deadline.Token).ConfigureAwait(false)) != 0)
            {
                if (buffer.Length + count > 65536)
                    throw new TransportException("The server returned an invalid ingestion receipt.");
                buffer.Write(chunk, 0, count);
            }
            return (response.StatusCode, buffer.ToArray());
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw new OperationCanceledException(cancellationToken);
        }
        catch (Exception error) when (error is HttpRequestException or IOException or OperationCanceledException)
        {
            throw new TransportException("Unable to send telemetry; the outcome may be unknown.");
        }
    }
}
