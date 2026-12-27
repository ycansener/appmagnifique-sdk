# AppMagnifique C# SDK

.NET 8+, no runtime NuGet dependencies. From this folder:

```sh
dotnet run --project tests --configuration Release
dotnet pack src/AppMagnifique.Sdk --configuration Release --output dist
```

Add the generated `dist` directory as a local NuGet source and reference
`AppMagnifique.Sdk` version `0.3.1`, or use a `ProjectReference` during development.
This package is not yet published to NuGet.

```csharp
using AppMagnifique.Sdk;

using var client = new Client(new ClientOptions
{
    BaseUrl = Environment.GetEnvironmentVariable("APPMAGNIFIQUE_BASE_URL")!,
    Secret = Environment.GetEnvironmentVariable("APPMAGNIFIQUE_SECRET")!,
    ClientId = "my-service",
    ClientPublicKey = Environment.GetEnvironmentVariable("APPMAGNIFIQUE_CLIENT_PUBLIC_KEY")!,
    DistroId = Environment.GetEnvironmentVariable("APPMAGNIFIQUE_DISTRO_ID")!
});
try
{
    var receipt = await client.EmitAsync("request.completed",
        new Dictionary<string, object?> { ["duration_ms"] = 42, ["status"] = 200 });
    Console.WriteLine($"{receipt.Id}: {receipt.ReceivedAt}");
}
catch (ApiException error) { Console.Error.WriteLine($"Ingestion rejected: {error.StatusCode}"); }
catch (TransportException) { Console.Error.WriteLine("Outcome unknown; do not blindly retry."); }
```

The optional timestamp is a `DateTimeOffset`; the default is current UTC.
`ClientOptions.Timeout` defaults to 10 seconds. Supply a `CancellationToken` to
cancel calls. Reuse the client across calls and dispose it at shutdown.
Requests do not redirect or automatically retry.

No project ID or name is needed: the secret selects the project. Setting the
optional `ClientOptions.Project` retains the legacy project-specific endpoint.
`DistroId` is required, is trimmed, and must contain 1-256 characters.

An optional `HttpMessageHandler` supports custom certificate trust. The SDK owns
that handler, disables redirects for standard handlers, and keeps a per-call
deadline. Private CAs should use a verified certificate chain policy, never a
callback that accepts every certificate. The console test suite uses no test
framework dependencies and fails with a nonzero exit code.
