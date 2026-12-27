# AppMagnifique Go SDK

Go 1.23+, standard library only. The module path is
`github.com/ycansener/appmagnifique-sdk/go`. Until release tags are published,
depend on a repository commit, or use a local `replace` directive.

```go
package main

import (
    "context"
    "log"
    "os"
    "time"
    appmagnifique "github.com/ycansener/appmagnifique-sdk/go"
)

func main() {
    client, err := appmagnifique.NewClient(appmagnifique.Options{
        BaseURL: os.Getenv("APPMAGNIFIQUE_BASE_URL"),
        Secret: os.Getenv("APPMAGNIFIQUE_SECRET"),
        ClientID: "my-service",
        ClientPublicKey: os.Getenv("APPMAGNIFIQUE_CLIENT_PUBLIC_KEY"),
        DistroID: os.Getenv("APPMAGNIFIQUE_DISTRO_ID"),
    })
    if err != nil { log.Fatal(err) }
    receipt, err := client.Emit(context.Background(), "request.completed",
        map[string]any{"duration_ms": 42, "status": 200}, time.Time{})
    if err != nil { log.Fatal(err) }
    log.Println(receipt.ID, receipt.ReceivedAt)
}
```

A zero `time.Time` uses the current UTC time. `Options.Timeout` defaults to 10
seconds; cancellation is also controlled by the supplied context. `APIError`
contains `Status`; `errors.Is(err, ErrTransport)` identifies ambiguous transport
failures. No redirects or automatic retries.

No project ID or name is needed: the secret selects the project. Setting
`Options.Project` retains the legacy project-specific endpoint.
`Options.DistroID` is required, is trimmed, and must contain 1-256 characters.

`Options.Transport` may provide custom CA roots through a verified
`http.Transport`. Never set `InsecureSkipVerify`. Keep the client's transport
alive while using it, and close custom idle connections when no longer needed.

From this folder:

```sh
go test -race ./...
go vet ./...
go build ./...
```

The workflow archives the module source; Go builds libraries rather than a
standalone SDK executable. See the repository README for integration tests.
