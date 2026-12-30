package appmagnifique

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net/http"
	"os"
	"testing"
	"time"
)

func TestIntegration(t *testing.T) {
	base := os.Getenv("APPMAGNIFIQUE_BASE_URL")
	if base == "" {
		t.Skip("Run through tests/integration.py to start the TLS fixture")
	}
	cert, err := os.ReadFile(os.Getenv("APPMAGNIFIQUE_CA_FILE"))
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(cert) {
		t.Fatal("invalid test certificate")
	}
	transport := &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}}
	defer transport.CloseIdleConnections()
	config := options(base)
	config.Project = ""
	config.Transport = transport
	client, err := NewClient(config)
	if err != nil {
		t.Fatal(err)
	}
	for id, expected := range map[string]ClientState{
		"sdk-unknown-client": ClientNotFound, "sdk-banned-client": ClientBanned,
	} {
		result, err := client.CheckClientStatus(context.Background(), id)
		if err != nil || result.Status != expected {
			t.Fatalf("unexpected client status: %#v, %v", result, err)
		}
	}
	receipt, err := client.Emit(context.Background(), "sdk.integration", map[string]any{"language": "go"}, time.Time{})
	if err != nil || !receipt.Queued || receipt.EventID == "" {
		t.Fatalf("enqueue failed: %v", err)
	}
	if err := client.Flush(context.Background()); err != nil {
		t.Fatalf("ingestion failed: %v", err)
	}
	if status, err := client.CheckClientStatus(context.Background()); err != nil || status.Status != ClientAllowed {
		t.Fatalf("known client must be allowed: %#v, %v", status, err)
	}
	if err := client.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	config.Secret = "wrong-project-secret-only"
	rejected, _ := NewClient(config)
	_, err = rejected.Emit(context.Background(), "sdk.integration", map[string]any{}, time.Time{}, true)
	var api *APIError
	if !errors.As(err, &api) || api.Status != 401 {
		t.Fatalf("wrong credential must return 401: %v", err)
	}
	if err := rejected.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
}
