package appmagnifique

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func options(base string) Options {
	return Options{BaseURL: base, Project: "SDK / café?#", Secret: "test-project-secret-only",
		ClientID: " test-client ", ClientPublicKey: " PUBLIC\nKEY ", DistroID: " test-distro "}
}

func TestSecretOnlyRequest(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "POST" || r.URL.Path != "/prefix/v1/telemetry" ||
			r.Header.Get("Authorization") != "Bearer test-project-secret-only" {
			t.Errorf("unexpected secret-only request: %s %s", r.Method, r.URL.Path)
		}
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"id":42,"received_at":"2026-12-27T00:00:00Z"}`))
	}))
	defer server.Close()
	config := Options{BaseURL: server.URL + "/prefix/", Secret: "test-project-secret-only",
		ClientID: "test-client", ClientPublicKey: "PUBLIC\nKEY", DistroID: "test-distro", Transport: server.Client().Transport}
	client, err := NewClient(config)
	if err != nil {
		t.Fatal(err)
	}
	receipt, err := client.Emit(context.Background(), "event", map[string]any{}, time.Time{}, true)
	if err != nil || receipt.ID != 42 {
		t.Fatalf("unexpected receipt: %#v, %v", receipt, err)
	}
}

func TestRequestContract(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "POST" || r.URL.EscapedPath() != "/v1/projects/SDK%20%2F%20caf%C3%A9%3F%23/telemetry" {
			t.Errorf("unexpected request: %s %s", r.Method, r.URL.EscapedPath())
		}
		if r.Header.Get("Authorization") != "Bearer test-project-secret-only" {
			t.Error("missing authorization")
		}
		var event map[string]any
		if err := json.NewDecoder(r.Body).Decode(&event); err != nil {
			t.Error(err)
		}
		if event["type"] != "request.completed" || event["client_id"] != "test-client" ||
			event["client_public_key"] != "PUBLIC\nKEY" || event["distro_id"] != "test-distro" ||
			event["timestamp"] != "2026-12-27T00:00:00Z" {
			t.Errorf("unexpected event: %#v", event)
		}
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"id":42,"received_at":"2026-12-27T00:00:00Z"}`))
	}))
	defer server.Close()
	config := options(server.URL)
	config.Transport = server.Client().Transport
	client, err := NewClient(config)
	if err != nil {
		t.Fatal(err)
	}
	receipt, err := client.Emit(context.Background(), " request.completed ", map[string]any{"duration_ms": 42},
		time.Date(2026, 12, 27, 0, 0, 0, 0, time.UTC), true)
	if err != nil || receipt.ID != 42 {
		t.Fatalf("unexpected receipt: %#v, %v", receipt, err)
	}
}

func TestInvalidInput(t *testing.T) {
	for _, distroID := range []string{"", "   ", strings.Repeat("x", 257)} {
		config := options("https://telemetry.example")
		config.DistroID = distroID
		if _, err := NewClient(config); err == nil || !strings.Contains(err.Error(), "distro_id") {
			t.Error("invalid distro_id must fail locally with an explanation")
		}
	}
	for _, base := range []string{"http://localhost", "https://user:secret@example.com",
		"https://example.com?q=1", "https://example.com#x"} {
		if _, err := NewClient(options(base)); err == nil {
			t.Errorf("accepted invalid URL %s", base)
		}
	}
	client, _ := NewClient(options("https://telemetry.example"))
	dot := options("https://telemetry.example")
	dot.Project = ".."
	if _, err := NewClient(dot); err == nil {
		t.Error("accepted dot-only project name")
	}
	insecure := options("https://telemetry.example")
	insecure.Transport = &http.Transport{TLSClientConfig: &tls.Config{InsecureSkipVerify: true}}
	if _, err := NewClient(insecure); err == nil {
		t.Error("accepted transport with TLS verification disabled")
	}
	for _, payload := range []map[string]any{nil, {"value": math.NaN()}, {"value": make(chan int)},
		{"value": strings.Repeat("é", 256*1024)}} {
		if _, err := client.Emit(context.Background(), "event", payload, time.Time{}); err == nil {
			t.Error("accepted invalid payload")
		}
	}
	if _, err := client.Emit(context.Background(), "", map[string]any{}, time.Time{}); err == nil {
		t.Error("accepted empty event type")
	}
}

func TestStatusesNoRetryOrRedirect(t *testing.T) {
	for _, status := range []int{301, 302, 307, 400, 401, 403, 413, 500} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			var calls atomic.Int32
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				w.Header().Set("Location", "/redirect")
				w.WriteHeader(status)
				_, _ = w.Write([]byte("test-project-secret-only"))
			}))
			defer server.Close()
			config := options(server.URL)
			config.Transport = server.Client().Transport
			client, _ := NewClient(config)
			_, err := client.Emit(context.Background(), "event", map[string]any{}, time.Time{}, true)
			var api *APIError
			if !errors.As(err, &api) || api.Status != status || calls.Load() != 1 ||
				strings.Contains(err.Error(), config.Secret) {
				t.Fatalf("invalid status handling: %v, calls=%d", err, calls.Load())
			}
		})
	}
}

func TestTLSVerificationAndTimeout(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(100 * time.Millisecond)
		w.WriteHeader(http.StatusCreated)
	}))
	defer server.Close()
	config := options(server.URL)
	client, _ := NewClient(config)
	if _, err := client.Emit(context.Background(), "event", map[string]any{}, time.Time{}, true); !errors.Is(err, ErrTransport) {
		t.Fatalf("untrusted certificate was accepted: %v", err)
	}
	config.Transport = server.Client().Transport
	config.Timeout = 5 * time.Millisecond
	client, _ = NewClient(config)
	if _, err := client.Emit(context.Background(), "event", map[string]any{}, time.Time{}, true); !errors.Is(err, ErrTransport) {
		t.Fatalf("deadline was not enforced: %v", err)
	}
}

func TestInvalidReceipt(t *testing.T) {
	for _, body := range []string{"bad", "{}", `{"id":true,"received_at":"now"}`, strings.Repeat("x", 65537)} {
		server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(body))
		}))
		config := options(server.URL)
		config.Transport = server.Client().Transport
		client, _ := NewClient(config)
		if _, err := client.Emit(context.Background(), "event", map[string]any{}, time.Time{}, true); !errors.Is(err, ErrReceipt) {
			t.Errorf("invalid receipt accepted: %v", err)
		}
		server.Close()
	}
}
