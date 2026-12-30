package appmagnifique

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func statusTestClient(t *testing.T, handler http.HandlerFunc) *Client {
	t.Helper()
	server := httptest.NewTLSServer(handler)
	t.Cleanup(server.Close)
	config := options(server.URL + "/prefix/")
	config.Transport = server.Client().Transport
	config.FlushInterval = time.Hour
	client, err := NewClient(config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := client.Close(context.Background()); err != nil {
			t.Error(err)
		}
	})
	return client
}

func TestClientStatusStatesAndQueue(t *testing.T) {
	for _, status := range []int{200, 403, 404} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			selected := "test-client"
			if status != 200 {
				selected = "user /?&%+#café"
			}
			state := map[int]ClientState{200: ClientAllowed, 403: ClientBanned, 404: ClientNotFound}[status]
			var gets atomic.Int32
			client := statusTestClient(t, func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPost {
					var body struct {
						Events []struct {
							EventID string `json:"event_id"`
						} `json:"events"`
					}
					if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
						t.Error(err)
					}
					results := []map[string]any{}
					for i, event := range body.Events {
						results = append(results, map[string]any{
							"event_id": event.EventID, "status": 201, "id": i + 1, "received_at": "now",
						})
					}
					_ = json.NewEncoder(w).Encode(map[string]any{"results": results})
					return
				}
				gets.Add(1)
				raw, _ := io.ReadAll(r.Body)
				if r.Method != http.MethodGet || r.URL.Path != "/prefix/v1/clients/status" ||
					r.URL.Query().Get("client_id") != selected || len(r.URL.Query()) != 1 ||
					r.Header.Get("Authorization") != "Bearer test-project-secret-only" || len(raw) != 0 {
					t.Errorf("unexpected status request: %s %s", r.Method, r.URL)
				}
				w.WriteHeader(status)
				_ = json.NewEncoder(w).Encode(ClientStatus{selected, state})
			})
			if _, err := client.Emit(context.Background(), "event", map[string]any{}, time.Time{}); err != nil {
				t.Fatal(err)
			}
			var ids []string
			if status != 200 {
				ids = []string{" " + selected + " "}
			}
			result, err := client.CheckClientStatus(context.Background(), ids...)
			if err != nil || result != (ClientStatus{selected, state}) {
				t.Fatalf("unexpected status: %#v, %v", result, err)
			}
			if client.Pending() != 1 || gets.Load() != 1 {
				t.Fatal("status checks must not flush or discard pending events")
			}
		})
	}
}

func TestClientStatusInvalidResponses(t *testing.T) {
	for i, test := range []struct {
		status int
		body   string
	}{
		{200, "bad"}, {200, "null"}, {200, "[]"}, {200, strings.Repeat("x", 65537)},
		{200, `{"client_id":"wrong","status":"allowed"}`},
		{403, `{"client_id":"test-client","status":"allowed"}`},
		{404, `{"error":"Not found."}`},
		{301, "secret"}, {307, "secret"}, {400, "secret"}, {401, "secret"}, {429, "secret"}, {500, "secret"},
	} {
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			var calls atomic.Int32
			client := statusTestClient(t, func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				w.Header().Set("Location", "https://example.invalid/")
				w.WriteHeader(test.status)
				_, _ = io.WriteString(w, test.body)
			})
			_, err := client.CheckClientStatus(context.Background())
			if test.status == 200 || test.status == 403 || test.status == 404 {
				if !errors.Is(err, ErrClientStatus) {
					t.Fatalf("expected invalid client status: %v", err)
				}
			} else {
				var api *APIError
				if !errors.As(err, &api) || api.Status != test.status || strings.Contains(err.Error(), "secret") {
					t.Fatalf("expected sanitized HTTP %d: %v", test.status, err)
				}
			}
			if calls.Load() != 1 {
				t.Fatal("status checks must not retry or follow redirects")
			}
		})
	}
}

func TestClientStatusValidationLifecycleAndDeadline(t *testing.T) {
	client := statusTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	})
	for _, ids := range [][]string{{""}, {" "}, {strings.Repeat("x", 257)}, {"a", "b"}} {
		if _, err := client.CheckClientStatus(context.Background(), ids...); err == nil {
			t.Fatal("expected invalid client ID")
		}
	}
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := client.CheckClientStatus(cancelled); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected cancelled context: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err := client.CheckClientStatus(ctx); !errors.Is(err, ErrTransport) {
		t.Fatalf("expected bounded transport failure: %v", err)
	}
	if err := client.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := client.CheckClientStatus(context.Background()); !errors.Is(err, ErrClosed) {
		t.Fatalf("expected closed client: %v", err)
	}
}
