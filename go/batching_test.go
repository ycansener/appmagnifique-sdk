package appmagnifique

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func batchClient(t *testing.T, server *httptest.Server, configure func(*Options)) *Client {
	t.Helper()
	config := options(server.URL)
	config.Transport = server.Client().Transport
	config.FlushInterval = time.Hour
	if configure != nil {
		configure(&config)
	}
	client, err := NewClient(config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close(context.Background()) })
	return client
}

func readBatch(t *testing.T, r *http.Request) []map[string]any {
	t.Helper()
	if r.URL.Path != "/v1/telemetry/batch" || r.Header.Get("Authorization") != "Bearer test-project-secret-only" {
		t.Errorf("invalid batch route/authorization: %s", r.URL.Path)
	}
	raw, err := io.ReadAll(r.Body)
	if err != nil || len(raw) > maxBodyBytes {
		t.Errorf("invalid batch size: %d, %v", len(raw), err)
	}
	var body struct {
		Events []map[string]any `json:"events"`
	}
	if err := json.Unmarshal(raw, &body); err != nil {
		t.Error(err)
	}
	if len(body.Events) < 1 || len(body.Events) > 100 {
		t.Error("invalid batch count")
	}
	return body.Events
}

func acceptBatch(w http.ResponseWriter, events []map[string]any) {
	results := make([]map[string]any, len(events))
	for i, event := range events {
		results[i] = map[string]any{"event_id": event["event_id"], "status": 201, "id": i + 1, "received_at": "now"}
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"results": results})
}

func TestBatchSnapshotAndFlush(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		events := readBatch(t, r)
		if len(events) != 2 || events[0]["payload"].(map[string]any)["nested"].(map[string]any)["value"] != "original" {
			t.Error("queued payload changed or count wrong")
		}
		for _, event := range events {
			if event["type"] != "event" || event["client_id"] != "test-client" ||
				event["distro_id"] != "test-distro" || event["client_public_key"] != "PUBLIC\nKEY" ||
				event["timestamp"] == "" || event["event_id"] == "" {
				t.Error("missing full event metadata")
			}
		}
		acceptBatch(w, events)
	}))
	defer server.Close()
	client := batchClient(t, server, nil)
	nested := map[string]any{"value": "original"}
	payload := map[string]any{"nested": nested}
	first, err := client.Emit(context.Background(), "event", payload, time.Time{})
	if err != nil || !first.Queued || first.EventID == "" || first.ID != 0 {
		t.Fatalf("bad queued ack: %+v %v", first, err)
	}
	nested["value"] = "changed"
	second, err := client.Emit(context.Background(), "event", map[string]any{}, time.Time{})
	if err != nil || first.EventID == second.EventID || calls.Load() != 0 {
		t.Fatal("default emit must not send")
	}
	if err := client.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	if client.Pending() != 0 || calls.Load() != 1 {
		t.Fatal("flush did not drain")
	}
}

func TestRetryPreservesIDsAndBadReceipts(t *testing.T) {
	for _, failure := range []string{"429", "500", "missing", "reordered", "bad-second", "wrong-status", "bad-json"} {
		t.Run(failure, func(t *testing.T) {
			var calls atomic.Int32
			var original []byte
			var originalMu sync.Mutex
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				raw, _ := io.ReadAll(r.Body)
				var body struct {
					Events []map[string]any `json:"events"`
				}
				_ = json.Unmarshal(raw, &body)
				if calls.Add(1) == 1 {
					originalMu.Lock()
					original = raw
					originalMu.Unlock()
					switch failure {
					case "429":
						w.WriteHeader(429)
					case "500":
						w.WriteHeader(500)
					case "missing":
						_, _ = w.Write([]byte(`{"results":[]}`))
					case "bad-json":
						_, _ = w.Write([]byte(`{"results":`))
					default:
						results := []map[string]any{
							{"event_id": body.Events[0]["event_id"], "status": 201, "id": 1, "received_at": "now"},
							{"event_id": body.Events[1]["event_id"], "status": 201, "id": 2, "received_at": "now"}}
						switch failure {
						case "reordered":
							results[0], results[1] = results[1], results[0]
						case "bad-second":
							results[1]["id"] = 0
						case "wrong-status":
							results[1]["status"] = 503
						}
						_ = json.NewEncoder(w).Encode(map[string]any{"results": results})
					}
					return
				}
				originalMu.Lock()
				same := string(raw) == string(original)
				originalMu.Unlock()
				if !same {
					t.Error("retry changed event IDs or payload")
				}
				acceptBatch(w, body.Events)
			}))
			defer server.Close()
			client := batchClient(t, server, nil)
			for i := 0; i < 2; i++ {
				if _, err := client.Emit(context.Background(), "event", map[string]any{}, time.Time{}); err != nil {
					t.Fatal(err)
				}
			}
			if err := client.Flush(context.Background()); err == nil {
				t.Fatal("failed batch accepted")
			}
			if client.Pending() != 2 || calls.Load() != 1 || client.LastError() == nil {
				t.Fatal("failure lost events or retried inside flush")
			}
			if err := client.Flush(context.Background()); err != nil {
				t.Fatal(err)
			}
			if client.Pending() != 0 {
				t.Fatal("retry did not drain")
			}
		})
	}
}

func TestPartialRejection(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		events := readBatch(t, r)
		results := []map[string]any{{"event_id": events[0]["event_id"], "status": 201, "id": 1, "received_at": "now"}}
		for i, status := range []int{400, 403, 409} {
			results = append(results, map[string]any{"event_id": events[i+1]["event_id"], "status": status, "error": "test-project-secret-only"})
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"results": results})
	}))
	defer server.Close()
	client := batchClient(t, server, nil)
	for i := 0; i < 4; i++ {
		_, _ = client.Emit(context.Background(), "event", map[string]any{}, time.Time{})
	}
	err := client.Flush(context.Background())
	var rejected *BatchError
	if !errors.As(err, &rejected) || client.Pending() != 0 || strings.Contains(err.Error(), client.secret) {
		t.Fatalf("invalid partial rejection: %v pending %d", err, client.Pending())
	}
}

func TestBoundAndByteSplitting(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		events := readBatch(t, r)
		if len(events) != 1 {
			t.Error("large events must be split")
		}
		acceptBatch(w, events)
	}))
	defer server.Close()
	client := batchClient(t, server, func(o *Options) { o.MaxPending = 2 })
	for i := 0; i < 2; i++ {
		if _, err := client.Emit(context.Background(), "event", map[string]any{"value": strings.Repeat("é", 70000)}, time.Time{}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := client.Emit(context.Background(), "event", map[string]any{}, time.Time{}); !errors.Is(err, ErrQueueFull) {
		t.Fatal(err)
	}
	if err := client.Flush(context.Background()); err != nil || calls.Load() != 2 {
		t.Fatalf("split failed: %v calls %d", err, calls.Load())
	}
	if _, err := client.Emit(context.Background(), "event", map[string]any{"value": strings.Repeat("x", maxBodyBytes)}, time.Time{}); err == nil {
		t.Fatal("oversize event accepted")
	}
}

func TestWorkerCountIntervalAndRetry(t *testing.T) {
	for _, mode := range []string{"count", "interval", "retry"} {
		t.Run(mode, func(t *testing.T) {
			delivered := make(chan struct{}, 1)
			var calls atomic.Int32
			var mu sync.Mutex
			var id string
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				events := readBatch(t, r)
				mu.Lock()
				if id == "" {
					id = events[0]["event_id"].(string)
				} else if id != events[0]["event_id"] {
					t.Error("background retry changed ID")
				}
				mu.Unlock()
				if calls.Add(1) == 1 && mode == "retry" {
					w.WriteHeader(503)
					return
				}
				acceptBatch(w, events)
				select {
				case delivered <- struct{}{}:
				default:
				}
			}))
			defer server.Close()
			client := batchClient(t, server, func(o *Options) {
				if mode == "count" {
					o.BatchSize = 2
				} else {
					o.FlushInterval = 20 * time.Millisecond
				}
				o.RetryInitialBackoff = 10 * time.Millisecond
				o.RetryMaxBackoff = 20 * time.Millisecond
			})
			_, _ = client.Emit(context.Background(), "event", map[string]any{}, time.Time{})
			if mode == "count" {
				_, _ = client.Emit(context.Background(), "event", map[string]any{}, time.Time{})
			}
			select {
			case <-delivered:
			case <-time.After(3 * time.Second):
				t.Fatal("worker did not deliver")
			}
			if err := client.Flush(context.Background()); err != nil {
				t.Fatal(err)
			}
			if client.Pending() != 0 {
				t.Fatal("worker did not drain")
			}
		})
	}
}

func outboxDirectory(t *testing.T) string {
	t.Helper()
	id, _ := newEventID()
	path := filepath.Join(".", "outbox-test-"+id)
	if err := os.Mkdir(path, 0700); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(path) })
	return path
}

func TestDiskRestartAndShutdown(t *testing.T) {
	dir := outboxDirectory(t)
	if err := os.WriteFile(filepath.Join(dir, "unrelated.txt"), []byte("keep"), 0600); err != nil {
		t.Fatal(err)
	}
	var fail atomic.Bool
	fail.Store(true)
	var savedID atomic.Value
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		events := readBatch(t, r)
		if events[0]["event_id"] != savedID.Load() {
			t.Error("disk replay changed ID")
		}
		if fail.Load() {
			w.WriteHeader(503)
			return
		}
		acceptBatch(w, events)
	}))
	defer server.Close()
	client := batchClient(t, server, func(o *Options) { o.OutboxDirectory = dir })
	receipt, err := client.Emit(context.Background(), "event", map[string]any{"value": "original"}, time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	savedID.Store(receipt.EventID)
	path := filepath.Join(dir, receipt.EventID+".json")
	raw, err := os.ReadFile(path)
	if err != nil || strings.Contains(string(raw), client.secret) {
		t.Fatal("queued ack did not persist credential-free record")
	}
	if err := client.Close(context.Background()); err == nil {
		t.Fatal("shutdown failure not surfaced")
	}
	if _, err := client.Emit(context.Background(), "event", map[string]any{}, time.Time{}); !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
	fail.Store(false)
	restarted := batchClient(t, server, func(o *Options) { o.OutboxDirectory = dir })
	if restarted.Pending() != 1 {
		t.Fatal("disk record not replayed")
	}
	if err := restarted.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatal("successful record not removed")
	}
	if _, err := os.Stat(filepath.Join(dir, "unrelated.txt")); err != nil {
		t.Fatal("unrelated file touched")
	}
}

func TestMalformedOutboxAndConfiguration(t *testing.T) {
	dir := outboxDirectory(t)
	id, _ := newEventID()
	path := filepath.Join(dir, id+".json")
	_ = os.WriteFile(path, []byte("{broken"), 0600)
	config := options("https://telemetry.example")
	config.OutboxDirectory = dir
	if _, err := NewClient(config); !errors.Is(err, ErrOutbox) {
		t.Fatal(err)
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatal("malformed record deleted")
	}
	for _, configure := range []func(*Options){
		func(o *Options) { o.BatchSize = 101 }, func(o *Options) { o.MaxPending = -1 },
		func(o *Options) { o.FlushInterval = -time.Second }, func(o *Options) { o.RetryMaxBackoff = 61 * time.Second },
	} {
		o := options("https://telemetry.example")
		configure(&o)
		if _, err := NewClient(o); err == nil {
			t.Fatal(fmt.Sprintf("accepted invalid options %+v", o))
		}
	}
}

func TestConcurrentEnqueueAndFlush(t *testing.T) {
	var mu sync.Mutex
	seen := make(map[string]bool)
	var active atomic.Int32
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if active.Add(1) != 1 {
			t.Error("concurrent batch requests")
		}
		defer active.Add(-1)
		events := readBatch(t, r)
		mu.Lock()
		for _, event := range events {
			id := event["event_id"].(string)
			if seen[id] {
				t.Error("event sent more than once")
			}
			seen[id] = true
		}
		mu.Unlock()
		acceptBatch(w, events)
	}))
	defer server.Close()
	client := batchClient(t, server, nil)
	var work sync.WaitGroup
	for i := 0; i < 200; i++ {
		work.Add(1)
		go func() {
			defer work.Done()
			ack, err := client.Emit(context.Background(), "event", map[string]any{}, time.Time{})
			if err != nil || !ack.Queued {
				t.Errorf("enqueue: %+v %v", ack, err)
			}
		}()
	}
	for i := 0; i < 3; i++ {
		work.Add(1)
		go func() {
			defer work.Done()
			if err := client.Flush(context.Background()); err != nil {
				t.Error(err)
			}
		}()
	}
	work.Wait()
	if err := client.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(seen) != 200 {
		t.Errorf("lost events: %d", len(seen))
	}
}

func TestOutboxCapacityAndPermanentDeletion(t *testing.T) {
	dir := outboxDirectory(t)
	var reject atomic.Bool
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		events := readBatch(t, r)
		if !reject.Load() {
			w.WriteHeader(503)
			return
		}
		results := make([]map[string]any, len(events))
		for i, event := range events {
			results[i] = map[string]any{"event_id": event["event_id"], "status": 409, "error": "conflict"}
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"results": results})
	}))
	defer server.Close()
	client := batchClient(t, server, func(o *Options) { o.OutboxDirectory = dir })
	for i := 0; i < 2; i++ {
		if _, err := client.Emit(context.Background(), "event", map[string]any{}, time.Time{}); err != nil {
			t.Fatal(err)
		}
	}
	if err := client.Close(context.Background()); err == nil {
		t.Fatal("failed shutdown must return error")
	}
	config := options(server.URL)
	config.OutboxDirectory, config.MaxPending = dir, 1
	if _, err := NewClient(config); !errors.Is(err, ErrQueueFull) {
		t.Fatal(err)
	}
	files, _ := filepath.Glob(filepath.Join(dir, "*.json"))
	if len(files) != 2 {
		t.Fatal("capacity failure removed records")
	}
	reject.Store(true)
	restarted := batchClient(t, server, func(o *Options) { o.OutboxDirectory = dir })
	var rejected *BatchError
	if err := restarted.Close(context.Background()); !errors.As(err, &rejected) {
		t.Fatal(err)
	}
	files, _ = filepath.Glob(filepath.Join(dir, "*.json"))
	if len(files) != 0 || restarted.Pending() != 0 {
		t.Fatal("permanent rejection did not delete records")
	}
}

func TestOutboxWriteFailureHasNoQueuedAck(t *testing.T) {
	dir := outboxDirectory(t)
	config := options("https://telemetry.example")
	config.OutboxDirectory = dir
	client, err := NewClient(config)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close(context.Background())
	if err := os.Remove(dir); err != nil {
		t.Fatal(err)
	}
	ack, err := client.Emit(context.Background(), "event", map[string]any{}, time.Time{})
	if !errors.Is(err, ErrOutbox) || ack.Queued || client.Pending() != 0 {
		t.Fatalf("write failure acknowledged: %+v %v", ack, err)
	}
}

func TestFlushWaitHonorsCancellation(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		events := readBatch(t, r)
		close(started)
		<-release
		acceptBatch(w, events)
	}))
	defer server.Close()
	client := batchClient(t, server, nil)
	_, _ = client.Emit(context.Background(), "event", map[string]any{}, time.Time{})
	done := make(chan error, 1)
	go func() { done <- client.Flush(context.Background()) }()
	<-started
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	err := client.Flush(ctx)
	close(release)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("blocked flush ignored cancellation: %v", err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestCloseCancelsInFlightWorkerThenFlushes(t *testing.T) {
	started := make(chan struct{})
	var calls atomic.Int32
	var id atomic.Value
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		events := readBatch(t, r)
		if calls.Add(1) == 1 {
			id.Store(events[0]["event_id"])
			close(started)
			<-r.Context().Done()
			return
		}
		if id.Load() != events[0]["event_id"] {
			t.Error("shutdown retry changed ID")
		}
		acceptBatch(w, events)
	}))
	defer server.Close()
	client := batchClient(t, server, func(o *Options) { o.FlushInterval = 10 * time.Millisecond })
	_, _ = client.Emit(context.Background(), "event", map[string]any{}, time.Time{})
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("worker did not start")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := client.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if client.Pending() != 0 || calls.Load() != 2 {
		t.Fatal("shutdown did not gracefully flush")
	}
}
