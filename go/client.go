// Package appmagnifique sends telemetry to AppMagnifique over verified HTTPS.
package appmagnifique

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
)

type Options struct {
	BaseURL         string
	Project         string // Optional legacy project selector; omit for secret-only ingestion.
	Secret          string
	ClientID        string
	ClientPublicKey string
	DistroID        string
	Timeout         time.Duration
	// Transport allows custom trust roots. TLS verification must remain enabled.
	Transport           http.RoundTripper
	MaxPending          int
	BatchSize           int
	FlushInterval       time.Duration
	RetryInitialBackoff time.Duration
	RetryMaxBackoff     time.Duration
	OutboxDirectory     string
	ErrorHandler        func(error)
}

type Receipt struct {
	ID         int64  `json:"id"`
	ReceivedAt string `json:"received_at"`
	EventID    string `json:"event_id,omitempty"`
	Queued     bool   `json:"queued,omitempty"`
}

type APIError struct{ Status int }

func (e *APIError) Error() string {
	return fmt.Sprintf("telemetry request failed (HTTP %d)", e.Status)
}

var ErrTransport = errors.New("unable to send telemetry; the outcome may be unknown")
var ErrReceipt = errors.New("the server returned an invalid ingestion receipt")

type Client struct {
	endpoint, secret, clientID, clientPublicKey string
	timeout                                     time.Duration
	http                                        *http.Client

	distroID      string
	batchEndpoint string
	options       Options
	mu            sync.Mutex
	flushGate     chan struct{}
	pending       []queuedEvent
	closing       bool
	lastError     error
	wake          chan struct{}
	stop          chan struct{}
	done          chan struct{}
	closeDone     chan struct{}
	closeErr      error
	workerContext context.Context
	cancelWorker  context.CancelFunc
}

func text(value, name string, limit int) (string, error) {
	value = strings.TrimSpace(value)
	if !utf8.ValidString(value) || utf8.RuneCountInString(value) < 1 || utf8.RuneCountInString(value) > limit {
		return "", fmt.Errorf("%s must contain 1-%d characters", name, limit)
	}
	return value, nil
}

func NewClient(options Options) (*Client, error) {
	base, err := url.Parse(options.BaseURL)
	if err != nil || base.Scheme != "https" || base.Hostname() == "" || base.User != nil ||
		base.RawQuery != "" || base.Fragment != "" || base.ForceQuery {
		return nil, errors.New("base URL must be absolute HTTPS without credentials, query, or fragment")
	}
	route := "/v1/telemetry"
	if options.Project != "" {
		project, err := text(options.Project, "project", 100)
		if err != nil {
			return nil, err
		}
		if project == "." || project == ".." {
			return nil, errors.New("use the project ID for a dot-only project name")
		}
		for _, char := range project {
			if char < 32 {
				return nil, errors.New("project contains control characters")
			}
		}
		route = "/v1/projects/" + url.PathEscape(project) + "/telemetry"
	}
	if len(options.Secret) < 16 || len(options.Secret) > 256 {
		return nil, errors.New("secret must be 16-256 printable ASCII characters without spaces")
	}
	for _, char := range options.Secret {
		if char < 33 || char > 126 {
			return nil, errors.New("secret must be 16-256 printable ASCII characters without spaces")
		}
	}
	clientID, err := text(options.ClientID, "client ID", 256)
	if err != nil {
		return nil, err
	}
	key, err := text(options.ClientPublicKey, "client public key", 16384)
	if err != nil {
		return nil, err
	}
	distroID, err := text(options.DistroID, "distro_id", 256)
	if err != nil {
		return nil, err
	}
	timeout := options.Timeout
	if timeout == 0 {
		timeout = 10 * time.Second
	}
	if timeout < 0 {
		return nil, errors.New("timeout must be positive")
	}
	if transport, ok := options.Transport.(*http.Transport); ok && transport.TLSClientConfig != nil &&
		transport.TLSClientConfig.InsecureSkipVerify {
		return nil, errors.New("TLS certificate and hostname verification must remain enabled")
	}
	endpoint := strings.TrimRight(base.String(), "/") + route
	if err := batchingOptions(&options); err != nil {
		return nil, err
	}
	client := &Client{
		endpoint: endpoint, secret: options.Secret, clientID: clientID, clientPublicKey: key, distroID: distroID, timeout: timeout,
		batchEndpoint: strings.TrimRight(base.String(), "/") + "/v1/telemetry/batch",
		options:       options, wake: make(chan struct{}, 1), stop: make(chan struct{}), done: make(chan struct{}), closeDone: make(chan struct{}),
		flushGate: make(chan struct{}, 1),
		http: &http.Client{Transport: options.Transport, CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		}},
	}
	if err := client.loadOutbox(); err != nil {
		return nil, err
	}
	client.workerContext, client.cancelWorker = context.WithCancel(context.Background())
	go client.worker()
	return client, nil
}

// Emit queues an immutable event by default. Pass true to send immediately without retries.
func (c *Client) Emit(ctx context.Context, eventType string, payload map[string]any, timestamp time.Time, sendImmediately ...bool) (Receipt, error) {
	if len(sendImmediately) > 1 {
		return Receipt{}, errors.New("only one SendImmediately flag is allowed")
	}
	if err := ctx.Err(); err != nil {
		return Receipt{}, err
	}
	c.mu.Lock()
	closed := c.closing
	c.mu.Unlock()
	if closed {
		return Receipt{}, ErrClosed
	}
	eventType, err := text(eventType, "event type", 100)
	if err != nil {
		return Receipt{}, err
	}
	if payload == nil {
		return Receipt{}, errors.New("payload must be a JSON object")
	}
	if timestamp.IsZero() {
		timestamp = time.Now()
	}
	eventID, err := newEventID()
	if err != nil {
		return Receipt{}, err
	}
	body, err := json.Marshal(map[string]any{
		"event_id": eventID,
		"type":     eventType, "payload": payload, "client_id": c.clientID,
		"client_public_key": c.clientPublicKey, "timestamp": timestamp.UTC().Format(time.RFC3339Nano),
		"distro_id": c.distroID,
	})
	if err != nil {
		return Receipt{}, errors.New("payload must contain valid finite JSON values")
	}
	immediate := len(sendImmediately) == 1 && sendImmediately[0]
	if len(body) > maxBodyBytes || (!immediate && len(body)+13 > maxBodyBytes) {
		return Receipt{}, errors.New("the event exceeds the 256 KiB request limit")
	}
	if !immediate {
		return c.enqueue(queuedEvent{eventID, body})
	}
	select {
	case c.flushGate <- struct{}{}:
	case <-ctx.Done():
		return Receipt{}, ctx.Err()
	}
	defer func() { <-c.flushGate }()
	c.mu.Lock()
	closed = c.closing
	c.mu.Unlock()
	if closed {
		return Receipt{}, ErrClosed
	}
	raw, err := c.send(ctx, c.endpoint, body, http.StatusCreated)
	if err != nil {
		return Receipt{}, err
	}
	var receipt Receipt
	if json.Unmarshal(raw, &receipt) != nil || receipt.ID <= 0 || receipt.ReceivedAt == "" {
		return Receipt{}, ErrReceipt
	}
	return receipt, nil
}

func (c *Client) send(ctx context.Context, endpoint string, body []byte, expected int) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return nil, ErrTransport
	}
	request.Header.Set("Authorization", "Bearer "+c.secret)
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Accept", "application/json")
	request.Header.Set("User-Agent", "appmagnifique-go/0.4.0")
	response, err := c.http.Do(request)
	if err != nil {
		return nil, ErrTransport
	}
	defer response.Body.Close()
	if response.StatusCode != expected {
		return nil, &APIError{Status: response.StatusCode}
	}
	raw, err := io.ReadAll(io.LimitReader(response.Body, 65537))
	if err != nil {
		return nil, ErrTransport
	}
	if len(raw) > 65536 {
		return nil, ErrReceipt
	}
	return raw, nil
}
