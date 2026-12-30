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

type ClientState string

const (
	ClientAllowed  ClientState = "allowed"
	ClientBanned   ClientState = "banned"
	ClientNotFound ClientState = "not_found"
)

type ClientStatus struct {
	ClientID string      `json:"client_id"`
	Status   ClientState `json:"status"`
}

type APIError struct{ Status int }

func (e *APIError) Error() string {
	return fmt.Sprintf("telemetry request failed (HTTP %d)", e.Status)
}

var ErrTransport = errors.New("unable to send telemetry; the outcome may be unknown")
var ErrReceipt = errors.New("the server returned an invalid ingestion receipt")
var ErrClientStatus = errors.New("the server returned an invalid client status")

type Client struct {
	endpoint, secret, clientID, clientPublicKey string
	timeout                                     time.Duration
	http                                        *http.Client

	distroID       string
	batchEndpoint  string
	statusEndpoint string
	options        Options
	mu             sync.Mutex
	flushGate      chan struct{}
	pending        []queuedEvent
	closing        bool
	lastError      error
	wake           chan struct{}
	stop           chan struct{}
	done           chan struct{}
	closeDone      chan struct{}
	closeErr       error
	workerContext  context.Context
	cancelWorker   context.CancelFunc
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
		batchEndpoint:  strings.TrimRight(base.String(), "/") + "/v1/telemetry/batch",
		statusEndpoint: strings.TrimRight(base.String(), "/") + "/v1/clients/status",
		options:        options, wake: make(chan struct{}, 1), stop: make(chan struct{}), done: make(chan struct{}), closeDone: make(chan struct{}),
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

// CheckClientStatus checks the configured client ID, or one explicitly supplied ID.
func (c *Client) CheckClientStatus(ctx context.Context, clientID ...string) (ClientStatus, error) {
	if err := ctx.Err(); err != nil {
		return ClientStatus{}, err
	}
	if len(clientID) > 1 {
		return ClientStatus{}, errors.New("only one client ID is allowed")
	}
	c.mu.Lock()
	closed := c.closing
	c.mu.Unlock()
	if closed {
		return ClientStatus{}, ErrClosed
	}
	selected := c.clientID
	if len(clientID) == 1 {
		var err error
		selected, err = text(clientID[0], "client ID", 256)
		if err != nil {
			return ClientStatus{}, err
		}
	}
	endpoint := c.statusEndpoint + "?" + url.Values{"client_id": {selected}}.Encode()
	raw, status, err := c.request(ctx, http.MethodGet, endpoint, nil, 200, 403, 404)
	if errors.Is(err, ErrReceipt) {
		return ClientStatus{}, ErrClientStatus
	}
	if err != nil {
		return ClientStatus{}, err
	}
	var result ClientStatus
	expected := map[int]ClientState{200: ClientAllowed, 403: ClientBanned, 404: ClientNotFound}[status]
	if json.Unmarshal(raw, &result) != nil || result.ClientID != selected || result.Status != expected {
		return ClientStatus{}, ErrClientStatus
	}
	return result, nil
}

func (c *Client) send(ctx context.Context, endpoint string, body []byte, expected int) ([]byte, error) {
	raw, _, err := c.request(ctx, http.MethodPost, endpoint, body, expected)
	return raw, err
}

func (c *Client) request(ctx context.Context, method, endpoint string, body []byte, expected ...int) ([]byte, int, error) {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, method, endpoint, bytes.NewReader(body))
	if err != nil {
		return nil, 0, ErrTransport
	}
	request.Header.Set("Authorization", "Bearer "+c.secret)
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Accept", "application/json")
	request.Header.Set("User-Agent", "appmagnifique-go/0.4.0")
	response, err := c.http.Do(request)
	if err != nil {
		return nil, 0, ErrTransport
	}
	defer response.Body.Close()
	accepted := false
	for _, status := range expected {
		accepted = accepted || response.StatusCode == status
	}
	if !accepted {
		return nil, 0, &APIError{Status: response.StatusCode}
	}
	raw, err := io.ReadAll(io.LimitReader(response.Body, 65537))
	if err != nil {
		return nil, 0, ErrTransport
	}
	if len(raw) > 65536 {
		return nil, 0, ErrReceipt
	}
	return raw, response.StatusCode, nil
}
