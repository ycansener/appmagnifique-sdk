package appmagnifique

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"time"
)

const Version = "0.4.0"
const maxBodyBytes = 256 * 1024

var ErrQueueFull = errors.New("telemetry pending queue is full")
var ErrClosed = errors.New("telemetry client is closed")
var ErrOutbox = errors.New("unable to read or update telemetry outbox")
var eventFile = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}\.json$`)

type queuedEvent struct {
	id   string
	body json.RawMessage
}

// BatchError identifies a permanently rejected event without exposing server error text.
type BatchError struct {
	EventID string
	Status  int
}

func (e *BatchError) Error() string {
	return fmt.Sprintf("telemetry event %s rejected (HTTP %d)", e.EventID, e.Status)
}

func batchingOptions(o *Options) error {
	if o.MaxPending == 0 {
		o.MaxPending = 1000
	}
	if o.BatchSize == 0 {
		o.BatchSize = 100
	}
	if o.FlushInterval == 0 {
		o.FlushInterval = 5 * time.Second
	}
	if o.RetryInitialBackoff == 0 {
		o.RetryInitialBackoff = time.Second
	}
	if o.RetryMaxBackoff == 0 {
		o.RetryMaxBackoff = 60 * time.Second
	}
	if o.MaxPending < 1 || o.BatchSize < 1 || o.BatchSize > 100 || o.FlushInterval <= 0 ||
		o.RetryInitialBackoff <= 0 || o.RetryMaxBackoff < o.RetryInitialBackoff || o.RetryMaxBackoff > 60*time.Second {
		return errors.New("invalid queue, batch, interval, or retry configuration")
	}
	return nil
}

func newEventID() (string, error) {
	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		return "", errors.New("unable to generate event ID")
	}
	id[6] = (id[6] & 15) | 64
	id[8] = (id[8] & 63) | 128
	return fmt.Sprintf("%x-%x-%x-%x-%x", id[:4], id[4:6], id[6:8], id[8:10], id[10:]), nil
}

func (c *Client) loadOutbox() error {
	if c.options.OutboxDirectory == "" {
		return nil
	}
	if err := os.MkdirAll(c.options.OutboxDirectory, 0700); err != nil {
		return ErrOutbox
	}
	files, err := os.ReadDir(c.options.OutboxDirectory)
	if err != nil {
		return ErrOutbox
	}
	for _, file := range files {
		if !eventFile.MatchString(file.Name()) {
			continue
		}
		if file.IsDir() || file.Type()&os.ModeSymlink != 0 {
			return ErrOutbox
		}
		info, err := file.Info()
		if err != nil || info.Size()+13 > maxBodyBytes {
			return ErrOutbox
		}
		body, err := os.ReadFile(filepath.Join(c.options.OutboxDirectory, file.Name()))
		if err != nil || len(body)+13 > maxBodyBytes {
			return ErrOutbox
		}
		var event struct {
			EventID         string         `json:"event_id"`
			Type            string         `json:"type"`
			Payload         map[string]any `json:"payload"`
			ClientID        string         `json:"client_id"`
			ClientPublicKey string         `json:"client_public_key"`
			DistroID        string         `json:"distro_id"`
			Timestamp       string         `json:"timestamp"`
		}
		if json.Unmarshal(body, &event) != nil || event.EventID+".json" != file.Name() ||
			event.Payload == nil || event.ClientID != c.clientID || event.ClientPublicKey != c.clientPublicKey ||
			event.DistroID != c.distroID {
			return ErrOutbox
		}
		if _, err := text(event.Type, "event type", 100); err != nil {
			return ErrOutbox
		}
		if _, err := time.Parse(time.RFC3339Nano, event.Timestamp); err != nil {
			return ErrOutbox
		}
		if len(c.pending) >= c.options.MaxPending {
			return ErrQueueFull
		}
		c.pending = append(c.pending, queuedEvent{event.EventID, body})
	}
	return nil
}

func (c *Client) enqueue(event queuedEvent) (Receipt, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closing {
		return Receipt{}, ErrClosed
	}
	if len(c.pending) >= c.options.MaxPending {
		return Receipt{}, ErrQueueFull
	}
	if c.options.OutboxDirectory != "" {
		path := filepath.Join(c.options.OutboxDirectory, event.id+".json")
		// Only this event's staging file is touched; rename publishes the complete record.
		stage := path + ".pending"
		file, err := os.OpenFile(stage, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
		if err != nil {
			return Receipt{}, ErrOutbox
		}
		_, writeErr := file.Write(event.body)
		syncErr := file.Sync()
		closeErr := file.Close()
		if writeErr != nil || syncErr != nil || closeErr != nil {
			_ = os.Remove(stage)
			return Receipt{}, ErrOutbox
		}
		if err := os.Rename(stage, path); err != nil {
			_ = os.Remove(stage)
			return Receipt{}, ErrOutbox
		}
	}
	c.pending = append(c.pending, event)
	if len(c.pending) >= c.options.BatchSize {
		select {
		case c.wake <- struct{}{}:
		default:
		}
	}
	return Receipt{EventID: event.id, Queued: true}, nil
}

func (c *Client) Pending() int     { c.mu.Lock(); defer c.mu.Unlock(); return len(c.pending) }
func (c *Client) LastError() error { c.mu.Lock(); defer c.mu.Unlock(); return c.lastError }

func (c *Client) observe(err error) {
	if err == nil {
		return
	}
	c.mu.Lock()
	c.lastError = err
	c.mu.Unlock()
	if c.options.ErrorHandler != nil {
		go c.options.ErrorHandler(err)
	}
}

// Flush makes one attempt per batch, draining until empty or the first failed batch.
// Retryable failures preserve the original serialized events and IDs.
func (c *Client) Flush(ctx context.Context) error {
	err := c.flush(ctx)
	c.observe(err)
	return err
}

func (c *Client) flush(ctx context.Context) error {
	select {
	case c.flushGate <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	defer func() { <-c.flushGate }()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		c.mu.Lock()
		var batch []queuedEvent
		body := bytes.NewBufferString(`{"events":[`)
		for _, event := range c.pending {
			extra := len(event.body)
			if len(batch) > 0 {
				extra++
			}
			if len(batch) == c.options.BatchSize || body.Len()+extra+2 > maxBodyBytes {
				break
			}
			if len(batch) > 0 {
				body.WriteByte(',')
			}
			body.Write(event.body)
			batch = append(batch, event)
		}
		c.mu.Unlock()
		if len(batch) == 0 {
			return nil
		}
		body.WriteString(`]}`)
		raw, err := c.send(ctx, c.batchEndpoint, body.Bytes(), 200)
		if err != nil {
			return err
		}
		var response struct {
			Results []struct {
				EventID    string `json:"event_id"`
				Status     int    `json:"status"`
				ID         int64  `json:"id"`
				ReceivedAt string `json:"received_at"`
				Error      string `json:"error"`
			} `json:"results"`
		}
		if json.Unmarshal(raw, &response) != nil || len(response.Results) != len(batch) {
			return ErrReceipt
		}
		for i, result := range response.Results {
			if result.EventID != batch[i].id {
				return ErrReceipt
			}
			switch result.Status {
			case 201:
				if result.ID <= 0 || result.ReceivedAt == "" {
					return ErrReceipt
				}
			case 400, 403, 409:
				if result.Error == "" {
					return ErrReceipt
				}
			default:
				return ErrReceipt
			}
		}
		var failures []error
		c.mu.Lock()
		for _, result := range response.Results {
			if c.options.OutboxDirectory != "" {
				if err := os.Remove(filepath.Join(c.options.OutboxDirectory, result.EventID+".json")); err != nil {
					failures = append(failures, ErrOutbox)
					continue
				}
			}
			for i, event := range c.pending {
				if event.id == result.EventID {
					copy(c.pending[i:], c.pending[i+1:])
					c.pending[len(c.pending)-1] = queuedEvent{}
					c.pending = c.pending[:len(c.pending)-1]
					break
				}
			}
			if result.Status != 201 {
				failures = append(failures, &BatchError{result.EventID, result.Status})
			}
		}
		c.mu.Unlock()
		if len(failures) > 0 {
			return errors.Join(failures...)
		}
	}
}

func (c *Client) worker() {
	defer close(c.done)
	delay := c.options.FlushInterval
	backoff := c.options.RetryInitialBackoff
	retrying := false
	for {
		timer := time.NewTimer(delay)
	wait:
		for {
			select {
			case <-c.stop:
				timer.Stop()
				return
			case <-timer.C:
				break wait
			case <-c.wake:
				if !retrying {
					timer.Stop()
					break wait
				}
			}
		}
		select {
		case <-c.stop:
			return
		default:
		}
		err := c.Flush(c.workerContext)
		if err != nil {
			retrying = true
			delay = backoff
			if backoff >= c.options.RetryMaxBackoff/2 {
				backoff = c.options.RetryMaxBackoff
			} else {
				backoff *= 2
			}
		} else {
			retrying = false
			delay = c.options.FlushInterval
			backoff = c.options.RetryInitialBackoff
		}
	}
}

// Close rejects new events, waits for the worker, and gracefully flushes once.
// It stops the worker even when delivery fails; disk records remain replayable.
func (c *Client) Close(ctx context.Context) error {
	c.mu.Lock()
	if c.closing {
		c.mu.Unlock()
		select {
		case <-c.closeDone:
			return c.closeErr
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	c.closing = true
	close(c.stop)
	c.cancelWorker()
	c.mu.Unlock()
	<-c.done
	err := c.Flush(ctx)
	c.mu.Lock()
	c.closeErr = err
	close(c.closeDone)
	c.mu.Unlock()
	return err
}
