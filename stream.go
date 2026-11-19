package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync"
	"time"
)

const (
	streamAckPath        = "/v1/runner/acks"
	streamDispatchBuffer = 128
	streamMaxBackoff     = 60 * time.Second
)

// These variables are deliberately package variables so the CLI tests can
// replace sleeping and randomness without waiting for real reconnect delays.
var (
	streamSleep           = sleepWithContext
	streamRand            = rand.Float64
	streamWatchdogTimeout = 45 * time.Second
)

func sleepWithContext(ctx context.Context, delay time.Duration) error {
	if delay <= 0 {
		return nil
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func streamBackoff(attempt int) time.Duration {
	if attempt < 0 {
		attempt = 0
	}
	delay := time.Second
	for i := 0; i < attempt && delay < streamMaxBackoff; i++ {
		delay *= 2
	}
	if delay > streamMaxBackoff {
		delay = streamMaxBackoff
	}
	return time.Duration(streamRand() * float64(delay))
}

type roleState struct {
	mu          sync.RWMutex
	observed    bool
	assignments map[string]bool
}

func (r *roleState) beginConnection() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.assignments = nil
}

func (r *roleState) set(assignments map[string]bool) {
	r.mu.Lock()
	r.observed = true
	r.assignments = assignments
	r.mu.Unlock()
}

func (r *roleState) acting(clientID string) bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if !r.observed {
		return true
	}
	return r.assignments[clientID]
}

type helloFrame struct {
	Protocol         int    `json:"protocol"`
	ConnectionID     string `json:"connection_id"`
	ServerTimeMS     int64  `json:"server_time_ms"`
	KeepaliveSeconds int    `json:"keepalive_seconds"`
	BufferSeconds    int    `json:"buffer_seconds"`
}

type goodbyeFrame struct {
	Reason       string `json:"reason"`
	Retry        bool   `json:"retry"`
	RetryAfterMS int64  `json:"retry_after_ms"`
	Message      string `json:"message"`
}

type roleAssignment struct {
	ClientID *string `json:"client_id"`
	Role     string  `json:"role"`
}

type roleFrame struct {
	Assignments []roleAssignment `json:"assignments"`
}

type gapFrame struct {
	LastEventID string `json:"last_event_id"`
	Reason      string `json:"reason"`
	SinceMS     int64  `json:"since_ms"`
}

type snapshotFrame struct {
	AsOfMS    int64             `json:"as_of_ms"`
	Incidents []json.RawMessage `json:"incidents"`
}

type runnerAck struct {
	EventID      string `json:"event_id"`
	ReceivedAtMS int64  `json:"received_at_ms"`
}

type runnerAckRequest struct {
	ConnectionID string      `json:"connection_id"`
	Acks         []runnerAck `json:"acks"`
}

type streamReadResult struct {
	frame sseFrame
	err   error
}

type streamResult struct {
	retryAfter  time.Duration
	err         error
	established bool
}

type ackWork struct {
	connection string
	eventID    string
	receivedAt int64
}

// ackBatcher sends delivery acknowledgements next to the handler path. Acks
// only feed the server's delivery measurement, so a slow or failing ack never
// delays or blocks a handler. A short timer keeps a burst in one request.
type ackBatcher struct {
	api     *apiClient
	log     *logger
	ctx     context.Context
	cancel  context.CancelFunc
	queue   chan ackWork
	closing chan struct{}
	done    chan struct{}
}

func startAckBatcher(ctx context.Context, api *apiClient, log *logger) *ackBatcher {
	ackCtx, cancel := context.WithCancel(ctx)
	b := &ackBatcher{api: api, log: log, ctx: ackCtx, cancel: cancel, queue: make(chan ackWork, streamDispatchBuffer),
		closing: make(chan struct{}), done: make(chan struct{})}
	go b.run()
	return b
}

// enqueue never blocks the stream reader; a full queue drops the measurement.
func (b *ackBatcher) enqueue(work ackWork) {
	select {
	case b.queue <- work:
	default:
	}
}

// stop sends what is still queued, bounded by a short timeout, then ends.
func (b *ackBatcher) stop() {
	close(b.closing)
	<-b.done
	b.cancel()
}

func (b *ackBatcher) run() {
	defer close(b.done)
	timer := time.NewTimer(time.Hour)
	timer.Stop()
	defer timer.Stop()
	var batch []ackWork
	warned := false
	flush := func(ctx context.Context) {
		if len(batch) == 0 || b.api == nil {
			batch = batch[:0]
			return
		}
		request := runnerAckRequest{ConnectionID: batch[0].connection, Acks: make([]runnerAck, 0, len(batch))}
		for _, work := range batch {
			request.Acks = append(request.Acks, runnerAck{EventID: work.eventID, ReceivedAtMS: work.receivedAt})
		}
		batch = batch[:0]
		if err := b.api.json(ctx, http.MethodPost, streamAckPath, request, nil); err != nil && !warned && ctx.Err() == nil && b.log != nil {
			warned = true
			b.log.write("ack", "Delivery acknowledgement failed; handlers are not affected", map[string]any{"error": err.Error()})
		}
	}
	for {
		select {
		case <-b.ctx.Done():
			return
		case <-b.closing:
			for {
				select {
				case work := <-b.queue:
					batch = append(batch, work)
					continue
				default:
				}
				break
			}
			ctx, cancel := context.WithTimeout(b.ctx, 2*time.Second)
			flush(ctx)
			cancel()
			return
		case work := <-b.queue:
			batch = append(batch, work)
			if len(batch) == 1 {
				timer.Reset(10 * time.Millisecond)
			}
			if len(batch) >= 100 {
				timer.Stop()
				flush(b.ctx)
			}
		case <-timer.C:
			flush(b.ctx)
		}
	}
}

// listen owns one dispatch queue for the process. Handlers run in the queue's
// worker, so slow local commands cannot block SSE reads. The queue is bounded
// to keep an unhealthy handler fleet from growing memory without limit.
// cursorFile, when set, keeps the last event ID across restarts so a quick
// restart resumes within the server's replay window.
func listen(ctx context.Context, api *apiClient, log *logger, suspected bool, cursorFile string, handle func(context.Context, delivery) error) error {
	if api == nil {
		return failed(5, "runner stream client is unavailable")
	}
	if handle == nil {
		handle = func(context.Context, delivery) error { return nil }
	}
	dispatch := make(chan delivery, streamDispatchBuffer)
	workerCtx, cancelWorker := context.WithCancel(ctx)
	var worker sync.WaitGroup
	worker.Add(1)
	go func() {
		defer worker.Done()
		for item := range dispatch {
			if err := handle(workerCtx, item); err != nil && log != nil {
				log.write("handler_error", "handler failed", map[string]any{"error": err.Error()})
			}
		}
	}()
	defer func() {
		cancelWorker()
		close(dispatch)
		worker.Wait()
	}()

	roles := &roleState{}
	cursor := streamCursor{file: cursorFile}
	cursor.load()
	attempt := 0
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		resp, err := api.openStream(ctx, cursor.id, suspected)
		if err != nil {
			if terminal, message := terminalStreamError(err); terminal {
				return failed(3, "%s", message)
			}
			delay := streamBackoff(attempt)
			if wait := retryDelayFromError(err); wait > 0 {
				delay += wait
			}
			if log != nil {
				log.write("stream_reconnect", "stream connection failed; reconnecting", map[string]any{"delay_ms": delay.Milliseconds(), "error": err.Error()})
			}
			if err := streamSleep(ctx, delay); err != nil {
				return err
			}
			attempt++
			continue
		}

		roles.beginConnection()
		result := consumeStream(ctx, api, log, resp, &cursor, roles, dispatch)
		_ = resp.Body.Close()
		if result.established {
			attempt = 0
		}
		if result.err != nil {
			if errors.Is(result.err, context.Canceled) || errors.Is(result.err, context.DeadlineExceeded) {
				return result.err
			}
			if terminal, message := terminalStreamError(result.err); terminal {
				return failed(3, "%s", message)
			}
		}
		delay := result.retryAfter + streamBackoff(attempt)
		if log != nil {
			log.write("stream_reconnect", "stream closed; reconnecting", map[string]any{"delay_ms": delay.Milliseconds()})
		}
		if err := streamSleep(ctx, delay); err != nil {
			return err
		}
		if result.retryAfter == 0 {
			attempt++
		}
	}
}

// streamCursor is the Last-Event-ID the CLI resumes from. Saving it is best
// effort: without it a restart only loses replay, never correctness, since
// handler admissions are deduplicated by event ID on disk.
type streamCursor struct {
	file string
	id   string
}

func (c *streamCursor) load() {
	if c.file == "" {
		return
	}
	if b, err := os.ReadFile(c.file); err == nil {
		if id := strings.TrimSpace(string(b)); id != "" && len(id) <= 128 && printable(id) {
			c.id = id
		}
	}
}

func (c *streamCursor) advance(id string) {
	if id == "" || id == c.id {
		return
	}
	c.id = id
	if c.file != "" {
		_ = writePrivate(c.file, []byte(id+"\n"), true)
	}
}

func consumeStream(ctx context.Context, api *apiClient, log *logger, resp *http.Response, cursor *streamCursor, roles *roleState, dispatch chan<- delivery) streamResult {
	if resp == nil || resp.Body == nil {
		return streamResult{err: io.ErrUnexpectedEOF}
	}
	activity := make(chan struct{}, 8)
	reads := make(chan streamReadResult, 1)
	stopReader := make(chan struct{})
	go func() {
		parser := newSSEParser(activityReader{reader: resp.Body, activity: activity})
		for {
			frame, err := parser.next()
			select {
			case reads <- streamReadResult{frame: frame, err: err}:
			case <-stopReader:
				return
			}
			if err != nil {
				return
			}
		}
	}()
	defer close(stopReader)

	timer := time.NewTimer(streamWatchdogTimeout)
	defer timer.Stop()
	state := connectionState{}
	var acks *ackBatcher
	defer func() {
		if acks != nil {
			acks.stop()
		}
	}()
	for {
		select {
		case <-ctx.Done():
			return streamResult{err: ctx.Err(), established: state.established}
		case <-activity:
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer.Reset(streamWatchdogTimeout)
		case read := <-reads:
			if read.err != nil {
				if errors.Is(read.err, io.EOF) {
					return streamResult{established: state.established}
				}
				return streamResult{err: read.err, established: state.established}
			}
			frame := read.frame
			if frame.Event != "event" {
				result := processStreamFrame(log, frame, roles, &state)
				if result.err != nil || result.retryAfter > 0 {
					result.established = state.established
					return result
				}
				if state.established && acks == nil {
					acks = startAckBatcher(ctx, api, log)
				}
				continue
			}
			receivedAt := time.Now().UTC()
			ev, err := parseEvent(json.RawMessage(frame.Data))
			if err == nil && ev.ID == "" {
				ev.ID = frame.ID
			}
			if err != nil {
				if log != nil {
					log.write("stream_event_error", "invalid event frame; skipping", map[string]any{"error": err.Error(), "event_id": frame.ID})
				}
				continue
			}
			if log != nil {
				log.write("event", "Received "+ev.Type, map[string]any{"event_id": ev.ID, "simulated": ev.Simulated})
			}
			// Ack first, then hand over: the ack request runs next to the
			// handler and never holds it back.
			if acks != nil && ev.ID != "" {
				acks.enqueue(ackWork{connection: state.connectionID, eventID: ev.ID, receivedAt: receivedAt.UnixMilli()})
			}
			item := delivery{
				Event:        ev,
				Received:     receivedAt,
				BufferWindow: state.bufferWindow,
				Acting:       func() bool { return roles.acting(ev.ClientID) },
			}
			select {
			case dispatch <- item:
			case <-ctx.Done():
				return streamResult{err: ctx.Err(), established: state.established}
			}
			if frame.ID != "" && cursorEligible(ev) {
				cursor.advance(frame.ID)
			}
		case <-timer.C:
			if log != nil {
				log.write("stream_timeout", "stream had no bytes for 45 seconds; reconnecting", nil)
			}
			return streamResult{err: errors.New("runner stream idle timeout"), established: state.established}
		}
	}
}

func cursorEligible(ev event) bool {
	if ev.Simulated {
		return false
	}
	switch ev.Type {
	case "monitor.suspected", "monitor.suspicion_cleared":
		return false
	default:
		return true
	}
}

// connectionState is what one stream connection learned from its frames.
type connectionState struct {
	established  bool
	connectionID string
	bufferWindow time.Duration
}

func processStreamFrame(log *logger, frame sseFrame, roles *roleState, state *connectionState) streamResult {
	switch frame.Event {
	case "hello":
		var hello helloFrame
		if err := json.Unmarshal([]byte(frame.Data), &hello); err != nil {
			return streamResult{err: fmt.Errorf("invalid hello frame: %w", err)}
		}
		if hello.Protocol != 1 {
			return streamResult{err: fmt.Errorf("unsupported runner stream protocol %d", hello.Protocol)}
		}
		if strings.TrimSpace(hello.ConnectionID) == "" {
			return streamResult{err: errors.New("runner stream hello has no connection_id")}
		}
		state.established = true
		state.connectionID = hello.ConnectionID
		if hello.BufferSeconds > 0 {
			state.bufferWindow = time.Duration(hello.BufferSeconds) * time.Second
		}
		if log != nil {
			log.write("connected", "Connected to up4", map[string]any{"connection_id": hello.ConnectionID})
		}
		return streamResult{}
	case "role":
		var role roleFrame
		if err := json.Unmarshal([]byte(frame.Data), &role); err != nil {
			return streamResult{err: fmt.Errorf("invalid role frame: %w", err)}
		}
		assignments := make(map[string]bool, len(role.Assignments))
		for _, assignment := range role.Assignments {
			clientID := ""
			if assignment.ClientID != nil {
				clientID = *assignment.ClientID
			}
			assignments[clientID] = strings.EqualFold(assignment.Role, "acting")
		}
		roles.set(assignments)
		if log != nil {
			acting, observing := []string{}, []string{}
			for clientID, act := range assignments {
				scope := clientID
				if scope == "" {
					scope = "company"
				}
				if act {
					acting = append(acting, scope)
				} else {
					observing = append(observing, scope)
				}
			}
			slices.Sort(acting)
			slices.Sort(observing)
			message := "Role: acting runs handlers, observing only receives"
			if len(acting) == 0 {
				message = "Role: observing everywhere; only notify handlers run here"
			}
			log.write("role", message, map[string]any{"acting": acting, "observing": observing})
		}
		return streamResult{}
	case "snapshot":
		var snapshot snapshotFrame
		if err := json.Unmarshal([]byte(frame.Data), &snapshot); err != nil {
			return streamResult{err: fmt.Errorf("invalid snapshot frame: %w", err)}
		}
		if log != nil {
			log.write("snapshot", "Open incidents at connect; no handlers run for them", map[string]any{"incidents": len(snapshot.Incidents)})
		}
		return streamResult{}
	case "gap":
		var gap gapFrame
		if err := json.Unmarshal([]byte(frame.Data), &gap); err != nil {
			return streamResult{err: fmt.Errorf("invalid gap frame: %w", err)}
		}
		// The server continues live after a gap; what fell into it never
		// arrives, so no handler ran for it.
		if log != nil {
			since := ""
			if gap.SinceMS > 0 {
				since = timestamp(time.UnixMilli(gap.SinceMS))
			}
			log.write("gap", "Events after the last received one were lost; no handler ran for them", map[string]any{"last_event_id": gap.LastEventID, "reason": gap.Reason, "replay_window_since": since})
		}
		return streamResult{}
	case "goodbye":
		var goodbye goodbyeFrame
		if err := json.Unmarshal([]byte(frame.Data), &goodbye); err != nil {
			return streamResult{err: fmt.Errorf("invalid goodbye frame: %w", err)}
		}
		message := goodbye.Message
		if message == "" {
			message = goodbye.Reason
		}
		if log != nil {
			log.write("goodbye", "up4 closed the stream: "+message, map[string]any{"reason": goodbye.Reason, "retry": goodbye.Retry})
		}
		if !goodbye.Retry {
			return streamResult{err: &streamTerminalError{message: message}}
		}
		return streamResult{retryAfter: time.Duration(goodbye.RetryAfterMS) * time.Millisecond}
	default:
		// Unknown event names are additive protocol frames. Keep reading so a
		// new server frame cannot take the process down.
		return streamResult{}
	}
}

type streamTerminalError struct{ message string }

func (e *streamTerminalError) Error() string {
	if e == nil || e.message == "" {
		return "runner stream closed by server"
	}
	return e.message
}

func terminalStreamError(err error) (bool, string) {
	if err == nil {
		return false, ""
	}
	var terminal *streamTerminalError
	if errors.As(err, &terminal) {
		return true, terminal.Error()
	}
	var apiErr *apiError
	if errors.As(err, &apiErr) && apiErr != nil && (apiErr.Status == http.StatusUnauthorized || apiErr.Status == http.StatusForbidden) {
		message := apiErr.Message
		if message == "" {
			message = apiErr.Code
		}
		if message == "" {
			message = "runner stream authentication was rejected"
		}
		return true, message
	}
	var local *cliError
	if errors.As(err, &local) && local != nil && local.code == 3 {
		return true, local.Error()
	}
	return false, ""
}

func retryDelayFromError(err error) time.Duration {
	var apiErr *apiError
	if errors.As(err, &apiErr) && apiErr != nil {
		if apiErr.RetryAfter > 0 {
			return apiErr.RetryAfter
		}
	}
	return 0
}
