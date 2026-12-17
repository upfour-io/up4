package main

import (
	"context"
	"errors"
	"io"
	"net/http"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

const testStreamEvent = `{"id":"evt-1","type":"incident.opened","created_at":"2026-11-19T12:00:00Z","client_id":null,"simulated":false,"data":{"incident_id":"inc-1","monitor_id":"mon-1","target_host":"example.test"}}`

func saveStreamTiming(t *testing.T) {
	oldSleep, oldRand, oldWatchdog := streamSleep, streamRand, streamWatchdogTimeout
	t.Cleanup(func() {
		streamSleep, streamRand, streamWatchdogTimeout = oldSleep, oldRand, oldWatchdog
	})
}

func TestListenReconnectsWithCursorAndAcks(t *testing.T) {
	saveStreamTiming(t)
	streamRand = func() float64 { return 0 }
	streamSleep = func(ctx context.Context, _ time.Duration) error { return nil }

	var connections atomic.Int32
	var lastID atomic.Value
	var acked atomic.Bool
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	api := testAPI(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/runner/acks":
			acked.Store(true)
			w.WriteHeader(http.StatusNoContent)
		case "/v1/runner/stream":
			if got := r.Header.Get("Last-Event-ID"); got != "" {
				lastID.Store(got)
			}
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			if f, ok := w.(http.Flusher); ok {
				f.Flush()
			}
			if connections.Add(1) == 1 {
				io.WriteString(w, "event: hello\ndata: {\"protocol\":1,\"connection_id\":\"c1\"}\n\n")
				io.WriteString(w, "event: event\nid: evt-1\ndata: "+testStreamEvent+"\n\n")
				if f, ok := w.(http.Flusher); ok {
					f.Flush()
				}
				return
			}
			cancel()
		}
	}))

	var handled atomic.Int32
	err := listen(ctx, api, nil, false, "", func(context.Context, delivery) error {
		handled.Add(1)
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("listen error = %v, want context cancellation", err)
	}
	if handled.Load() != 1 {
		t.Fatalf("handled %d events, want one", handled.Load())
	}
	if got, _ := lastID.Load().(string); got != "evt-1" {
		t.Fatalf("Last-Event-ID = %q, want evt-1", got)
	}
	if !acked.Load() {
		t.Fatal("the delivered event was not acknowledged")
	}
}

func TestListenAuthFailureIsTerminal(t *testing.T) {
	saveStreamTiming(t)
	streamSleep = func(ctx context.Context, _ time.Duration) error { return ctx.Err() }
	api := testAPI(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusUnauthorized)
		io.WriteString(w, `{"error":{"code":"unauthorized","message":"API key was revoked"}}`)
	}))
	err := listen(context.Background(), api, nil, false, "", nil)
	if exitCode(err) != 3 || !strings.Contains(err.Error(), "API key was revoked") {
		t.Fatalf("auth error = %v, exit %d", err, exitCode(err))
	}
}

func TestListenHonorsRetryAfterOnConnectionLimit(t *testing.T) {
	saveStreamTiming(t)
	streamRand = func() float64 { return 0 }
	var gotDelay time.Duration
	streamSleep = func(ctx context.Context, delay time.Duration) error {
		gotDelay = delay
		return context.Canceled
	}
	api := testAPI(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Retry-After", "3")
		w.WriteHeader(http.StatusTooManyRequests)
		io.WriteString(w, `{"error":{"code":"runner_connection_limit","message":"limit"}}`)
	}))
	err := listen(context.Background(), api, nil, false, "", nil)
	if !errors.Is(err, context.Canceled) || gotDelay != 3*time.Second {
		t.Fatalf("retry-after error=%v delay=%v", err, gotDelay)
	}
}

func TestProcessStreamGoodbye(t *testing.T) {
	for _, tc := range []struct {
		name       string
		data       string
		wantRetry  time.Duration
		wantReason string
	}{
		{name: "terminal", data: `{"reason":"key_revoked","retry":false,"message":"revoked"}`, wantReason: "revoked"},
		{name: "retry", data: `{"reason":"server_restart","retry":true,"retry_after_ms":1250}`, wantRetry: 1250 * time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			result := processStreamFrame(nil, sseFrame{Event: "goodbye", Data: tc.data}, &connectionState{})
			if tc.wantReason != "" {
				if result.err == nil || result.err.Error() != tc.wantReason {
					t.Fatalf("goodbye error = %v", result.err)
				}
				return
			}
			if result.retryAfter != tc.wantRetry || result.err != nil {
				t.Fatalf("goodbye retry = %#v", result)
			}
		})
	}
}

func TestProcessStreamRequiresProtocolAndConnectionID(t *testing.T) {
	for _, data := range []string{`{"connection_id":"c1"}`, `{"protocol":1}`} {
		result := processStreamFrame(nil, sseFrame{Event: "hello", Data: data}, &connectionState{})
		if result.err == nil {
			t.Fatalf("hello %s unexpectedly accepted", data)
		}
	}
}

func TestProcessStreamHelloAndSnapshot(t *testing.T) {
	state := &connectionState{}
	if result := processStreamFrame(nil, sseFrame{Event: "hello", Data: `{"protocol":1,"connection_id":"c1","buffer_seconds":600}`}, state); result.err != nil {
		t.Fatal(result.err)
	}
	if state.bufferWindow != 10*time.Minute || state.connectionID != "c1" || !state.established {
		t.Fatalf("hello state = %#v", state)
	}
	// A role frame from a server before R24 (E8) is an unknown frame now.
	if result := processStreamFrame(nil, sseFrame{Event: "role", Data: `{"assignments":[{"client_id":null,"role":"observing"}]}`}, state); result.err != nil || result.retryAfter != 0 {
		t.Fatalf("role frame = %#v", result)
	}
	if result := processStreamFrame(nil, sseFrame{Event: "snapshot", Data: `{"incidents":[{"id":"inc-1"}]}`}, state); result.err != nil {
		t.Fatal(result.err)
	}
}

// The server continues live after a gap: the events that follow are fresh and
// must run; only the lost range never arrives.
func TestConsumeStreamRunsLiveEventsAfterGap(t *testing.T) {
	api := testAPI(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	event := func(id string) string {
		return `{"id":"` + id + `","type":"incident.opened","created_at":"2026-11-19T12:00:00Z","data":{"monitor_id":"mon-1"}}`
	}
	body := strings.Join([]string{
		"event: hello\ndata: {\"protocol\":1,\"connection_id\":\"c1\"}\n\n",
		"event: gap\ndata: {\"last_event_id\":\"old\",\"reason\":\"buffer_exceeded\"}\n\n",
		"event: event\nid: evt-1\ndata: " + event("evt-1") + "\n\n",
		"event: event\nid: evt-2\ndata: " + event("evt-2") + "\n\n",
	}, "")
	dispatch := make(chan delivery, 4)
	cursorFile := filepath.Join(t.TempDir(), "cursor")
	cursor := streamCursor{file: cursorFile}
	result := consumeStream(context.Background(), api, nil, &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(body))}, &cursor, dispatch)
	if result.err != nil || !result.established {
		t.Fatalf("consume result = %#v", result)
	}
	first, second := <-dispatch, <-dispatch
	if first.Event.ID != "evt-1" || second.Event.ID != "evt-2" {
		t.Fatalf("deliveries after gap = %#v / %#v", first, second)
	}
	if cursor.id != "evt-2" {
		t.Fatalf("cursor = %q", cursor.id)
	}
	restarted := streamCursor{file: cursorFile}
	restarted.load()
	if restarted.id != "evt-2" {
		t.Fatalf("persisted cursor = %q", restarted.id)
	}
}

func TestConsumeStreamWatchdog(t *testing.T) {
	saveStreamTiming(t)
	streamWatchdogTimeout = 20 * time.Millisecond
	reader, writer := io.Pipe()
	resp := &http.Response{StatusCode: http.StatusOK, Body: reader}
	resultCh := make(chan streamResult, 1)
	go func() {
		resultCh <- consumeStream(context.Background(), nil, nil, resp, &streamCursor{}, make(chan delivery, 1))
	}()
	select {
	case result := <-resultCh:
		if result.err == nil || !strings.Contains(result.err.Error(), "idle timeout") {
			t.Fatalf("watchdog result = %#v", result)
		}
	case <-time.After(time.Second):
		t.Fatal("watchdog did not fire")
	}
	_ = writer.Close()
}

func TestStreamBackoffFullJitter(t *testing.T) {
	saveStreamTiming(t)
	streamRand = func() float64 { return 0.5 }
	if got := streamBackoff(0); got != 500*time.Millisecond {
		t.Fatalf("backoff 0 = %v", got)
	}
	if got := streamBackoff(7); got != 30*time.Second {
		t.Fatalf("backoff cap = %v", got)
	}
}

// Only a buffer overflow proves a loss. After an API restart in a quiet hour
// the last event is simply older than the replay window (Plan 116 S4).
func TestGapMessageClaimsALossOnlyForBufferExceeded(t *testing.T) {
	if got := gapMessage("buffer_exceeded"); !strings.Contains(got, "were lost") {
		t.Fatalf("buffer_exceeded = %q", got)
	}
	for _, reason := range []string{"unknown_last_event_id", ""} {
		if got := gapMessage(reason); strings.Contains(got, "were lost") || !strings.Contains(got, "cannot tell") {
			t.Fatalf("%q = %q", reason, got)
		}
	}
}
