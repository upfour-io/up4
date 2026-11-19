package main

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestReportableNeedsARealIncident(t *testing.T) {
	for _, c := range []struct {
		name string
		ev   event
		want bool
	}{
		{"incident event", event{IncidentID: "i"}, true},
		{"monitor event without incident", event{MonitorID: "m"}, false},
		{"simulated test event", event{IncidentID: "i", Simulated: true}, false},
	} {
		if got := reportable(delivery{Event: c.ev}); got != c.want {
			t.Errorf("%s: reportable = %t, want %t", c.name, got, c.want)
		}
	}
}

// reportEngine runs the report sender against a fake API.
func reportEngine(t *testing.T, h http.HandlerFunc) *engine {
	t.Helper()
	e, err := newEngine(testAPI(t, h), config{}, t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	return e
}

func testReport(event string) reportJob {
	return reportJob{ctx: context.Background(), report: runReport{RunnerID: "b82be747-6be0-4387-97eb-49cf9f7a873a", RunnerName: "test-runner",
		Host: "nas.local", EventID: event, IncidentID: "inc-1", Handler: "restart", Kind: "exec", Stage: "skipped", SkipReason: "cooldown"}}
}

func created(w http.ResponseWriter) {
	w.WriteHeader(http.StatusCreated)
	io.WriteString(w, `{"data":{"id":"run-1"}}`)
}

// R27: a rate-limited report is sent again after Retry-After.
func TestReportRetriesAfterRateLimit(t *testing.T) {
	saved := reportRetryMinimum
	reportRetryMinimum = 10 * time.Millisecond
	t.Cleanup(func() { reportRetryMinimum = saved })
	var calls atomic.Int32
	e := reportEngine(t, func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) <= 2 {
			w.Header().Set("Retry-After", "0")
			w.WriteHeader(http.StatusTooManyRequests)
			io.WriteString(w, `{"error":{"code":"rate_limit_exceeded","message":"Rate limit exceeded"}}`)
			return
		}
		created(w)
	})
	e.queueReport(testReport("evt-1"))
	deadline := time.Now().Add(5 * time.Second)
	for calls.Load() < 3 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	e.wait()
	if got := calls.Load(); got != 3 {
		t.Fatalf("report sent %d times, want 3 (two rate limits, one success)", got)
	}
}

func TestReportIsNotRetriedAfterAClientError(t *testing.T) {
	var calls atomic.Int32
	e := reportEngine(t, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusBadRequest)
		io.WriteString(w, `{"error":{"code":"bad_request","message":"unknown skip_reason"}}`)
	})
	e.queueReport(testReport("evt-1"))
	e.wait()
	if got := calls.Load(); got != 1 {
		t.Fatalf("report sent %d times, want 1", got)
	}
}

// R27: handlers never wait for reporting. While the API holds the first
// report, a full queue drops further reports instead of blocking.
func TestReportQueueNeverBlocksHandlers(t *testing.T) {
	release := make(chan struct{})
	var calls atomic.Int32
	e := reportEngine(t, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		<-release
		created(w)
	})
	queued := make(chan struct{})
	go func() {
		for i := 0; i < reportQueueSize+5; i++ {
			e.queueReport(testReport("evt-" + strconv.Itoa(i)))
		}
		close(queued)
	}()
	select {
	case <-queued:
	case <-time.After(5 * time.Second):
		t.Fatal("queueing reports blocked while the API was busy")
	}
	close(release)
	e.wait()
	if got := calls.Load(); got < reportQueueSize || got > reportQueueSize+1 {
		t.Fatalf("API received %d reports, want the queue (%d) plus at most the one in flight", got, reportQueueSize)
	}
}

// Shutting down ends the retries: every queued report gets one last try.
func TestWaitEndsReportRetries(t *testing.T) {
	var mu sync.Mutex
	seen := map[string]int{}
	e := reportEngine(t, func(w http.ResponseWriter, r *http.Request) {
		var report runReport
		_ = json.NewDecoder(r.Body).Decode(&report)
		mu.Lock()
		seen[report.EventID]++
		mu.Unlock()
		w.WriteHeader(http.StatusServiceUnavailable)
		io.WriteString(w, `{"error":{"code":"service_unavailable","message":"restarting"}}`)
	})
	for _, id := range []string{"evt-1", "evt-2", "evt-3"} {
		e.queueReport(testReport(id))
	}
	started := time.Now()
	e.wait()
	if took := time.Since(started); took > 3*time.Second {
		t.Fatalf("wait took %s while the API answered 503", took)
	}
	mu.Lock()
	defer mu.Unlock()
	for _, id := range []string{"evt-1", "evt-2", "evt-3"} {
		if seen[id] < 1 || seen[id] > 2 {
			t.Fatalf("report %s sent %d times: %v", id, seen[id], seen)
		}
	}
}
