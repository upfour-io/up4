package main

import (
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

// withoutStart leaves out the reports of a start: a handler that ends before
// its start is sent reports only its result.
func withoutStart(reports []runReport) []runReport {
	return slices.DeleteFunc(slices.Clone(reports), func(r runReport) bool { return r.Stage == "started" })
}

// Plan 116 R22: each handler reports its result or why it did not run. The
// delivery costs no report, because upfour learns about it from the lock
// request, also on the machine that leaves the event to another one.
func TestReportsResultsAndSkips(t *testing.T) {
	server, url := newLockServer(t)
	other, _ := recorder(t, "other", "every", "")
	other.Filters.Events = []string{"incident.resolved"}
	ticket, _ := recorder(t, "ticket", "every", "")
	restart, _ := recorder(t, "restart", "one", "")
	m := newMachine(t, url, "11111111-1111-4111-8111-111111111111", "laptop", other, ticket, restart)
	standby := newMachine(t, url, "22222222-2222-4222-8222-222222222222", "standby", restart)

	first := lockEvent(t, "evt-1", "mon-1")
	deliverToBoth(t, first, m)
	m.e.running.Wait()
	deliverToBoth(t, first, standby)
	standby.e.running.Wait()

	// Delivered again after a reconnect: every handler knows the event.
	deliverToBoth(t, first, m)
	// Within the cooldown. Nothing for an event that concerns no handler.
	deliverToBoth(t, lockEvent(t, "evt-2", "mon-2"), m)
	m.e.running.Wait()
	m.e.cfg.Handlers = []handlerConfig{other}
	deliverToBoth(t, lockEvent(t, "evt-3", "mon-3"), m)
	m.e.wait()
	standby.e.wait()

	asked, _, reports := server.snapshot()
	if len(asked) != 2 || asked[0].IncidentID == nil || asked[1].IncidentID == nil {
		t.Fatalf("lock requests = %+v, want one per machine, each naming the incident", asked)
	}
	for _, r := range reports {
		if r.RunnerName != "laptop" {
			t.Errorf("%s reported %s, want nothing: the lock request says it all", r.RunnerName, r.Stage)
		}
	}
	for event, want := range map[string][]string{
		"evt-1": {"restart:finished", "ticket:finished"},
		"evt-2": {"restart:skipped/cooldown", "ticket:skipped/cooldown"},
		"evt-3": nil,
	} {
		// Handlers run side by side, so only their order varies.
		got := strings.Fields(stagesOf(withoutStart(reports), event))
		slices.Sort(got)
		if !slices.Equal(got, want) {
			t.Errorf("%s: reported %q, want %q", event, got, want)
		}
	}
}

// The start is reported while the handler still runs, so upfour does not take
// the length of the run for reaction time.
func TestReportsStartWhileTheHandlerRuns(t *testing.T) {
	server, url := newLockServer(t)
	seen := filepath.Join(t.TempDir(), "seen")
	server.reported = func(r runReport) {
		if r.Stage == "started" {
			if err := os.WriteFile(seen, nil, 0600); err != nil {
				t.Error(err)
			}
		}
	}
	// The handler ends only once upfour has its start.
	h := handlerConfig{Name: "slow", Type: "exec", Command: []string{"/bin/sh", "-c", "until [ -e " + shellQuote(seen) + " ]; do sleep 0.02; done"},
		MaxAge: time.Minute, Timeout: 5 * time.Second, MaxRunsPerHour: 60, Concurrency: 1, RunsOn: "one"}
	m := newMachine(t, url, "11111111-1111-4111-8111-111111111111", "laptop", h)
	deliverToBoth(t, lockEvent(t, "evt-1", "mon-1"), m)
	m.e.wait()
	_, _, reports := server.snapshot()
	if got := stagesOf(reports, "evt-1"); got != "slow:started slow:finished" || reports[1].Outcome != "succeeded" {
		t.Fatalf("reports = %s, outcome %q", got, reports[len(reports)-1].Outcome)
	}
	// upfour rejects a start without its time or with a result.
	if r := reports[0]; r.StartedAt == "" || r.FinishedAt != "" || r.DurationMS != nil || r.ExitCode != nil || r.Outcome != "" {
		t.Fatalf("start report = %+v", r)
	}
}

// Under load a start can still wait when its handler has ended, behind other
// reports or after a rate limit. The result says everything then, so the
// start costs no further request (R27).
func TestSendsNoStartOnceTheHandlerHasEnded(t *testing.T) {
	saved := reportRetryMinimum
	reportRetryMinimum = time.Millisecond
	t.Cleanup(func() { reportRetryMinimum = saved })
	requests, release := make(chan string, 16), make(chan struct{})
	first := true
	server := newFakeServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var report runReport
		if err := json.NewDecoder(r.Body).Decode(&report); err != nil || r.URL.Path != "/v1/runner/runs" {
			t.Errorf("unexpected request %s: %v", r.URL.Path, err)
		}
		requests <- report.EventID + ":" + report.Stage
		if first { // the sender is serial
			first = false
			<-release
			w.Header().Set("Retry-After", "0")
			w.WriteHeader(http.StatusTooManyRequests)
			io.WriteString(w, `{"error":{"code":"rate_limit_exceeded","message":"Rate limit exceeded"}}`)
			return
		}
		created(w)
	}))
	// The handler ends once its start is on its way.
	going := filepath.Join(t.TempDir(), "going")
	h := handlerConfig{Name: "ticket", Type: "exec", Command: []string{"/bin/sh", "-c", "until [ -e " + shellQuote(going) + " ]; do sleep 0.02; done"},
		MaxAge: time.Minute, Timeout: 5 * time.Second, MaxRunsPerHour: 60, Concurrency: 1, RunsOn: "every"}
	m := newMachine(t, server.URL, "11111111-1111-4111-8111-111111111111", "laptop", h)
	next := func() string {
		select {
		case got := <-requests:
			return got
		case <-time.After(5 * time.Second):
			return "nothing"
		}
	}

	deliverToBoth(t, lockEvent(t, "evt-1", "mon-1"), m)
	got := []string{next()}
	if err := os.WriteFile(going, nil, 0600); err != nil {
		t.Fatal(err)
	}
	m.e.running.Wait()
	deliverToBoth(t, lockEvent(t, "evt-2", "mon-2"), m)
	m.e.running.Wait()
	close(release)
	// Both results are read before the shutdown, which ends every retry.
	got = append(got, next(), next())
	m.e.wait()
	close(requests)
	for late := range requests {
		got = append(got, late)
	}
	if want := []string{"evt-1:started", "evt-1:finished", "evt-2:finished"}; !slices.Equal(got, want) {
		t.Fatalf("requests = %q, want %q", got, want)
	}
}
