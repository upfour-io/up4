package main

import (
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// lockServer is upfour's lock in memory: first come acquires, finish keeps the
// lock for hold_ms, an event acts once per lock, the same machine asking again
// for the same run gets its token back. It also collects run reports.
type lockServer struct {
	t       *testing.T
	mu      sync.Mutex
	locks   map[string]*fakeLock
	claims  map[string][2]string
	asked   []lockRequest
	ended   []int64
	reports []runReport
	// fail answers this many lock requests with 503 first.
	fail int
	// before runs ahead of each new lock request, to hold its answer back.
	before func()
	// reported sees each run report as it arrives.
	reported func(runReport)
	// events are the recent events up4 replay reads.
	events map[string]json.RawMessage
}

type fakeLock struct {
	runner, name, token, event, handler string
	until                               time.Time
	finished                            bool
}

func newLockServer(t *testing.T) (*lockServer, string) {
	s := &lockServer{t: t, locks: map[string]*fakeLock{}, claims: map[string][2]string{}, events: map[string]json.RawMessage{}}
	server := newFakeServer(t, s)
	return s, server.URL
}

func (s *lockServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if s.before != nil && r.URL.Path == "/v1/runner/locks" {
		s.before()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	runner, name := r.Header.Get("X-Up4-Runner-ID"), r.Header.Get("X-Up4-Runner-Name")
	switch {
	case strings.HasPrefix(r.URL.Path, "/v1/runner/events/"):
		json.NewEncoder(w).Encode(map[string]any{"data": s.events[strings.TrimPrefix(r.URL.Path, "/v1/runner/events/")]})
	case r.URL.Path == "/v1/runner/runs":
		var report runReport
		_ = json.NewDecoder(r.Body).Decode(&report)
		s.reports = append(s.reports, report)
		if s.reported != nil {
			s.reported(report)
		}
		created(w)
	case strings.HasPrefix(r.URL.Path, "/v1/runner/locks") && s.fail > 0:
		s.fail--
		w.WriteHeader(http.StatusServiceUnavailable)
		io.WriteString(w, `{"error":{"code":"service_unavailable","message":"down"}}`)
	case r.URL.Path == "/v1/runner/locks":
		var in lockRequest
		if err := json.NewDecoder(r.Body).Decode(&in); err != nil || runner == "" {
			s.t.Errorf("lock request: %v, runner %q", err, runner)
		}
		s.asked = append(s.asked, in)
		scope := "company"
		if in.ClientID != nil {
			scope = *in.ClientID
		}
		id := scope + "/" + in.Key
		now := time.Now()
		held := s.locks[id]
		claim, claimed := s.claims[id+"/"+in.EventID]
		answer := map[string]any{}
		switch {
		case claimed && held != nil && held.runner == runner && claim[0] == runner && held.event == in.EventID && held.handler == in.Handler && !held.finished:
			answer = map[string]any{"acquired": true, "token": held.token, "expires_at": held.until}
		case claimed:
			until := now
			if held != nil && held.event == in.EventID && held.until.After(now) {
				until = held.until
			}
			answer = map[string]any{"acquired": false, "expires_at": until, "holder": map[string]string{"runner_id": claim[0], "name": claim[1]}}
		case held != nil && now.Before(held.until):
			answer = map[string]any{"acquired": false, "expires_at": held.until, "holder": map[string]string{"runner_id": held.runner, "name": held.name}}
		default:
			token := "00000000-0000-4000-8000-" + strings.Repeat("0", 11) + string(rune('a'+len(s.asked)%26))
			held = &fakeLock{runner: runner, name: name, token: token, event: in.EventID, handler: in.Handler, until: now.Add(time.Duration(in.HoldMS) * time.Millisecond)}
			s.locks[id] = held
			s.claims[id+"/"+in.EventID] = [2]string{runner, name}
			answer = map[string]any{"acquired": true, "token": token, "expires_at": held.until}
		}
		json.NewEncoder(w).Encode(map[string]any{"data": answer})
	case strings.HasPrefix(r.URL.Path, "/v1/runner/locks/") && strings.HasSuffix(r.URL.Path, "/finish"):
		token := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/v1/runner/locks/"), "/finish")
		var in struct {
			HoldMS int64 `json:"hold_ms"`
		}
		_ = json.NewDecoder(r.Body).Decode(&in)
		for _, l := range s.locks {
			if l.token == token && l.runner == runner && !l.finished {
				l.finished, l.until = true, time.Now().Add(time.Duration(in.HoldMS)*time.Millisecond)
				s.ended = append(s.ended, in.HoldMS)
				json.NewEncoder(w).Encode(map[string]any{"data": map[string]any{"expires_at": l.until}})
				return
			}
		}
		w.WriteHeader(http.StatusNotFound)
		io.WriteString(w, `{"error":{"code":"not_found","message":"Lock not held"}}`)
	default:
		s.t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
		w.WriteHeader(http.StatusNotFound)
	}
}

func (s *lockServer) snapshot() (asked []lockRequest, ended []int64, reports []runReport) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]lockRequest(nil), s.asked...), append([]int64(nil), s.ended...), append([]runReport(nil), s.reports...)
}

// stagesOf lists the reports for one event in the order they arrived.
func stagesOf(reports []runReport, eventID string) string {
	var stages []string
	for _, r := range reports {
		if r.EventID != eventID {
			continue
		}
		stage := r.Handler + ":" + r.Stage
		if r.SkipReason != "" {
			stage += "/" + r.SkipReason
		}
		stages = append(stages, stage)
	}
	return strings.Join(stages, " ")
}

// machine is one connected computer: its own runner identity, state and log.
type machine struct {
	e   *engine
	log *strings.Builder
	mu  *sync.Mutex
}

type lockedWriter struct {
	mu *sync.Mutex
	b  *strings.Builder
}

func (w lockedWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.b.Write(p)
}

func newMachine(t *testing.T, url, id, name string, handlers ...handlerConfig) machine {
	t.Helper()
	m := machine{log: &strings.Builder{}, mu: &sync.Mutex{}}
	api := newAPI(url, "pls_test", runnerIdentity{ID: id, Name: name, Host: name + ".local", Version: version})
	t.Cleanup(api.client.CloseIdleConnections)
	e, err := newEngine(api, config{Handlers: handlers}, t.TempDir(), &logger{human: lockedWriter{m.mu, m.log}})
	if err != nil {
		t.Fatal(err)
	}
	m.e = e
	return m
}

func (m machine) text() string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.log.String()
}

// recorder is an exec handler that appends one line per run to a file.
func recorder(t *testing.T, name, runsOn, lock string) (handlerConfig, func() int) {
	file := filepath.Join(t.TempDir(), name)
	h := handlerConfig{Name: name, Type: "exec", Command: []string{"/bin/sh", "-c", "echo run >> " + shellQuote(file)},
		MaxAge: time.Minute, Timeout: 5 * time.Second, Cooldown: time.Minute, MaxRunsPerHour: 60, Concurrency: 1, RunsOn: runsOn, Lock: lock}
	return h, func() int {
		b, _ := os.ReadFile(file)
		return strings.Count(string(b), "run\n")
	}
}

func lockEvent(t *testing.T, id, monitor string) delivery {
	t.Helper()
	raw := json.RawMessage(`{"id":"` + id + `","type":"incident.opened","created_at":"` + time.Now().UTC().Format(time.RFC3339Nano) +
		`","client_id":"7d1c3a52-1b7e-4a55-9a43-2f0c8e6b1d90","data":{"incident_id":"5b0e2a51-8c3d-4f6a-9e21-0d4c7b8a6f13","monitor_id":"` + monitor + `","url":"https://shop.example.com/"}}`)
	ev, err := parseEvent(raw)
	if err != nil {
		t.Fatal(err)
	}
	return delivery{Event: ev, Received: time.Now()}
}

func deliverToBoth(t *testing.T, d delivery, machines ...machine) {
	t.Helper()
	var wg sync.WaitGroup
	for _, m := range machines {
		wg.Go(func() {
			if err := m.e.handle(t.Context(), d); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
}

// Plan 116 R24 (a), (b): with two machines a handler that runs once runs on
// one of them, the other logs who acted; runs_on: every runs on both; a second
// monitor of the same host within the cooldown runs nowhere.
func TestLockRunsOnceAcrossMachines(t *testing.T) {
	server, url := newLockServer(t)
	restart, restarts := recorder(t, "restart", "one", "")
	record, records := recorder(t, "record", "every", "")
	record.Cooldown = 0
	laptop := newMachine(t, url, "11111111-1111-4111-8111-111111111111", "laptop", restart, record)
	home := newMachine(t, url, "22222222-2222-4222-8222-222222222222", "home-server", restart, record)

	deliverToBoth(t, lockEvent(t, "evt-1", "mon-1"), laptop, home)
	laptop.e.running.Wait()
	home.e.running.Wait()
	if restarts() != 1 || records() != 2 {
		t.Fatalf("runs: restart %d (want 1), record %d (want 2)", restarts(), records())
	}
	asked, ended, _ := server.snapshot()
	if len(asked) != 2 || asked[0].HoldMS != (5*time.Second+lockBuffer).Milliseconds() || asked[0].Kind != "exec" || asked[0].Handler != "restart" ||
		asked[0].ClientID == nil || asked[0].IncidentID == nil || asked[0].Key != asked[1].Key {
		t.Fatalf("lock requests = %+v", asked)
	}
	if len(ended) != 1 || ended[0] != time.Minute.Milliseconds() {
		t.Fatalf("finish hold = %v, want the cooldown once", ended)
	}
	waiting := laptop.text() + home.text()
	if !strings.Contains(waiting, "Handled by ") || !strings.Contains(waiting, `"reason":"running_elsewhere"`) || !strings.Contains(waiting, `"lock_ms":`) {
		t.Fatalf("logs lack the takeover or the lock time:\n%s", waiting)
	}

	// (b) Another monitor on the same host within the cooldown: the two
	// machines skip it locally, a third one that missed the first event
	// finds the lock still held by the laptop or the home server.
	spare := newMachine(t, url, "33333333-3333-4333-8333-333333333333", "spare", restart, record)
	deliverToBoth(t, lockEvent(t, "evt-2", "mon-2"), laptop, home, spare)
	for _, m := range []machine{laptop, home, spare} {
		m.e.wait()
	}
	if restarts() != 1 || records() != 5 {
		t.Fatalf("within the cooldown: restart %d (want 1), record %d (want 5)", restarts(), records())
	}
	if !strings.Contains(spare.text(), "Handled by ") {
		t.Fatalf("the third machine ran or did not say who acted:\n%s", spare.text())
	}
	_, _, reports := server.snapshot()
	finished := 0
	for _, r := range reports {
		if r.Handler == "restart" && r.Stage == "finished" {
			finished++
		}
	}
	if finished != 1 {
		t.Fatalf("restart reports = %+v", reports)
	}
}

// A handler for every event (cooldown 0) frees its lock right after the run.
// A machine that gets the same event a moment later does not repeat it, and
// says so without a lock time; the next event runs.
func TestZeroCooldownEventRunsOnce(t *testing.T) {
	_, url := newLockServer(t)
	ticket, tickets := recorder(t, "tickets", "one", "")
	ticket.Cooldown = 0
	laptop := newMachine(t, url, "11111111-1111-4111-8111-111111111111", "laptop", ticket)
	home := newMachine(t, url, "22222222-2222-4222-8222-222222222222", "home-server", ticket)

	first := lockEvent(t, "evt-1", "mon-1")
	deliverToBoth(t, first, laptop)
	laptop.e.wait()
	deliverToBoth(t, first, home)
	home.e.running.Wait()
	if tickets() != 1 {
		t.Fatalf("the same event ran %d times, want once", tickets())
	}
	if log := home.text(); !strings.Contains(log, "Handled by laptop") || strings.Contains(log, "lock held until") {
		t.Fatalf("late machine log:\n%s", log)
	}
	deliverToBoth(t, lockEvent(t, "evt-2", "mon-1"), home)
	home.e.wait()
	if tickets() != 2 {
		t.Fatalf("next event: %d runs, want 2", tickets())
	}
}

// Plan 116 R24 (e): without the lock nothing runs; the skip is reported and
// the event may run later. A short outage is bridged by a retry.
func TestLockUnavailableStartsNothing(t *testing.T) {
	saved := lockRetryPause
	lockRetryPause = time.Millisecond
	t.Cleanup(func() { lockRetryPause = saved })
	server, url := newLockServer(t)
	restart, restarts := recorder(t, "restart", "one", "")
	m := newMachine(t, url, "11111111-1111-4111-8111-111111111111", "laptop", restart)

	server.fail = lockAttempts
	d := lockEvent(t, "evt-1", "mon-1")
	if err := m.e.handle(t.Context(), d); err != nil {
		t.Fatal(err)
	}
	m.e.running.Wait()
	if restarts() != 0 || !strings.Contains(m.text(), "No lock from upfour; handler not started") {
		t.Fatalf("ran without a lock (%d) or no log:\n%s", restarts(), m.text())
	}

	// The reservation was released: the same event runs once upfour answers,
	// here after one more failed try.
	server.mu.Lock()
	server.fail = 1
	server.mu.Unlock()
	if err := m.e.handle(t.Context(), d); err != nil {
		t.Fatal(err)
	}
	m.e.wait()
	if restarts() != 1 {
		t.Fatalf("after upfour answered: %d runs, want 1", restarts())
	}
	_, _, reports := server.snapshot()
	var skipped, finished int
	for _, r := range reports {
		switch {
		case r.Stage == "skipped" && r.SkipReason == "lock_unavailable":
			skipped++
		case r.Stage == "finished" && r.Outcome == "succeeded":
			finished++
		}
	}
	if skipped != 1 || finished != 1 {
		t.Fatalf("reports = %+v", reports)
	}
}

// Plan 116 R28: max_age counts until the handler starts, also when upfour
// answers the lock request late. The run that does not start frees its lock
// and its reservation, so the next event for the same host runs at once.
func TestLateLockAnswerStartsNothing(t *testing.T) {
	server, url := newLockServer(t)
	restart, restarts := recorder(t, "restart", "one", "")
	restart.MaxAge = time.Second
	m := newMachine(t, url, "11111111-1111-4111-8111-111111111111", "laptop", restart)

	late := lockEvent(t, "evt-1", "mon-1")
	server.before = func() { time.Sleep(time.Until(late.Event.CreatedAt.Add(restart.MaxAge + 50*time.Millisecond))) }
	if err := m.e.handle(t.Context(), late); err != nil {
		t.Fatal(err)
	}
	m.e.running.Wait()
	if _, ended, _ := server.snapshot(); restarts() != 0 || len(ended) != 1 || ended[0] != 0 {
		t.Fatalf("event older than max_age: %d runs, released with hold %v, want none and [0]\n%s", restarts(), ended, m.text())
	}

	// By now the hook no longer waits.
	if err := m.e.handle(t.Context(), lockEvent(t, "evt-2", "mon-1")); err != nil {
		t.Fatal(err)
	}
	m.e.wait()
	_, ended, reports := server.snapshot()
	if restarts() != 1 || len(ended) != 2 || ended[1] != restart.Cooldown.Milliseconds() {
		t.Fatalf("next event: %d runs, holds %v, want 1 and the cooldown\n%s", restarts(), ended, m.text())
	}
	if got := stagesOf(reports, "evt-1"); got != "restart:skipped/too_old" {
		t.Fatalf("reports = %s", got)
	}
}

// up4 replay --run acts on purpose and takes no lock; runs_on: every never does.
func TestReplayRunTakesNoLock(t *testing.T) {
	server, url := newLockServer(t)
	restart, restarts := recorder(t, "restart", "one", "")
	m := newMachine(t, url, "11111111-1111-4111-8111-111111111111", "laptop", restart)
	d := lockEvent(t, "evt-1", "mon-1")
	d.Replay = true
	if err := m.e.handle(t.Context(), d); err != nil {
		t.Fatal(err)
	}
	m.e.wait()
	if asked, _, _ := server.snapshot(); restarts() != 1 || len(asked) != 0 {
		t.Fatalf("replay: %d runs, %d lock requests", restarts(), len(asked))
	}
}

func TestLockKeyNamesOneAction(t *testing.T) {
	a := handlerConfig{Name: "restart-nginx"}
	b := handlerConfig{Name: "restart-php"}
	live := lockKey(a, "c1", "shop.example.com", false)
	switch {
	case live != lockKey(a, "c1", "shop.example.com", false):
		t.Fatal("lock key is not stable")
	case live == lockKey(a, "c1", "shop.example.com", true):
		t.Fatal("a test event shares the lock of a real one")
	case live == lockKey(b, "c1", "shop.example.com", false), live == lockKey(a, "c2", "shop.example.com", false), live == lockKey(a, "c1", "api.example.com", false):
		t.Fatal("handler, client and host must each name a different action")
	}
	a.Lock, b.Lock = "web", "web"
	if lockKey(a, "c1", "shop.example.com", false) != lockKey(b, "c1", "shop.example.com", false) {
		t.Fatal("handlers with the same lock group must share the lock")
	}
}
