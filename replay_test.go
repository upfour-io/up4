package main

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

// replay runs up4 replay on one machine and returns its log and result.
func (s *lockServer) replay(m machine, d delivery, args ...string) (string, error) {
	s.mu.Lock()
	s.events[d.Event.ID] = d.Event.Raw
	s.mu.Unlock()
	var out strings.Builder
	err := replayCommand(s.t.Context(), m.e.api, m.e.cfg, m.e.stateDir, append([]string{d.Event.ID}, args...), &out)
	return out.String(), err
}

// Plan 116 R24, R28: a machine took the lock and went down. The standby left
// the event to it, and by the time anyone looks the event is older than
// max_age. up4 replay --run is the way to run it by hand; a later automatic
// delivery is still a duplicate.
func TestReplayRunsAfterAnotherMachineFailed(t *testing.T) {
	server, url := newLockServer(t)
	restart, restarts := recorder(t, "restart", "one", "")
	primary := newMachine(t, url, "11111111-1111-4111-8111-111111111111", "primary", restart)
	standby := newMachine(t, url, "22222222-2222-4222-8222-222222222222", "standby", restart)
	t.Cleanup(primary.e.wait)
	t.Cleanup(standby.e.wait)

	d := lockEvent(t, "evt-1", "mon-1")
	if answer, err := primary.e.takeLock(t.Context(), restart, d, lockKey(restart, d.Event.ClientID, d.Event.TargetHost, false)); err != nil || !answer.Acquired {
		t.Fatalf("primary lock: %+v, %v", answer, err)
	}
	deliverToBoth(t, d, standby)
	standby.e.running.Wait()
	if restarts() != 0 || !strings.Contains(standby.text(), "Handled by primary") {
		t.Fatalf("automatic: %d runs, want the standby to leave it to primary\n%s", restarts(), standby.text())
	}

	standby.e.cfg.Handlers[0].MaxAge = time.Nanosecond
	if out, err := server.replay(standby, d); err != nil || restarts() != 0 || !strings.Contains(out, "would run restart") {
		t.Fatalf("preview: %d runs, %v\n%s", restarts(), err, out)
	}
	for want := 1; want <= 2; want++ {
		if out, err := server.replay(standby, d, "--run"); err != nil || restarts() != want {
			t.Fatalf("replay --run: %d runs, want %d, %v\n%s", restarts(), want, err, out)
		}
	}
	asked, _, reports := server.snapshot()
	if len(asked) != 2 {
		t.Fatalf("replay asked for a lock: %d requests in total, want the two automatic ones", len(asked))
	}
	// Leaving the event to primary reports nothing, each replay its result.
	if got := stagesOf(withoutStart(reports), "evt-1"); got != "restart:finished restart:finished" {
		t.Fatalf("reports = %s", got)
	}

	standby.e.cfg.Handlers[0].MaxAge = time.Minute
	deliverToBoth(t, d, standby)
	standby.e.running.Wait()
	if restarts() != 2 || !strings.Contains(standby.text(), `"reason":"duplicate"`) {
		t.Fatalf("delivered again: %d runs, want it skipped as a duplicate\n%s", restarts(), standby.text())
	}
}

// What still holds for up4 replay --run. If nothing runs, the command names
// the reason for each handler and ends with code 1 instead of success.
func TestReplayRunNamesWhyNothingRan(t *testing.T) {
	other := func(t *testing.T, m machine) {
		deliverToBoth(t, lockEvent(t, "evt-earlier", "mon-1"), m)
		m.e.running.Wait()
	}
	for name, tc := range map[string]struct {
		change  func(*handlerConfig)
		prepare func(*testing.T, machine)
		want    string
	}{
		"cooldown of another event": {prepare: other, want: "restart: cooldown"},
		"hourly limit":              {change: func(h *handlerConfig) { h.MaxRunsPerHour, h.Cooldown = 1, 0 }, prepare: other, want: "restart: hourly_limit"},
		"event filter":              {change: func(h *handlerConfig) { h.Filters.Events = []string{"incident.resolved"} }, want: "restart: filters do not match"},
		"tag filter":                {change: func(h *handlerConfig) { h.Filters.Tags = []string{"production"} }, want: "restart: filters do not match"},
	} {
		t.Run(name, func(t *testing.T) {
			server, url := newLockServer(t)
			restart, restarts := recorder(t, "restart", "every", "")
			if tc.change != nil {
				tc.change(&restart)
			}
			m := newMachine(t, url, "11111111-1111-4111-8111-111111111111", "laptop", restart)
			t.Cleanup(m.e.wait)
			if tc.prepare != nil {
				tc.prepare(t, m)
			}
			before := restarts()
			out, err := server.replay(m, lockEvent(t, "evt-1", "mon-1"), "--run")
			if restarts() != before || exitCode(err) != 1 || !strings.Contains(err.Error(), "no handler ran for event evt-1 ("+tc.want+")") {
				t.Fatalf("%d runs, code %d, error %v, want %q\n%s", restarts()-before, exitCode(err), err, tc.want, out)
			}
		})
	}

	server, url := newLockServer(t)
	m := newMachine(t, url, "11111111-1111-4111-8111-111111111111", "laptop")
	t.Cleanup(m.e.wait)
	if _, err := server.replay(m, lockEvent(t, "evt-1", "mon-1"), "--run"); exitCode(err) != 1 || !strings.Contains(err.Error(), "no handlers are configured") {
		t.Fatalf("without handlers: code %d, %v", exitCode(err), err)
	}
	// The preview stays a plain look.
	if _, err := server.replay(m, lockEvent(t, "evt-1", "mon-1")); err != nil {
		t.Fatalf("preview without handlers: %v", err)
	}
}

// A stopped replay --run is a failure, although main ends other stopped
// commands quietly.
func TestStoppedReplayRunFails(t *testing.T) {
	_, url := newLockServer(t)
	restart, restarts := recorder(t, "restart", "every", "")
	m := newMachine(t, url, "11111111-1111-4111-8111-111111111111", "laptop", restart)
	t.Cleanup(m.e.wait)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	var out strings.Builder
	err := replayCommand(ctx, m.e.api, m.e.cfg, m.e.stateDir, []string{"evt-1", "--run"}, &out)
	if restarts() != 0 || errors.Is(err, context.Canceled) || exitCode(err) != 1 {
		t.Fatalf("%d runs, code %d, %v", restarts(), exitCode(err), err)
	}
}

// A run that does not start gives back its own allowance only. The first run
// of the event still keeps it from running again by itself.
func TestUndoKeepsEarlierRunOfTheEvent(t *testing.T) {
	h, _ := recorder(t, "restart", "one", "")
	store := protections(t.TempDir(), h.Name)
	d := lockEvent(t, "evt-1", "mon-1")
	first, reason, err := store.reserve(h, d, "key")
	if err != nil || reason != "" {
		t.Fatalf("first run: %q, %v", reason, err)
	}
	first.done()

	again := d
	again.Replay = true
	replayed, reason, err := store.reserve(h, again, "key")
	if err != nil || reason != "" {
		t.Fatalf("replay: %q, %v", reason, err)
	}
	if err := replayed.undo(); err != nil {
		t.Fatal(err)
	}
	if entries, err := store.history(); err != nil || len(entries) != 1 || !entries[0].Started.Equal(first.started) {
		t.Fatalf("history = %+v, %v, want only the first run", entries, err)
	}
	if _, reason, err := store.reserve(h, d, "key"); err != nil || reason != "duplicate" {
		t.Fatalf("the event again: %q, %v, want duplicate", reason, err)
	}
}
