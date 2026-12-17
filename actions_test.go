package main

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestIncidentNoteIsQuietUnlessAsked(t *testing.T) {
	var bodies []map[string]any
	api := testAPI(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/v1/incidents/inc-1/comments" {
			t.Fatalf("request = %s %s", r.Method, r.URL.Path)
		}
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		bodies = append(bodies, body)
		io.WriteString(w, `{"data":{"id":"inc-1"}}`)
	}))
	var out strings.Builder
	if err := incidentNoteCommand(t.Context(), api, []string{"inc-1", "Restarted", "nginx"}, &out); err != nil {
		t.Fatal(err)
	}
	if err := incidentNoteCommand(t.Context(), api, []string{"inc-1", "--notify", "Escalated to hosting"}, &out); err != nil {
		t.Fatal(err)
	}
	if len(bodies) != 2 || bodies[0]["message"] != "Restarted nginx" || bodies[0]["notify"] != false || bodies[1]["notify"] != true {
		t.Fatalf("bodies = %v", bodies)
	}
	if err := incidentNoteCommand(t.Context(), api, []string{"inc-1", "  "}, &out); exitCode(err) != 4 {
		t.Fatalf("empty note: %v", err)
	}
}

func TestIncidentAckPostsToAcknowledge(t *testing.T) {
	called := false
	api := testAPI(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		called = r.Method == http.MethodPost && r.URL.Path == "/v1/incidents/inc-1/acknowledge"
		io.WriteString(w, `{"data":{"id":"inc-1","status":"acknowledged"}}`)
	}))
	var out strings.Builder
	if err := incidentAckCommand(t.Context(), api, []string{"inc-1"}, &out); err != nil || !called {
		t.Fatalf("ack = %v, called %t", err, called)
	}
	if err := incidentAckCommand(t.Context(), api, nil, &out); exitCode(err) != 4 {
		t.Fatalf("ack without id: %v", err)
	}
}

func TestMonitorPauseForAndResume(t *testing.T) {
	type call struct {
		path string
		body string
	}
	var calls []call
	api := testAPI(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		calls = append(calls, call{r.URL.Path, string(b)})
		io.WriteString(w, `{"data":{"id":"mon-1"}}`)
	}))
	var out strings.Builder
	before := time.Now()
	if err := monitorPauseCommand(t.Context(), api, "monitor pause", []string{"mon-1", "--for", "30m"}, &out); err != nil {
		t.Fatal(err)
	}
	if err := monitorPauseCommand(t.Context(), api, "monitor pause", []string{"mon-1"}, &out); err != nil {
		t.Fatal(err)
	}
	if err := monitorPauseCommand(t.Context(), api, "monitor resume", []string{"mon-1"}, &out); err != nil {
		t.Fatal(err)
	}
	if len(calls) != 3 || calls[0].path != "/v1/monitors/mon-1/pause" || calls[2].path != "/v1/monitors/mon-1/resume" || calls[2].body != "" || calls[1].body != "{}" {
		t.Fatalf("calls = %+v", calls)
	}
	var timed struct{ Until time.Time }
	if err := json.Unmarshal([]byte(calls[0].body), &timed); err != nil || timed.Until.Before(before.Add(29*time.Minute)) || timed.Until.After(time.Now().Add(31*time.Minute)) {
		t.Fatalf("timed pause = %s", calls[0].body)
	}
	for _, bad := range [][]string{{"mon-1", "--for", "1m", "--until", "2026-12-01T00:00:00Z"}, {"mon-1", "--until", "tomorrow"}, {"mon-1", "--for", "-5m"}} {
		if err := monitorPauseCommand(t.Context(), api, "monitor pause", bad, &out); exitCode(err) != 4 {
			t.Fatalf("%v: %v", bad, err)
		}
	}
	if err := monitorPauseCommand(t.Context(), api, "monitor resume", []string{"mon-1", "--for", "1m"}, &out); exitCode(err) != 4 {
		t.Fatalf("resume --for: %v", err)
	}
}

func TestResolvePingTargetAcceptsURLSlugAndJobID(t *testing.T) {
	t.Setenv("UP4_HEARTBEAT_SECRET", "")
	target, err := resolvePingTarget(t.Context(), nil, "https://app.example.test", "https://ping.example.test/v1/heartbeat/nightly-a1/")
	if err != nil || target.URL != "https://ping.example.test/v1/heartbeat/nightly-a1" || target.Slug != "nightly-a1" {
		t.Fatalf("url target = %+v, %v", target, err)
	}
	target, err = resolvePingTarget(t.Context(), nil, "https://app.example.test", "nightly-a1")
	if err != nil || target.URL != "https://app.example.test/v1/heartbeat/nightly-a1" {
		t.Fatalf("slug target = %+v, %v", target, err)
	}
	for _, bad := range []string{"", "https://x.test/v1/heartbeats/abc", "https://u:p@x.test/v1/heartbeat/abc", "a/b", "two words"} {
		if _, err := resolvePingTarget(t.Context(), nil, "https://app.example.test", bad); exitCode(err) != 4 {
			t.Fatalf("%q: %v", bad, err)
		}
	}
	id := "6f1c1e8e-3a43-4a51-9d1f-0f7d2b1b9a10"
	if _, err := resolvePingTarget(t.Context(), nil, "https://app.example.test", id); exitCode(err) != 3 {
		t.Fatalf("job ID without key: %v", err)
	}

	jobs := map[string]string{
		id:                                     `{"slug":"nightly-a1","ping_url":"https://ping.example.test/v1/heartbeat/nightly-a1","has_signing_secret":false}`,
		"7f1c1e8e-3a43-4a51-9d1f-0f7d2b1b9a10": `{"slug":"signed","has_signing_secret":true}`,
		"8f1c1e8e-3a43-4a51-9d1f-0f7d2b1b9a10": `{"slug":"machine","runner_id":"r-1"}`,
	}
	api := testAPI(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		job, ok := jobs[strings.TrimPrefix(r.URL.Path, "/v1/heartbeats/")]
		if !ok {
			t.Fatalf("path = %s", r.URL.Path)
		}
		io.WriteString(w, `{"data":`+job+`}`)
	}))
	target, err = resolvePingTarget(t.Context(), api, api.baseURL, id)
	if err != nil || target.URL != "https://ping.example.test/v1/heartbeat/nightly-a1" || target.Slug != "nightly-a1" {
		t.Fatalf("job target = %+v, %v", target, err)
	}
	if _, err := resolvePingTarget(t.Context(), api, api.baseURL, "7f1c1e8e-3a43-4a51-9d1f-0f7d2b1b9a10"); exitCode(err) != 4 || !strings.Contains(err.Error(), "UP4_HEARTBEAT_SECRET") {
		t.Fatalf("signed job without secret: %v", err)
	}
	t.Setenv("UP4_HEARTBEAT_SECRET", "s3cret")
	if target, err = resolvePingTarget(t.Context(), api, api.baseURL, "7f1c1e8e-3a43-4a51-9d1f-0f7d2b1b9a10"); err != nil || target.Secret != "s3cret" || target.URL != api.baseURL+"/v1/heartbeat/signed" {
		t.Fatalf("signed job = %+v, %v", target, err)
	}
	if _, err := resolvePingTarget(t.Context(), api, api.baseURL, "8f1c1e8e-3a43-4a51-9d1f-0f7d2b1b9a10"); exitCode(err) != 4 {
		t.Fatalf("machine job: %v", err)
	}
}

// pingRecorder is a check-in endpoint that records each request.
type pingRecorder struct {
	mu       sync.Mutex
	paths    []string
	headers  []http.Header
	failures int // answer 503 this many times first
}

func (p *pingRecorder) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.paths = append(p.paths, r.Method+" "+r.URL.Path)
	p.headers = append(p.headers, r.Header.Clone())
	if p.failures > 0 {
		p.failures--
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	switch {
	case strings.HasSuffix(r.URL.Path, "/gone"):
		w.WriteHeader(http.StatusNotFound)
		io.WriteString(w, `{"error":"heartbeat not found or paused"}`)
	case strings.Contains(r.URL.Path, "/ok-job/") || strings.HasSuffix(r.URL.Path, "/ok-job"):
		status := "ok"
		if !strings.HasSuffix(r.URL.Path, "/ok-job") {
			status = "failed"
		}
		io.WriteString(w, `{"status":"`+status+`","heartbeat":"Nightly backup"}`)
	default:
		w.WriteHeader(http.StatusNotFound)
	}
}

func TestSendPingSignsRetriesAndKeepsTheKeyAway(t *testing.T) {
	rec := &pingRecorder{failures: 1}
	server := newFakeServer(t, rec)
	target := pingTarget{URL: server.URL + "/v1/heartbeat/ok-job", Slug: "ok-job", Secret: "s3cret"}
	response, err := sendPing(t.Context(), pingClient(), target, "3")
	if err != nil || response.Heartbeat != "Nightly backup" || response.Status != "failed" {
		t.Fatalf("ping = %+v, %v", response, err)
	}
	if len(rec.paths) != 2 || rec.paths[1] != "POST /v1/heartbeat/ok-job/3" {
		t.Fatalf("paths = %v", rec.paths)
	}
	header := rec.headers[1]
	if header.Get("Authorization") != "" {
		t.Fatal("check-in carried an Authorization header")
	}
	var ts int64
	var sig string
	if _, err := fmt.Sscanf(strings.Replace(header.Get("X-Up4-Signature"), ",v1=", " ", 1), "t=%d %s", &ts, &sig); err != nil {
		t.Fatalf("signature header %q: %v", header.Get("X-Up4-Signature"), err)
	}
	mac := hmac.New(sha256.New, []byte("s3cret"))
	fmt.Fprintf(mac, "%d.%s", ts, "ok-job")
	if sig != hex.EncodeToString(mac.Sum(nil)) {
		t.Fatal("signature does not verify")
	}
	if _, err := sendPing(t.Context(), pingClient(), pingTarget{URL: server.URL + "/v1/heartbeat/gone", Slug: "gone"}, ""); exitCode(err) != 1 {
		t.Fatalf("missing job: %v", err)
	}
}

func TestRunReportsTheExitCodeAndKeepsIt(t *testing.T) {
	rec := &pingRecorder{}
	server := newFakeServer(t, rec)
	job := server.URL + "/v1/heartbeat/ok-job"
	var out, stderr strings.Builder
	if err := run(t.Context(), []string{"run", job, "--", "/bin/sh", "-c", "echo hello; exit 3"}, nil, &out, &stderr); exitCode(err) != 3 || err.Error() != "" {
		t.Fatalf("run = %v (exit %d), stderr %q", err, exitCode(err), stderr.String())
	}
	if out.String() != "hello\n" {
		t.Fatalf("stdout = %q", out.String())
	}
	if err := run(t.Context(), []string{"run", job, "--", "/bin/sh", "-c", "exit 0"}, nil, &out, &stderr); err != nil {
		t.Fatalf("successful run: %v", err)
	}
	if err := run(t.Context(), []string{"run", job, "--", filepath.Join(t.TempDir(), "missing")}, nil, &out, &stderr); exitCode(err) != 127 {
		t.Fatalf("missing command: %v", err)
	}
	want := []string{"POST /v1/heartbeat/ok-job/3", "POST /v1/heartbeat/ok-job", "POST /v1/heartbeat/ok-job/127"}
	if strings.Join(rec.paths, "|") != strings.Join(want, "|") {
		t.Fatalf("check-ins = %v", rec.paths)
	}
	// A check-in that cannot be sent never changes the job's own result.
	stderr.Reset()
	if err := run(t.Context(), []string{"run", server.URL + "/v1/heartbeat/gone", "--", "/bin/sh", "-c", "exit 0"}, nil, &out, &stderr); err != nil || !strings.Contains(stderr.String(), "check-in failed") {
		t.Fatalf("run with a lost check-in = %v, stderr %q", err, stderr.String())
	}
	for _, bad := range [][]string{{"run"}, {"run", job}, {"run", job, "--"}, {"run", "--", "true"}, {"run", job, "extra", "--", "true"}} {
		if err := run(t.Context(), bad, nil, &out, &stderr); exitCode(err) != 4 {
			t.Fatalf("%v: %v", bad, err)
		}
	}
}

func TestPingResultSuffix(t *testing.T) {
	for code, want := range map[int]string{0: "", 1: "1", 255: "255", 256: "fail", -1: "fail"} {
		if got := pingResult(code); got != want {
			t.Fatalf("pingResult(%d) = %q, want %q", code, got, want)
		}
	}
}

func TestStatusNamesWhatTheKeyCannotRead(t *testing.T) {
	started := time.Now().Add(-14 * time.Minute).UTC().Format(time.RFC3339)
	api := testAPI(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/monitors/summary":
			io.WriteString(w, `{"data":{"UP":12,"DOWN":1,"PAUSED":2}}`)
		case "/v1/heartbeats":
			w.WriteHeader(http.StatusForbidden)
			io.WriteString(w, `{"error":{"code":"forbidden","message":"Missing scope","details":{"required_scope":"heartbeat.read"}}}`)
		case "/v1/incidents":
			if r.URL.Query().Get("status") != "open,acknowledged" {
				t.Fatalf("query = %s", r.URL.RawQuery)
			}
			io.WriteString(w, `{"data":{"items":[{"id":"inc-1","monitor_name":"shop.example.com","cause":"HTTP 503\nretry","status":"open","started_at":"`+started+`"}],"total":1}}`)
		default:
			t.Fatalf("path = %s", r.URL.Path)
		}
	}))
	var out strings.Builder
	if err := statusCommand(t.Context(), api, nil, &out); err != nil {
		t.Fatal(err)
	}
	text := out.String()
	for _, want := range []string{"Monitors        12 up · 1 down · 2 paused", "Open incidents (1)", "inc-1  shop.example.com · HTTP 503 retry · open for 14 min", "Not readable with this key: scheduled jobs", "heartbeat.read"} {
		if !strings.Contains(text, want) {
			t.Errorf("status lacks %q:\n%s", want, text)
		}
	}
	out.Reset()
	if err := statusCommand(t.Context(), api, []string{"--json"}, &out); err != nil || !strings.Contains(out.String(), `"open_incidents_total": 1`) {
		t.Fatalf("json = %v %s", err, out.String())
	}
}

func TestWaitUntilResolvedAndTimeout(t *testing.T) {
	var polls int
	api := testAPI(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		polls++
		if r.URL.Path == "/v1/incidents/stuck" || polls < 2 {
			io.WriteString(w, `{"data":{"id":"x","status":"open"}}`)
			return
		}
		io.WriteString(w, `{"data":{"id":"x","status":"resolved","resolved_at":"2026-11-19T10:00:00Z"}}`)
	}))
	var out strings.Builder
	if err := waitCommand(t.Context(), api, []string{"inc-1", "--interval", "1s", "--timeout", "10s"}, &out); err != nil || !strings.Contains(out.String(), "resolved") {
		t.Fatalf("wait = %v, %q", err, out.String())
	}
	if err := waitCommand(t.Context(), api, []string{"stuck", "--interval", "1s", "--timeout", "1500ms"}, &out); exitCode(err) != 2 {
		t.Fatalf("timeout = %v", err)
	}
	if err := waitCommand(t.Context(), api, []string{"inc-1", "--until", "closed"}, &out); exitCode(err) != 4 {
		t.Fatalf("bad until = %v", err)
	}
}

func TestTestCommandPlaysTheWholeIncidentByDefault(t *testing.T) {
	api := testAPI(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Type      string `json:"type"`
			MonitorID string `json:"monitor_id"`
			Resolve   bool   `json:"resolve"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		if body.Type != "incident.opened" || !body.Resolve || body.MonitorID != "mon-1" {
			t.Fatalf("body = %+v", body)
		}
		w.WriteHeader(http.StatusAccepted)
		io.WriteString(w, `{"data":{"event_id":"evt-1","delivered":true,"incident_id":"inc-9","event_ids":["evt-1","evt-2"]}}`)
	}))
	var out strings.Builder
	if err := testCommand(t.Context(), api, []string{"mon-1"}, &out); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), "inc-9") || !strings.Contains(out.String(), "evt-2") || !strings.Contains(out.String(), "nobody alerted") {
		t.Fatalf("output = %q", out.String())
	}
	if err := testCommand(t.Context(), api, []string{"mon-1", "--monitor", "mon-2"}, &out); exitCode(err) != 4 {
		t.Fatalf("two monitors = %v", err)
	}
}

func TestNotifyRunsWithoutALockAndReportsItsKind(t *testing.T) {
	dir := t.TempDir()
	argsFile := filepath.Join(dir, "args")
	saved := notifierCommand
	notifierCommand = func(title, body string) ([]string, error) {
		return []string{"/bin/sh", "-c", `printf '%s\n' "$@" > ` + shellQuote(argsFile), "notify", title, body}, nil
	}
	t.Cleanup(func() { notifierCommand = saved })

	reports := make(chan runReport, 8)
	api := testAPI(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var report runReport
		_ = json.NewDecoder(r.Body).Decode(&report)
		reports <- report
		w.WriteHeader(http.StatusCreated)
		io.WriteString(w, `{"data":{"id":"run-1"}}`)
	}))
	cfg, err := loadConfig(configFileForTest(t, "handlers:\n  - name: desk\n    type: notify\n"), false, true)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Handlers[0].WithContext || cfg.Handlers[0].RunsOn != "every" {
		t.Fatalf("notify defaults = %+v, want no context and runs_on every", cfg.Handlers[0])
	}
	e, err := newEngine(api, cfg, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	raw := json.RawMessage(`{"id":"evt-1","type":"incident.opened","created_at":"` + time.Now().UTC().Format(time.RFC3339Nano) + `","data":{"incident_id":"inc-1","title":"Checkout is down","cause":"HTTP 503"}}`)
	ev, err := parseEvent(raw)
	if err != nil {
		t.Fatal(err)
	}
	if err := e.handle(t.Context(), delivery{Event: ev, Received: time.Now()}); err != nil {
		t.Fatal(err)
	}
	e.wait()
	got, err := os.ReadFile(argsFile)
	if err != nil || string(got) != "up4: Incident opened\nCheckout is down · HTTP 503\n" {
		t.Fatalf("notification = %q, %v", got, err)
	}
	// wait has sent every report by now.
	close(reports)
	var sent []runReport
	for report := range reports {
		sent = append(sent, report)
	}
	if sent = withoutStart(sent); len(sent) != 1 || sent[0].Kind != "notify" || sent[0].Stage != "finished" || sent[0].Outcome != "succeeded" {
		t.Fatalf("reports = %+v, want one result of kind notify", sent)
	}
}

func TestNotifyConfigTakesNoCommand(t *testing.T) {
	_, err := loadConfig(configFileForTest(t, "handlers:\n  - name: desk\n    type: notify\n    command: [say]\n"), false, true)
	if exitCode(err) != 4 {
		t.Fatalf("notify with command: %v", err)
	}
	title, body := notificationText(event{Type: "monitor.status_changed", Simulated: true, MonitorID: "mon-1", Data: map[string]any{"state": "DOWN"}})
	if title != "up4 test: Monitor down" || body != "Monitor mon-1" {
		t.Fatalf("text = %q / %q", title, body)
	}
}

var _ = context.Background
