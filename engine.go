package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"os"
	"slices"
	"sync"
	"time"
)

type handlerPackage struct {
	Version        int             `json:"package_version"`
	Event          json.RawMessage `json:"event"`
	Context        json.RawMessage `json:"context"`
	ContextError   *string         `json:"context_error"`
	Runner         runnerIdentity  `json:"runner"`
	Delivery       packageDelivery `json:"delivery"`
	DisturbanceKey string          `json:"disturbance_key"`
	Handler        packageHandler  `json:"handler"`
}

type packageDelivery struct {
	ReceivedAt string `json:"received_at"`
	AgeMS      int64  `json:"age_ms"`
	Replay     bool   `json:"replay"`
	Simulated  bool   `json:"simulated"`
}

type packageHandler struct {
	Name string `json:"name"`
	Kind string `json:"kind"`
}

type runReport struct {
	RunnerID   string `json:"runner_id"`
	RunnerName string `json:"runner_name"`
	Host       string `json:"host"`
	EventID    string `json:"event_id"`
	IncidentID string `json:"incident_id"`
	Handler    string `json:"handler"`
	Kind       string `json:"kind"`
	Stage      string `json:"stage"`
	StartedAt  string `json:"started_at,omitempty"`
	FinishedAt string `json:"finished_at,omitempty"`
	DurationMS *int64 `json:"duration_ms,omitempty"`
	ExitCode   *int   `json:"exit_code,omitempty"`
	Outcome    string `json:"outcome,omitempty"`
	SkipReason string `json:"skip_reason,omitempty"`
}

type reportJob struct {
	ctx    context.Context
	report runReport
}

type engine struct {
	api      *apiClient
	cfg      config
	stateDir string
	log      *logger
	running  sync.WaitGroup
	reports  chan reportJob
	closing  chan struct{} // closed by wait: queued reports get one last try
	done     chan struct{}
	mu       sync.Mutex
	runErr   error
}

func newEngine(api *apiClient, cfg config, stateDir string, log *logger) (*engine, error) {
	if err := os.MkdirAll(stateDir, 0700); err != nil {
		return nil, err
	}
	e := &engine{api: api, cfg: cfg, stateDir: stateDir, log: log, reports: make(chan reportJob, reportQueueSize), closing: make(chan struct{}), done: make(chan struct{})}
	go e.sendReports()
	return e, nil
}

func (e *engine) wait() {
	e.running.Wait()
	close(e.closing)
	close(e.reports)
	<-e.done
}

func (e *engine) result() error {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.runErr
}

func (e *engine) recordError(err error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.runErr == nil {
		e.runErr = err
	}
}

func (e *engine) writeLog(kind, message string, fields map[string]any) {
	if e.log != nil {
		e.log.write(kind, message, fields)
	}
}

func matchesRoute(f filters, ev event) bool {
	client := ev.ClientID
	if client == "" {
		client = "company"
	}
	explicit := slices.Contains(f.Events, ev.Type)
	suspicion := ev.Type == "monitor.suspected" || ev.Type == "monitor.suspicion_cleared"
	return (explicit || (len(f.Events) == 0 && !suspicion)) &&
		(len(f.Clients) == 0 || slices.Contains(f.Clients, client)) &&
		(len(f.Monitors) == 0 || slices.Contains(f.Monitors, ev.MonitorID))
}

func matchesTags(want, have []string) bool {
	for _, tag := range want {
		if slices.Contains(have, tag) {
			return true
		}
	}
	return len(want) == 0
}

func eligibility(h handlerConfig, d delivery, now time.Time) string {
	switch {
	// notify only tells the person at this machine and needs no role.
	case h.Type != "notify" && d.Acting != nil && !d.Acting():
		return "not_acting"
	case now.Sub(d.Event.CreatedAt) > h.MaxAge:
		return "too_old"
	}
	return ""
}

func (e *engine) fetchContext(ctx context.Context, incidentID string) (json.RawMessage, *string) {
	id, err := segment(incidentID)
	var raw json.RawMessage
	if err == nil {
		err = e.api.json(ctx, "GET", "/v1/incidents/"+id+"/context", nil, &raw)
	}
	if err != nil {
		message := err.Error()
		e.writeLog("context", "Incident context unavailable", map[string]any{"incident_id": incidentID, "reason": message})
		return nil, &message
	}
	return raw, nil
}

func (e *engine) handle(ctx context.Context, d delivery) error {
	if d.Received.IsZero() {
		d.Received = time.Now()
	}
	ev := d.Event
	var raw json.RawMessage
	var contextErr *string
	contextLoaded := false
	for _, h := range e.cfg.Handlers {
		if err := ctx.Err(); err != nil {
			return err
		}
		fields := map[string]any{"event_id": ev.ID, "handler": h.Name, "destination": h.destination()}
		if !matchesRoute(h.Filters, ev) {
			e.writeLog("filter", "Handler did not match event, client or monitor filters", fields)
			continue
		}
		if reason := eligibility(h, d, time.Now()); reason != "" {
			e.skip(ctx, h, d, reason)
			continue
		}
		var incident json.RawMessage
		var missing *string
		if h.WithContext && ev.IncidentID != "" {
			if !contextLoaded {
				raw, contextErr = e.fetchContext(ctx, ev.IncidentID)
				contextLoaded = true
			}
			incident, missing = raw, contextErr
		}
		tags := ev.Tags
		if len(tags) == 0 && incident != nil {
			tags = contextTags(incident, ev.MonitorID)
		}
		if !matchesTags(h.Filters.Tags, tags) {
			e.writeLog("filter", "Handler did not match tag filters", fields)
			continue
		}
		if ev.Simulated && !h.AllowSimulated {
			e.skip(ctx, h, d, "simulated_not_allowed")
			continue
		}
		if reason := eligibility(h, d, time.Now()); reason != "" {
			e.skip(ctx, h, d, reason)
			continue
		}
		host := ev.TargetHost
		if host == "" {
			host = contextTargetHost(incident, ev.MonitorID)
		}
		if host == "" {
			host = ev.MonitorID
			fields["monitor_id"] = host
			e.writeLog("target", "Target host unavailable. Using monitor ID for cooldown", fields)
		}
		key := disturbanceKey(ev.ClientID, h.Name, host)
		store := protections(e.stateDir, h.Name)
		slot, reason, err := store.reserve(h, d, key)
		if err != nil {
			// A local fault, not a protocol skip: log it, report nothing.
			e.writeLog("state", "Cannot reserve handler run; handler not started", map[string]any{"handler": h.Name, "event_id": ev.ID, "error": err.Error()})
			e.recordError(failed(4, "handler %s could not read or save its run history: %v", h.Name, err))
			continue
		}
		if reason != "" {
			e.skip(ctx, h, d, reason)
			continue
		}
		pkg := handlerPackage{
			Version: 1, Event: ev.Raw, Context: incident, ContextError: missing, Runner: e.api.runner,
			Delivery:       packageDelivery{timestamp(d.Received), max(0, d.Received.Sub(ev.CreatedAt).Milliseconds()), d.Replay, ev.Simulated},
			DisturbanceKey: key, Handler: packageHandler{h.Name, h.Type},
		}
		e.running.Go(func() { e.execute(ctx, h, d, pkg, store, slot) })
	}
	return nil
}

func (e *engine) execute(parent context.Context, h handlerConfig, d delivery, pkg handlerPackage, store protectionStore, slot *os.File) {
	start := time.Now()
	body, err := json.Marshal(pkg)
	reason := eligibility(h, d, time.Now())
	if reason == "" && parent.Err() != nil {
		reason = "not_acting"
	}
	if reason != "" {
		if err := store.undo(d.Event.ID); err != nil {
			e.writeLog("state", "Could not release unused reservation", map[string]any{"handler": h.Name, "error": err.Error()})
		}
		slot.Close()
		e.skip(parent, h, d, reason)
		return
	}
	ctx, cancel := context.WithTimeout(parent, h.Timeout)
	code, outcome := -1, "failed"
	if err == nil {
		switch h.Type {
		case "exec":
			code, outcome = e.executeExec(ctx, h, d, body)
		case "notify":
			code, outcome = e.executeNotify(ctx, h, d)
		default:
			code, outcome = e.executeForward(ctx, h, body)
		}
	} else {
		e.writeLog("package", "Cannot encode package", map[string]any{"error": err.Error(), "handler": h.Name})
	}
	cancel()
	finish := time.Now()
	slot.Close()
	ms := finish.Sub(start).Milliseconds()
	r := e.report(h, d, "finished")
	r.StartedAt, r.FinishedAt, r.DurationMS = timestamp(start), timestamp(finish), &ms
	r.ExitCode, r.Outcome = &code, outcome
	e.writeLog("finished", "Handler executed", map[string]any{"handler": h.Name, "event_id": d.Event.ID, "outcome": outcome, "exit_code": code, "duration_ms": ms})
	if reportable(d) {
		e.queueReport(reportJob{parent, r})
	}
	if d.Replay && outcome != "succeeded" {
		exit := 1
		if outcome == "timeout" {
			exit = 2
		}
		e.recordError(failed(exit, "handler %s: %s (exit %d)", h.Name, outcome, code))
	}
}

// reportable says whether up4 can attach a run report to an incident. Events
// without an incident and simulated test events (their incident does not
// exist) stay in the local log only.
func reportable(d delivery) bool {
	return d.Event.IncidentID != "" && !d.Event.Simulated
}

func (e *engine) report(h handlerConfig, d delivery, stage string) runReport {
	r := e.api.runner
	return runReport{RunnerID: r.ID, RunnerName: r.Name, Host: r.Host, EventID: d.Event.ID, IncidentID: d.Event.IncidentID, Handler: h.Name, Kind: h.Type, Stage: stage}
}

func (e *engine) skip(ctx context.Context, h handlerConfig, d delivery, reason string) {
	message := "Handler skipped"
	if reason == "simulated_not_allowed" || reason == "dry_run" {
		message = "would run " + h.Name
	}
	e.writeLog("skipped", message, map[string]any{"handler": h.Name, "event_id": d.Event.ID, "destination": h.destination(), "reason": reason})
	// A replay preview reads only; a duplicate is the same event again.
	if (d.Preview && d.Replay) || reason == "duplicate" || !reportable(d) {
		return
	}
	r := e.report(h, d, "skipped")
	r.SkipReason = reason
	e.queueReport(reportJob{ctx, r})
}

const (
	// reportQueueSize holds the reports of a large outage: every handler
	// reports once for every affected monitor. A full queue drops the report
	// with a log line; handlers never wait for reporting, or max_age would
	// turn a delayed restart into a skipped one (Plan 116 R27).
	reportQueueSize = 1024
	// reportRetryWindow bounds how long one report is retried. The server
	// takes repeats harmlessly: runner, event, handler and stage identify a
	// report.
	reportRetryWindow = 10 * time.Minute
)

// reportRetryMinimum is the shortest pause after a rate limit; tests shorten it.
var reportRetryMinimum = time.Second

func (e *engine) queueReport(job reportJob) {
	select {
	case e.reports <- job:
	default:
		e.writeLog("report", "Run report dropped; too many reports are waiting", map[string]any{"event_id": job.report.EventID, "handler": job.report.Handler})
	}
}

// Serialize reports so a missing permission is diagnosed exactly once.
func (e *engine) sendReports() {
	defer close(e.done)
	disabled := false
	for job := range e.reports {
		if disabled {
			continue
		}
		if err := e.sendReport(job); err != nil {
			var remote *apiError
			if errors.As(err, &remote) && (remote.Status == 401 || remote.Status == 403) {
				e.writeLog("report", "Cannot send run reports with this key. Reporting requires runner.report.write on a write key", map[string]any{"error": err.Error()})
				disabled = true
			} else {
				e.writeLog("report", "Run report failed", map[string]any{"event_id": job.report.EventID, "handler": job.report.Handler, "error": err.Error()})
			}
		}
	}
}

// sendReport posts one report and retries it after a rate limit, a server
// error or a network error, until reportRetryWindow has passed, the delivery's
// context ends or the engine shuts down.
func (e *engine) sendReport(job reportJob) error {
	data, err := json.Marshal(job.report)
	if err != nil {
		return err
	}
	deadline := time.Now().Add(reportRetryWindow)
	for attempt := 0; ; attempt++ {
		ctx, cancel := context.WithTimeout(job.ctx, 15*time.Second)
		err = e.api.jsonOnce(ctx, http.MethodPost, "/v1/runner/runs", data, nil)
		cancel()
		delay, again := reportRetryDelay(err, attempt)
		if !again || time.Now().Add(delay).After(deadline) {
			return err
		}
		select {
		case <-e.closing:
			return err
		default:
		}
		timer := time.NewTimer(delay)
		select {
		case <-timer.C:
		case <-job.ctx.Done():
			timer.Stop()
			return err
		case <-e.closing:
			timer.Stop()
			return err
		}
	}
}

// reportRetryDelay says whether a failed report is sent again and after which
// pause: after a rate limit as the server's Retry-After says, after a server
// or network error with a pause that doubles up to 30 seconds.
func reportRetryDelay(err error, attempt int) (time.Duration, bool) {
	if err == nil {
		return 0, false
	}
	backoff := min(time.Second<<min(attempt, 5), 30*time.Second)
	var remote *apiError
	var network *url.Error
	switch {
	case errors.As(err, &remote) && remote.Status == http.StatusTooManyRequests:
		return max(remote.RetryAfter, reportRetryMinimum), true
	case errors.As(err, &remote) && remote.Status >= 500:
		return max(remote.RetryAfter, backoff), true
	case errors.As(err, &network):
		return backoff, true
	}
	return 0, false
}
