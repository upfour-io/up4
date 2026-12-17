package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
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
	// ended, on the report of a handler's start, is set once that handler has
	// ended. Its result follows, so a start still waiting then costs no request.
	ended *atomic.Bool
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
	ran      bool     // a handler has started
	idle     []string // up4 replay: why each other handler did not start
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

// notRun keeps why a handler did not start. Only up4 replay reports it; the
// long-running listener would collect reasons without end.
func (e *engine) notRun(h handlerConfig, d delivery, reason string) {
	if !d.Replay {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	e.idle = append(e.idle, h.Name+": "+reason)
}

// replayed is the result of up4 replay --run: an error names why nothing ran,
// so a script never takes "nothing happened" for success.
func (e *engine) replayed(eventID string) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	switch {
	case e.runErr != nil || e.ran:
		return e.runErr
	case len(e.idle) == 0:
		return failed(1, "no handler ran for event %s: no handlers are configured", eventID)
	}
	return failed(1, "no handler ran for event %s (%s)", eventID, strings.Join(e.idle, "; "))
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

// eligibility says why a handler may not start for this event at now. up4
// replay picks the event by hand, so its age does not matter there.
func eligibility(h handlerConfig, d delivery, now time.Time) string {
	if !d.Replay && now.Sub(d.Event.CreatedAt) > h.MaxAge {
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
			e.notRun(h, d, "filters do not match")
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
			e.notRun(h, d, "filters do not match")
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
		lock := ""
		// up4 replay --run acts on purpose and takes no lock.
		if h.once() && !d.Replay {
			lock = lockKey(h, ev.ClientID, host, ev.Simulated)
		}
		run, reason, err := protections(e.stateDir, h.Name).reserve(h, d, key)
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
		e.running.Go(func() { e.execute(ctx, h, d, pkg, run, lock) })
	}
	return nil
}

// execute runs one admitted handler. lock is the lock key of a handler that
// runs on one machine only; empty for runs_on: every and up4 replay --run.
func (e *engine) execute(parent context.Context, h handlerConfig, d delivery, pkg handlerPackage, run *reservation, lock string) {
	token, lockMS := "", int64(-1)
	// release gives back everything taken for a run that does not start. The
	// lock goes first: while it is held, no other event could run anyway.
	release := func() {
		if token != "" {
			if err := e.endLock(parent, token, 0); err != nil {
				e.writeLog("lock", "Could not release the unused lock at upfour; it runs out on its own and upfour records this run as unknown", map[string]any{"handler": h.Name, "event_id": d.Event.ID, "error": err.Error()})
			}
		}
		if err := run.undo(); err != nil {
			e.writeLog("state", "Could not release unused reservation", map[string]any{"handler": h.Name, "error": err.Error()})
		}
	}
	// stopped says whether the handler may no longer start, and releases it.
	stopped := func() bool {
		if parent.Err() != nil {
			release()
			e.writeLog("skipped", "Handler not started; the CLI is stopping", map[string]any{"handler": h.Name, "event_id": d.Event.ID})
			if d.Replay {
				e.recordError(failed(1, "handler %s not started; the CLI is stopping", h.Name))
			}
			return true
		}
		if reason := eligibility(h, d, time.Now()); reason != "" {
			release()
			e.skip(parent, h, d, reason)
			return true
		}
		return false
	}
	if stopped() {
		return
	}
	if lock != "" {
		asked := time.Now()
		answer, err := e.takeLock(parent, h, d, lock)
		lockMS = time.Since(asked).Milliseconds()
		switch {
		case err != nil:
			release()
			message := "No lock from upfour; handler not started"
			var remote *apiError
			if errors.As(err, &remote) && (remote.Status == 401 || remote.Status == 403) {
				message = "No lock from upfour; handler not started. Locks require runner.report.write on this key; without it, set runs_on: every"
			}
			e.writeLog("lock", message, map[string]any{"handler": h.Name, "event_id": d.Event.ID, "error": err.Error()})
			e.skip(parent, h, d, "lock_unavailable")
			return
		case !answer.Acquired:
			// The reservation stays: the same event again is a duplicate here too.
			run.done()
			holder := "another machine"
			if answer.Holder != nil && answer.Holder.Name != "" {
				holder = answer.Holder.Name
			}
			message, fields := "Handled by "+holder, map[string]any{"handler": h.Name, "event_id": d.Event.ID, "reason": "running_elsewhere", "holder": holder}
			// An event that already ran leaves no lock to wait for.
			if answer.ExpiresAt.After(time.Now()) {
				message += "; lock held until " + answer.ExpiresAt.Local().Format("15:04:05")
				fields["lock_until"] = timestamp(answer.ExpiresAt)
			}
			e.writeLog("skipped", message, fields)
			return
		}
		token = answer.Token
		// The lock request can take longer than the event may still wait.
		if stopped() {
			return
		}
	}
	e.mu.Lock()
	e.ran = true
	e.mu.Unlock()
	start := time.Now()
	var ended atomic.Bool
	started := e.report(h, d, "started")
	started.StartedAt = timestamp(start)
	e.tell(d, reportJob{ctx: parent, report: started, ended: &ended})
	body, err := json.Marshal(pkg)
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
	ended.Store(true)
	run.done()
	if token != "" {
		if err := e.endLock(parent, token, h.Cooldown); err != nil {
			e.writeLog("lock", "Could not end the lock at upfour; it runs out on its own", map[string]any{"handler": h.Name, "event_id": d.Event.ID, "error": err.Error()})
		}
	}
	ms := finish.Sub(start).Milliseconds()
	r := e.report(h, d, "finished")
	r.StartedAt, r.FinishedAt, r.DurationMS = timestamp(start), timestamp(finish), &ms
	r.ExitCode, r.Outcome = &code, outcome
	fields := map[string]any{"handler": h.Name, "event_id": d.Event.ID, "outcome": outcome, "exit_code": code, "duration_ms": ms}
	if lockMS >= 0 {
		// The time the lock request added before the start (Plan 116 R24).
		fields["lock_ms"] = lockMS
	}
	e.writeLog("finished", "Handler executed", fields)
	e.tell(d, reportJob{ctx: parent, report: r})
	if d.Replay && outcome != "succeeded" {
		exit := 1
		if outcome == "timeout" {
			exit = 2
		}
		e.recordError(failed(exit, "handler %s: %s (exit %d)", h.Name, outcome, code))
	}
}

// reportable says whether upfour can attach a run report to an incident. Events
// without an incident and simulated test events (their incident does not
// exist) stay in the local log only.
func reportable(d delivery) bool {
	return d.Event.IncidentID != "" && !d.Event.Simulated
}

// tell queues a report unless upfour could not attach it to an incident.
func (e *engine) tell(d delivery, job reportJob) {
	if reportable(d) {
		e.queueReport(job)
	}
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
	e.notRun(h, d, reason)
	// A replay preview reads only; a duplicate is the same event again.
	if (d.Preview && d.Replay) || reason == "duplicate" {
		return
	}
	r := e.report(h, d, "skipped")
	r.SkipReason = reason
	e.tell(d, reportJob{ctx: ctx, report: r})
}

const (
	// reportQueueSize holds the reports of a large outage: every handler
	// reports its start and its result for every affected monitor. A full
	// queue drops the report with a log line; handlers never wait for
	// reporting, or max_age would turn a delayed restart into a skipped one
	// (Plan 116 R27).
	reportQueueSize = 2048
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
		if job.ended != nil && job.ended.Load() {
			return nil
		}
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
