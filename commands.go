package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// testCommand plays a simulated incident on this machine's own stream: by
// default incident.opened and, two seconds later, incident.resolved for the
// same incident (R23); with --type only that one event. The API sends test
// events only to an already connected stream, so a 409 is surfaced as an
// actionable message instead of being retried.
func testCommand(ctx context.Context, api *apiClient, args []string, out io.Writer) error {
	fs := flags("test")
	eventType := fs.String("type", "", "send only this event type")
	monitorFlag := fs.String("monitor", "", "monitor ID")
	if err := fs.Parse(reorderCommandArgs(args, map[string]bool{"type": true, "monitor": true})); err != nil {
		return failed(4, "test: %v", err)
	}
	monitorID := strings.TrimSpace(*monitorFlag)
	switch {
	case fs.NArg() > 1, fs.NArg() == 1 && monitorID != "":
		return failed(4, "usage: up4 test [<monitor-id>] [--type incident.opened|incident.resolved]")
	case fs.NArg() == 1:
		monitorID = strings.TrimSpace(fs.Arg(0))
	}
	resolve := *eventType == ""
	if !resolve && *eventType != "incident.opened" && *eventType != "incident.resolved" {
		return failed(4, "invalid test type %q, want incident.opened or incident.resolved", *eventType)
	}
	sendType := *eventType
	if resolve {
		sendType = "incident.opened"
	}

	body := struct {
		RunnerID  string `json:"runner_id"`
		Type      string `json:"type"`
		MonitorID string `json:"monitor_id,omitempty"`
		Resolve   bool   `json:"resolve,omitempty"`
	}{RunnerID: api.runner.ID, Type: sendType, MonitorID: monitorID, Resolve: resolve}
	var response struct {
		EventID    string   `json:"event_id"`
		Delivered  bool     `json:"delivered"`
		IncidentID string   `json:"incident_id"`
		EventIDs   []string `json:"event_ids"`
	}
	if err := api.json(ctx, http.MethodPost, "/v1/runner/test", body, &response); err != nil {
		var remote *apiError
		if errors.As(err, &remote) && remote.Status == 409 && remote.Code == "runner_not_connected" {
			return failed(1, "runner_not_connected: start up4 listen on this machine with the same key, then repeat up4 test")
		}
		return fmt.Errorf("requesting test event: %w", err)
	}
	if !response.Delivered {
		return failed(1, "runner_not_connected: no matching up4 listen stream is connected")
	}
	if response.EventID == "" {
		return failed(5, "test event was accepted without an event ID")
	}
	if resolve && len(response.EventIDs) == 2 {
		fmt.Fprintf(out, "Test incident %s played: incident.opened %s, incident.resolved %s\n", response.IncidentID, response.EventIDs[0], response.EventIDs[1])
		fmt.Fprintln(out, "Simulated: no incident in upfour, nobody alerted, no cost.")
		return nil
	}
	fmt.Fprintf(out, "Test event queued: %s (%s)\n", response.EventID, sendType)
	if resolve {
		fmt.Fprintln(out, "This server sent only incident.opened; it cannot play the resolution yet.")
	}
	return nil
}

// checkCommand queues an immediate check and, when requested, waits for all
// regional results. The POST is intentionally made once. Polling is safe and
// bounded by the caller's timeout and context.
func checkCommand(ctx context.Context, api *apiClient, args []string, out io.Writer) error {
	fs := flags("check")
	now := fs.Bool("now", false, "queue an immediate check")
	wait := fs.Bool("wait", false, "wait for regional results")
	timeout := fs.Duration("timeout", 60*time.Second, "maximum time to wait")
	if err := fs.Parse(reorderCommandArgs(args, map[string]bool{"timeout": true})); err != nil {
		return failed(4, "invalid check options: %v", err)
	}
	if fs.NArg() != 1 {
		return failed(4, "usage: up4 check <monitor-id> --now [--wait] [--timeout 60s]")
	}
	if !*now {
		return failed(4, "check requires --now")
	}
	if *timeout <= 0 {
		return failed(4, "timeout must be greater than zero")
	}
	monitorID, err := segment(fs.Arg(0))
	if err != nil {
		return failed(4, "invalid monitor ID: %v", err)
	}

	if *wait {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, *timeout)
		defer cancel()
	}

	var queued struct {
		Queued       bool     `json:"queued"`
		CheckRequest string   `json:"check_request_id"`
		Regions      []string `json:"regions"`
	}
	if err := api.json(ctx, http.MethodPost, "/v1/monitors/"+monitorID+"/check", nil, &queued); err != nil {
		return fmt.Errorf("queueing check: %w", err)
	}
	if !queued.Queued {
		return failed(5, "server did not queue the check")
	}
	if !*wait {
		fmt.Fprintf(out, "Check queued for %s", monitorID)
		if len(queued.Regions) > 0 {
			fmt.Fprintf(out, " (%s)", strings.Join(queued.Regions, ", "))
		}
		fmt.Fprintln(out)
		return nil
	}
	if queued.CheckRequest == "" {
		return failed(5, "server did not return a check request ID")
	}
	requestID, err := segment(queued.CheckRequest)
	if err != nil {
		return failed(5, "server returned an invalid check request ID")
	}

	path := "/v1/monitors/" + monitorID + "/checks/" + requestID
	for {
		var status checkStatusResponse
		if err := api.json(ctx, http.MethodGet, path, nil, &status); err != nil {
			if errors.Is(err, context.DeadlineExceeded) || errors.Is(ctx.Err(), context.DeadlineExceeded) {
				return failed(2, "timed out waiting for check results")
			}
			return fmt.Errorf("reading check results: %w", err)
		}
		switch strings.ToLower(status.State) {
		case "done":
			printCheckResults(out, status.Results)
			return validateCheckResults(status, queued.Regions)
		case "expired":
			return failed(2, "check request expired before results were available")
		case "pending":
			if err := sleepWithContext(ctx, time.Second); err != nil {
				if errors.Is(err, context.DeadlineExceeded) || errors.Is(ctx.Err(), context.DeadlineExceeded) {
					return failed(2, "timed out waiting for check results")
				}
				return err
			}
		default:
			return failed(5, "server returned unknown check state %q", status.State)
		}
	}
}

type checkStatusResponse struct {
	State   string        `json:"state"`
	Up      *bool         `json:"up"`
	Results []checkResult `json:"results"`
}

type checkResult struct {
	Region         string `json:"region"`
	Status         string `json:"status"`
	CheckedAt      string `json:"checked_at"`
	StatusCode     int    `json:"status_code"`
	ErrorClass     string `json:"error_class"`
	ResponseTimeMS int64  `json:"response_time_ms"`
}

func printCheckResults(out io.Writer, results []checkResult) {
	for _, result := range results {
		state := strings.ToLower(strings.TrimSpace(result.Status))
		if state == "" {
			state = "unknown"
		}
		fmt.Fprintf(out, "%s: %s", result.Region, state)
		if result.StatusCode != 0 {
			fmt.Fprintf(out, " (HTTP %d)", result.StatusCode)
		}
		if result.ResponseTimeMS != 0 {
			fmt.Fprintf(out, " %dms", result.ResponseTimeMS)
		}
		if result.ErrorClass != "" {
			fmt.Fprintf(out, " [%s]", result.ErrorClass)
		}
		fmt.Fprintln(out)
	}
}

func validateCheckResults(status checkStatusResponse, expected []string) error {
	if len(status.Results) == 0 {
		return errors.New("no regional results")
	}
	want := make(map[string]struct{}, len(expected))
	for _, region := range expected {
		region = strings.TrimSpace(region)
		if region != "" {
			want[region] = struct{}{}
		}
	}
	seen := make(map[string]struct{}, len(status.Results))
	for _, result := range status.Results {
		region := strings.TrimSpace(result.Region)
		if region == "" {
			return errors.New("a result has no region")
		}
		if _, duplicate := seen[region]; duplicate {
			return fmt.Errorf("duplicate result for region %s", region)
		}
		seen[region] = struct{}{}
		if len(want) > 0 {
			if _, known := want[region]; !known {
				return fmt.Errorf("unexpected region %s", region)
			}
		}
		if !strings.EqualFold(result.Status, "up") {
			if strings.EqualFold(result.Status, "down") {
				return failed(1, "region %s is down", region)
			}
			return fmt.Errorf("region %s has unknown status %q", region, result.Status)
		}
	}
	for region := range want {
		if _, present := seen[region]; !present {
			return fmt.Errorf("missing result for region %s", region)
		}
	}
	if status.Up != nil && !*status.Up {
		return failed(1, "aggregate check result is down")
	}
	return nil
}

// insightCommand writes an assessment to an incident. The origin is always
// the runner agent, carrying the configured name and host so the API timeline
// can distinguish it from a human or an internal upfour assessment.
func insightCommand(ctx context.Context, api *apiClient, args []string, out io.Writer) error {
	fs := flags("incident insight")
	headline := fs.String("headline", "", "headline")
	basis := fs.String("basis", "", "basis")
	var points stringListFlag
	fs.Var(&points, "point", "evidence point (repeatable)")
	if err := fs.Parse(reorderCommandArgs(args, map[string]bool{"headline": true, "point": true, "basis": true})); err != nil {
		return failed(4, "invalid insight options: %v", err)
	}
	if fs.NArg() != 1 {
		return failed(4, "usage: up4 incident insight <incident-id> --headline ... --point ... --basis ...")
	}
	incidentID, err := segment(fs.Arg(0))
	if err != nil {
		return failed(4, "invalid incident ID: %v", err)
	}
	if strings.TrimSpace(*headline) == "" {
		return failed(4, "--headline is required")
	}
	if strings.TrimSpace(*basis) == "" {
		return failed(4, "--basis is required")
	}
	if len(points) == 0 {
		return failed(4, "at least one --point is required")
	}

	body := struct {
		Headline string   `json:"headline"`
		Points   []string `json:"points"`
		Basis    string   `json:"basis"`
		Origin   struct {
			Kind string `json:"kind"`
			Name string `json:"name,omitempty"`
			Host string `json:"host,omitempty"`
		} `json:"origin"`
	}{Headline: strings.TrimSpace(*headline), Points: points, Basis: strings.TrimSpace(*basis)}
	body.Origin.Kind = "agent"
	body.Origin.Name = api.runner.Name
	body.Origin.Host = api.runner.Host
	var response struct {
		ID string `json:"id"`
	}
	if err := api.json(ctx, http.MethodPost, "/v1/incidents/"+incidentID+"/insights", body, &response); err != nil {
		return fmt.Errorf("writing incident insight: %w", err)
	}
	if response.ID == "" {
		return failed(5, "server created the insight without an ID")
	}
	fmt.Fprintf(out, "Insight created: %s\n", response.ID)
	return nil
}

type stringListFlag []string

func (f *stringListFlag) String() string { return strings.Join(*f, ",") }

func (f *stringListFlag) Set(value string) error {
	value = strings.TrimSpace(value)
	if value == "" {
		return errors.New("value cannot be empty")
	}
	*f = append(*f, value)
	return nil
}

// reorderCommandArgs permits the CLI's documented positional-first spelling,
// such as `check <monitor-id> --now --wait`. The standard flag package stops
// at the first positional argument, so move positionals behind flags while
// retaining flag values in their original order.
func reorderCommandArgs(args []string, valueFlags map[string]bool) []string {
	flags := make([]string, 0, len(args))
	positionals := make([]string, 0, len(args))
	for index := 0; index < len(args); index++ {
		arg := args[index]
		if arg == "--" {
			positionals = append(positionals, args[index+1:]...)
			break
		}
		if !strings.HasPrefix(arg, "-") || arg == "-" {
			positionals = append(positionals, arg)
			continue
		}
		flags = append(flags, arg)
		name, _, inline := strings.Cut(strings.TrimLeft(arg, "-"), "=")
		if valueFlags[name] && !inline && index+1 < len(args) {
			index++
			flags = append(flags, args[index])
		}
	}
	return append(append(flags, "--"), positionals...)
}
