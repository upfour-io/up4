package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"sort"
	"strings"
	"time"

	"golang.org/x/term"
)

// R29: everyday commands. They read with the key's rights and need no stream.

type statusSnapshot struct {
	Monitors       map[string]int `json:"monitors,omitempty"`
	Jobs           map[string]int `json:"jobs,omitempty"`
	OpenIncidents  []incidentView `json:"open_incidents"`
	IncidentsTotal int            `json:"open_incidents_total"`
	Unavailable    []string       `json:"unavailable,omitempty"`
}

// loadStatus reads three overviews. A part the key may not read is named
// instead of failing the whole view.
func loadStatus(ctx context.Context, api *apiClient) (statusSnapshot, error) {
	var s statusSnapshot
	skip := func(part string, err error) error {
		var remote *apiError
		if errors.As(err, &remote) && remote.Status == http.StatusForbidden {
			s.Unavailable = append(s.Unavailable, part+": "+remote.Error())
			return nil
		}
		return fmt.Errorf("reading %s: %w", part, err)
	}
	if err := api.json(ctx, http.MethodGet, "/v1/monitors/summary", nil, &s.Monitors); err != nil {
		if err := skip("monitors", err); err != nil {
			return s, err
		}
	}
	var jobs []struct {
		Status string `json:"status"`
	}
	if err := api.json(ctx, http.MethodGet, "/v1/heartbeats", nil, &jobs); err != nil {
		if err := skip("scheduled jobs", err); err != nil {
			return s, err
		}
	} else {
		s.Jobs = map[string]int{}
		for _, job := range jobs {
			s.Jobs[strings.ToLower(job.Status)]++
		}
	}
	var incidents struct {
		Items []incidentView `json:"items"`
		Total int            `json:"total"`
	}
	if err := api.json(ctx, http.MethodGet, "/v1/incidents?status=open,acknowledged&per_page=20", nil, &incidents); err != nil {
		if err := skip("incidents", err); err != nil {
			return s, err
		}
	}
	s.OpenIncidents, s.IncidentsTotal = incidents.Items, max(incidents.Total, len(incidents.Items))
	if s.OpenIncidents == nil {
		s.OpenIncidents = []incidentView{}
	}
	return s, nil
}

// counts renders a state map in a fixed order, then any state upfour adds later.
func counts(m map[string]int, order []string) string {
	var parts []string
	seen := map[string]bool{}
	for _, key := range order {
		seen[key] = true
		if n := m[key]; n > 0 {
			parts = append(parts, fmt.Sprintf("%d %s", n, strings.ToLower(key)))
		}
	}
	var rest []string
	for key := range m {
		if !seen[key] && m[key] > 0 {
			rest = append(rest, key)
		}
	}
	sort.Strings(rest)
	for _, key := range rest {
		parts = append(parts, fmt.Sprintf("%d %s", m[key], strings.ToLower(key)))
	}
	if len(parts) == 0 {
		return "none"
	}
	return strings.Join(parts, " · ")
}

func renderStatus(w io.Writer, s statusSnapshot, now time.Time) {
	if s.Monitors != nil {
		fmt.Fprintf(w, "Monitors        %s\n", counts(s.Monitors, []string{"UP", "DEGRADED", "DOWN", "PENDING", "PAUSED"}))
	}
	if s.Jobs != nil {
		fmt.Fprintf(w, "Scheduled jobs  %s\n", counts(s.Jobs, []string{"up", "down", "pending", "paused"}))
	}
	if len(s.OpenIncidents) == 0 {
		if !hasPrefix(s.Unavailable, "incidents") {
			fmt.Fprintln(w, "No open incidents")
		}
	} else {
		fmt.Fprintf(w, "Open incidents (%d)\n", s.IncidentsTotal)
		for _, i := range s.OpenIncidents {
			name := firstNonEmpty(i.MonitorName, i.HeartbeatName, i.Title)
			line := fmt.Sprintf("  %s  %s", i.ID, oneLine(name))
			if cause := oneLine(i.Cause); cause != "" && cause != name {
				line += " · " + cause
			}
			line += fmt.Sprintf(" · %s for %s", i.Status, since(now.Sub(i.StartedAt)))
			fmt.Fprintln(w, line)
		}
		if s.IncidentsTotal > len(s.OpenIncidents) {
			fmt.Fprintf(w, "  … and %d more\n", s.IncidentsTotal-len(s.OpenIncidents))
		}
	}
	for _, part := range s.Unavailable {
		fmt.Fprintf(w, "Not readable with this key: %s\n", part)
	}
}

func hasPrefix(list []string, prefix string) bool {
	for _, s := range list {
		if strings.HasPrefix(s, prefix) {
			return true
		}
	}
	return false
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}

// oneLine keeps text from the API on one terminal line.
func oneLine(s string) string {
	return strings.Join(strings.FieldsFunc(s, func(r rune) bool { return r < 32 || r == 127 }), " ")
}

func since(d time.Duration) string {
	switch {
	case d < time.Minute:
		return "less than a minute"
	case d < time.Hour:
		return fmt.Sprintf("%d min", int(d.Minutes()))
	case d < 48*time.Hour:
		return fmt.Sprintf("%d h %d min", int(d.Hours()), int(d.Minutes())%60)
	}
	return fmt.Sprintf("%d days", int(d.Hours()/24))
}

func statusCommand(ctx context.Context, api *apiClient, args []string, out io.Writer) error {
	fs := flags("status")
	asJSON := fs.Bool("json", false, "print JSON")
	if err := parseFlags(fs, args, 0); err != nil {
		return err
	}
	s, err := loadStatus(ctx, api)
	if err != nil {
		return err
	}
	if *asJSON {
		enc := json.NewEncoder(out)
		enc.SetIndent("", "  ")
		return enc.Encode(s)
	}
	renderStatus(out, s, time.Now())
	return nil
}

// watchCommand redraws the status on a terminal every interval. Piped, it
// prints a new block only when something changed.
func watchCommand(ctx context.Context, api *apiClient, args []string, out io.Writer) error {
	fs := flags("watch")
	interval := fs.Duration("interval", 10*time.Second, "time between updates")
	if err := parseFlags(fs, args, 0); err != nil {
		return err
	}
	if *interval < 5*time.Second {
		return failed(4, "--interval must be at least 5s")
	}
	terminal := false
	if f, ok := out.(*os.File); ok {
		terminal = term.IsTerminal(int(f.Fd()))
	}
	last := ""
	for {
		s, err := loadStatus(ctx, api)
		now := time.Now()
		var view strings.Builder
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			fmt.Fprintf(&view, "Cannot read the status: %v\n", err)
		} else {
			renderStatus(&view, s, now)
		}
		switch {
		case terminal:
			fmt.Fprintf(out, "\x1b[H\x1b[2Jup4 · %s · every %s · Ctrl-C ends\n\n%s", now.Format("15:04:05"), *interval, view.String())
		case view.String() != last:
			fmt.Fprintf(out, "--- %s\n%s", now.Format(time.RFC3339), view.String())
		}
		last = view.String()
		if err := sleepWithContext(ctx, *interval); err != nil {
			return nil
		}
	}
}

// waitCommand lets a script see whether its intervention helped: it waits
// until the incident is resolved (or acknowledged) and exits 0, or exits 2
// when the time is up.
func waitCommand(ctx context.Context, api *apiClient, args []string, out io.Writer) error {
	fs := flags("wait")
	until := fs.String("until", "resolved", "resolved or acknowledged")
	timeout := fs.Duration("timeout", 10*time.Minute, "maximum time to wait")
	interval := fs.Duration("interval", 5*time.Second, "time between checks")
	if err := fs.Parse(reorderCommandArgs(args, map[string]bool{"until": true, "timeout": true, "interval": true})); err != nil {
		return failed(4, "invalid wait options: %v", err)
	}
	if fs.NArg() != 1 {
		return failed(4, "usage: up4 wait <incident-id> [--until resolved|acknowledged] [--timeout 10m]")
	}
	if *until != "resolved" && *until != "acknowledged" {
		return failed(4, "--until takes resolved or acknowledged")
	}
	if *timeout <= 0 || *interval < time.Second {
		return failed(4, "--timeout must be positive and --interval at least 1s")
	}
	incidentID, err := segment(fs.Arg(0))
	if err != nil {
		return failed(4, "invalid incident ID: %v", err)
	}
	ctx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()
	for {
		var incident incidentView
		err := api.json(ctx, http.MethodGet, "/v1/incidents/"+incidentID, nil, &incident)
		switch {
		case err == nil:
			if incident.ResolvedAt != nil || incident.Status == "resolved" {
				fmt.Fprintf(out, "Incident %s resolved at %s\n", fs.Arg(0), stamp(incident.ResolvedAt))
				return nil
			}
			if *until == "acknowledged" && (incident.AcknowledgedAt != nil || incident.Status == "acknowledged") {
				fmt.Fprintf(out, "Incident %s acknowledged at %s\n", fs.Arg(0), stamp(incident.AcknowledgedAt))
				return nil
			}
		case errors.Is(ctx.Err(), context.DeadlineExceeded):
		default:
			return fmt.Errorf("reading the incident: %w", err)
		}
		if err := sleepWithContext(ctx, *interval); err != nil {
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				return failed(2, "incident %s is not %s after %s", fs.Arg(0), *until, *timeout)
			}
			return err
		}
	}
}

func stamp(t *time.Time) string {
	if t == nil {
		return "an unknown time"
	}
	return t.Local().Format("15:04:05")
}
