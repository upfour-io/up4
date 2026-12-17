package main

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"time"
)

// R14: the way back. Each command is one request with the key's own rights;
// a missing scope comes back as the API's 403 with the scope it requires.

func incidentNoteCommand(ctx context.Context, api *apiClient, args []string, out io.Writer) error {
	fs := flags("incident note")
	notify := fs.Bool("notify", false, "also tell the incident's responders")
	if err := fs.Parse(reorderCommandArgs(args, nil)); err != nil {
		return failed(4, "invalid note options: %v", err)
	}
	if fs.NArg() < 2 {
		return failed(4, "usage: up4 incident note <incident-id> <text> [--notify]")
	}
	incidentID, err := segment(fs.Arg(0))
	if err != nil {
		return failed(4, "invalid incident ID: %v", err)
	}
	text := strings.TrimSpace(strings.Join(fs.Args()[1:], " "))
	if text == "" {
		return failed(4, "the note is empty")
	}
	body := struct {
		Message string `json:"message"`
		Notify  bool   `json:"notify"`
	}{text, *notify}
	if err := api.json(ctx, http.MethodPost, "/v1/incidents/"+incidentID+"/comments", body, nil); err != nil {
		return fmt.Errorf("adding the note: %w", err)
	}
	fmt.Fprintln(out, "Note added to incident", fs.Arg(0))
	return nil
}

func incidentAckCommand(ctx context.Context, api *apiClient, args []string, out io.Writer) error {
	fs := flags("incident ack")
	if err := parseFlags(fs, args, 1); err != nil {
		return failed(4, "usage: up4 incident ack <incident-id>")
	}
	incidentID, err := segment(fs.Arg(0))
	if err != nil {
		return failed(4, "invalid incident ID: %v", err)
	}
	if err := api.json(ctx, http.MethodPost, "/v1/incidents/"+incidentID+"/acknowledge", struct{}{}, nil); err != nil {
		return fmt.Errorf("acknowledging the incident: %w", err)
	}
	fmt.Fprintf(out, "Incident %s acknowledged\n", fs.Arg(0))
	return nil
}

func monitorPauseCommand(ctx context.Context, api *apiClient, command string, args []string, out io.Writer) error {
	fs := flags(command)
	until := fs.String("until", "", "resume at this RFC 3339 time")
	duration := fs.Duration("for", 0, "resume after this duration")
	if err := fs.Parse(reorderCommandArgs(args, map[string]bool{"until": true, "for": true})); err != nil {
		return failed(4, "invalid %s options: %v", command, err)
	}
	pause := command == "monitor pause"
	if fs.NArg() != 1 || (!pause && (*until != "" || *duration != 0)) {
		if pause {
			return failed(4, "usage: up4 monitor pause <monitor-id> [--for 30m | --until <RFC 3339 time>]")
		}
		return failed(4, "usage: up4 monitor resume <monitor-id>")
	}
	monitorID, err := segment(fs.Arg(0))
	if err != nil {
		return failed(4, "invalid monitor ID: %v", err)
	}
	var body any
	var resume *time.Time
	if pause {
		switch {
		case *until != "" && *duration != 0:
			return failed(4, "use either --for or --until")
		case *duration < 0:
			return failed(4, "--for must be positive")
		case *duration > 0:
			at := time.Now().Add(*duration).UTC().Truncate(time.Second)
			resume = &at
		case *until != "":
			at, err := time.Parse(time.RFC3339, *until)
			if err != nil {
				return failed(4, "--until needs an RFC 3339 time such as 2026-11-20T08:00:00Z")
			}
			resume = &at
		}
		body = struct {
			Until *time.Time `json:"until,omitempty"`
		}{resume}
	}
	path := "/v1/monitors/" + monitorID + "/resume"
	if pause {
		path = "/v1/monitors/" + monitorID + "/pause"
	}
	if err := api.json(ctx, http.MethodPost, path, body, nil); err != nil {
		if pause {
			return fmt.Errorf("pausing the monitor: %w", err)
		}
		return fmt.Errorf("resuming the monitor: %w", err)
	}
	switch {
	case !pause:
		fmt.Fprintln(out, "Monitor", fs.Arg(0), "resumed")
	case resume != nil:
		fmt.Fprintf(out, "Monitor %s paused until %s\n", fs.Arg(0), resume.Local().Format("2006-01-02 15:04 MST"))
	default:
		fmt.Fprintln(out, "Monitor", fs.Arg(0), "paused")
	}
	return nil
}

type incidentView struct {
	ID             string     `json:"id"`
	Title          string     `json:"title"`
	Cause          string     `json:"cause"`
	Status         string     `json:"status"`
	MonitorName    string     `json:"monitor_name"`
	HeartbeatName  string     `json:"heartbeat_name"`
	StartedAt      time.Time  `json:"started_at"`
	AcknowledgedAt *time.Time `json:"acknowledged_at"`
	ResolvedAt     *time.Time `json:"resolved_at"`
}

// --- Check-ins of scheduled jobs (R14 heartbeat ping, R30 up4 run) ---

var uuidPattern = regexp.MustCompile(`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`)

// pingTarget is where a check-in goes. The check-in URL is its own secret and
// never receives the API key: it may even live on another host.
type pingTarget struct {
	URL    string // without a result suffix
	Slug   string
	Secret string // signing secret, empty for unsigned jobs
	Signed bool   // the API says the job requires a signature
}

// resolvePingTarget accepts what the app shows for a job: its ID (needs a key
// with heartbeat.read), its check-in URL or its slug.
func resolvePingTarget(ctx context.Context, api *apiClient, base, ref string) (pingTarget, error) {
	ref = strings.TrimSpace(ref)
	secret := os.Getenv("UP4_HEARTBEAT_SECRET")
	if ref == "" {
		return pingTarget{}, failed(4, "name the scheduled job by its ID, check-in URL or slug")
	}
	if strings.HasPrefix(ref, "http://") || strings.HasPrefix(ref, "https://") {
		u, err := url.Parse(ref)
		if err != nil || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
			return pingTarget{}, failed(4, "use the check-in URL without credentials, query or fragment")
		}
		slug, ok := strings.CutPrefix(strings.TrimRight(u.Path, "/"), "/v1/heartbeat/")
		if !ok || slug == "" || strings.Contains(slug, "/") {
			return pingTarget{}, failed(4, "a check-in URL ends in /v1/heartbeat/<slug>")
		}
		u.Path = "/v1/heartbeat/" + slug
		return pingTarget{URL: u.String(), Slug: slug, Secret: secret}, nil
	}
	if uuidPattern.MatchString(ref) {
		if api == nil || api.key == "" {
			return pingTarget{}, failed(3, "a job ID needs an API key (up4 login or UP4_API_KEY); the check-in URL or slug works without one")
		}
		var job struct {
			Slug             string `json:"slug"`
			PingURL          string `json:"ping_url"`
			HasSigningSecret bool   `json:"has_signing_secret"`
			RunnerID         string `json:"runner_id"`
		}
		if err := api.json(ctx, http.MethodGet, "/v1/heartbeats/"+ref, nil, &job); err != nil {
			return pingTarget{}, fmt.Errorf("looking up the scheduled job: %w", err)
		}
		if job.RunnerID != "" {
			return pingTarget{}, failed(4, "this job is the offline alarm of a connected machine; upfour confirms it itself")
		}
		if job.Slug == "" {
			return pingTarget{}, failed(5, "the API returned the job without a slug")
		}
		target := pingTarget{URL: base + "/v1/heartbeat/" + url.PathEscape(job.Slug), Slug: job.Slug, Secret: secret, Signed: job.HasSigningSecret}
		if job.PingURL != "" {
			if u, err := url.Parse(job.PingURL); err == nil && (u.Scheme == "https" || u.Scheme == "http") {
				target.URL = strings.TrimRight(job.PingURL, "/")
			}
		}
		if target.Signed && target.Secret == "" {
			return pingTarget{}, failed(4, "this job only accepts signed check-ins; set UP4_HEARTBEAT_SECRET to its signing secret")
		}
		return target, nil
	}
	if strings.ContainsAny(ref, "/\\?#") || !printable(ref) || strings.ContainsRune(ref, ' ') {
		return pingTarget{}, failed(4, "%q is neither a job ID, a check-in URL nor a slug", ref)
	}
	return pingTarget{URL: base + "/v1/heartbeat/" + url.PathEscape(ref), Slug: ref, Secret: secret}, nil
}

// pingResult turns an exit code into the check-in suffix: none for success,
// the code for 1 to 255 and "fail" for anything else (a signal, no start).
func pingResult(exitCode int) string {
	switch {
	case exitCode == 0:
		return ""
	case exitCode >= 1 && exitCode <= 255:
		return strconv.Itoa(exitCode)
	}
	return "fail"
}

type pingResponse struct {
	Status    string `json:"status"`
	Reason    string `json:"reason"`
	Heartbeat string `json:"heartbeat"`
}

// sendPing posts one check-in, retrying a network error, a 429 or a 5xx up to
// three times like `curl --retry 3`. A second check-in for the same run only
// counts as one more sign of life.
func sendPing(ctx context.Context, client *http.Client, target pingTarget, result string) (pingResponse, error) {
	endpoint := target.URL
	if result != "" {
		endpoint += "/" + result
	}
	var last error
	for attempt := 0; attempt < 4; attempt++ {
		if attempt > 0 {
			if err := sleepWithContext(ctx, time.Duration(attempt)*time.Second); err != nil {
				return pingResponse{}, last
			}
		}
		response, retry, err := pingOnce(ctx, client, endpoint, target)
		if err == nil || !retry {
			return response, err
		}
		last = err
	}
	return pingResponse{}, last
}

func pingOnce(ctx context.Context, client *http.Client, endpoint string, target pingTarget) (pingResponse, bool, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, nil)
	if err != nil {
		return pingResponse{}, false, err
	}
	req.Header.Set("User-Agent", fmt.Sprintf("up4-cli/%s (%s/%s)", version, runtime.GOOS, runtime.GOARCH))
	req.Header.Set("Accept", "application/json")
	if target.Secret != "" {
		now := time.Now().Unix()
		mac := hmac.New(sha256.New, []byte(strings.TrimSpace(target.Secret)))
		fmt.Fprintf(mac, "%d.%s", now, target.Slug)
		req.Header.Set("X-Up4-Signature", fmt.Sprintf("t=%d,v1=%s", now, hex.EncodeToString(mac.Sum(nil))))
	}
	resp, err := client.Do(req)
	if err != nil {
		return pingResponse{}, ctx.Err() == nil || errors.Is(ctx.Err(), context.DeadlineExceeded), err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 16<<10))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		e := &apiError{Status: resp.StatusCode, RetryAfter: retryAfter(resp.Header.Get("Retry-After"), time.Now())}
		var payload struct {
			Error json.RawMessage `json:"error"`
		}
		if json.Unmarshal(raw, &payload) == nil && len(payload.Error) > 0 {
			var structured struct {
				Code    string `json:"code"`
				Message string `json:"message"`
			}
			var plain string
			if json.Unmarshal(payload.Error, &structured) == nil {
				e.Code, e.Message = structured.Code, structured.Message
			} else if json.Unmarshal(payload.Error, &plain) == nil {
				e.Message = plain
			}
		}
		switch {
		case resp.StatusCode == http.StatusUnauthorized:
			return pingResponse{}, false, failed(3, "the job only accepts signed check-ins; set UP4_HEARTBEAT_SECRET to its signing secret (%v)", e)
		case resp.StatusCode == http.StatusNotFound:
			return pingResponse{}, false, failed(1, "no active scheduled job with this check-in URL; it may be paused or deleted (%v)", e)
		}
		return pingResponse{}, resp.StatusCode == 429 || resp.StatusCode >= 500, e
	}
	var out pingResponse
	// Check-ins are a runtime route; tolerate both a bare and an enveloped answer.
	var envelope struct {
		Data json.RawMessage `json:"data"`
	}
	if json.Unmarshal(raw, &envelope) == nil && len(envelope.Data) > 0 {
		raw = envelope.Data
	}
	_ = json.Unmarshal(raw, &out)
	return out, false, nil
}

func pingClient() *http.Client {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.ResponseHeaderTimeout = 10 * time.Second
	return &http.Client{Transport: transport, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
}

func heartbeatPingCommand(ctx context.Context, api *apiClient, base string, args []string, out io.Writer) error {
	fs := flags("heartbeat ping")
	fail := fs.Bool("fail", false, "report a failed run")
	exitCode := fs.Int("exit-code", 0, "report this exit code; 1 to 255 count as a failure")
	if err := fs.Parse(reorderCommandArgs(args, map[string]bool{"exit-code": true})); err != nil {
		return failed(4, "invalid ping options: %v", err)
	}
	if fs.NArg() != 1 {
		return failed(4, "usage: up4 heartbeat ping <job-id | check-in URL | slug> [--fail | --exit-code N]")
	}
	if *exitCode < 0 || *exitCode > 255 {
		return failed(4, "--exit-code takes 0 to 255")
	}
	if *fail && *exitCode != 0 {
		return failed(4, "use either --fail or --exit-code")
	}
	target, err := resolvePingTarget(ctx, api, base, fs.Arg(0))
	if err != nil {
		return err
	}
	result := pingResult(*exitCode)
	if *fail {
		result = "fail"
	}
	response, err := sendPing(ctx, pingClient(), target, result)
	if err != nil {
		return fmt.Errorf("sending the check-in: %w", err)
	}
	describePing(out, response, result)
	return nil
}

func describePing(out io.Writer, response pingResponse, result string) {
	name := response.Heartbeat
	if name == "" {
		name = "the scheduled job"
	}
	switch {
	case response.Status == "ignored":
		fmt.Fprintf(out, "Check-in accepted but not counted (%s)\n", response.Reason)
	case result == "":
		fmt.Fprintf(out, "Check-in sent for %s\n", name)
	default:
		fmt.Fprintf(out, "Failed run reported for %s\n", name)
	}
}
