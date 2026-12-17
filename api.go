package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"runtime"
	"strconv"
	"strings"
	"time"
	"unicode"
)

const defaultAPIURL = "https://app.upfour.io"

type runnerIdentity struct {
	ID      string `json:"id"`
	Name    string `json:"name"`
	Host    string `json:"host"`
	Version string `json:"cli_version"`
}

type apiClient struct {
	baseURL string
	key     string
	runner  runnerIdentity
	client  *http.Client
}

func apiURL(raw string) (string, error) {
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return "", failed(4, "use an http or https API URL without credentials, a query or a fragment")
	}
	return strings.TrimRight(u.String(), "/"), nil
}

func newAPI(base, key string, runner runnerIdentity) *apiClient {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.ResponseHeaderTimeout = 15 * time.Second
	return &apiClient{baseURL: base, key: key, runner: runner, client: &http.Client{
		Transport: transport,
		// These requests carry a credential and some contain private incident data.
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}
}

// IDs are opaque path segments, including in links derived from an event.
func segment(id string) (string, error) {
	if id == "" || id == "." || id == ".." || strings.ContainsAny(id, `/\`) || strings.IndexFunc(id, unicode.IsControl) >= 0 {
		return "", failed(4, "expected a single resource ID")
	}
	return url.PathEscape(id), nil
}

func (a *apiClient) request(ctx context.Context, method, path string, body io.Reader) (*http.Request, error) {
	if a.key == "" {
		return nil, failed(3, "no API key for %s. Run up4 login or set UP4_API_KEY", a.baseURL)
	}
	req, err := http.NewRequestWithContext(ctx, method, a.baseURL+path, body)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+a.key)
	req.Header.Set("User-Agent", fmt.Sprintf("up4-cli/%s (%s/%s)", version, runtime.GOOS, runtime.GOARCH))
	req.Header.Set("Accept", "application/json")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if strings.HasPrefix(path, "/v1/runner/") {
		req.Header.Set("X-Up4-Runner-ID", a.runner.ID)
		req.Header.Set("X-Up4-Runner-Name", a.runner.Name)
		// Shown under Connected machines; header values must stay on one line.
		if host := headerSafe(a.runner.Host); host != "" {
			req.Header.Set("X-Up4-Runner-Host", host)
		}
	}
	return req, nil
}

// headerSafe keeps printable characters only, at most 255 of them, as the
// server stores them.
func headerSafe(s string) string {
	out := make([]rune, 0, len(s))
	for _, r := range strings.TrimSpace(s) {
		if len(out) == 255 {
			break
		}
		if unicode.IsPrint(r) {
			out = append(out, r)
		}
	}
	return string(out)
}

func (a *apiClient) openStream(ctx context.Context, lastID string, suspected bool) (*http.Response, error) {
	path := "/v1/runner/stream"
	if suspected {
		path += "?suspected=1"
	}
	req, err := a.request(ctx, http.MethodGet, path, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "text/event-stream")
	if lastID != "" {
		req.Header.Set("Last-Event-ID", lastID)
	}
	resp, err := a.client.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		defer resp.Body.Close()
		return nil, responseError(resp)
	}
	return resp, nil
}

func (a *apiClient) json(ctx context.Context, method, path string, body, out any) error {
	var data []byte
	if body != nil {
		var err error
		data, err = json.Marshal(body)
		if err != nil {
			return err
		}
	}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()

	for attempt := 0; ; attempt++ {
		err := a.jsonOnce(ctx, method, path, data, out)
		if err == nil || method != http.MethodGet || attempt >= 2 || ctx.Err() != nil {
			return err
		}
		// Retrying an ambiguous POST could queue another check or publish another insight.
		var remote *apiError
		var network *url.Error
		delay := (200 * time.Millisecond) << attempt
		switch {
		case errors.As(err, &remote) && (remote.Status == 429 || remote.Status >= 500):
			delay = max(delay, remote.RetryAfter)
		case errors.As(err, &network):
		default:
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay):
		}
	}
}

func (a *apiClient) jsonOnce(ctx context.Context, method, path string, data []byte, out any) error {
	var body io.Reader
	if data != nil {
		body = bytes.NewReader(data)
	}
	req, err := a.request(ctx, method, path, body)
	if err != nil {
		return err
	}
	resp, err := a.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return responseError(resp)
	}
	limit := int64(1 << 20)
	if strings.HasSuffix(path, "/context") {
		// The server caps the context at 64 KiB; the envelope adds a few bytes.
		limit = 64<<10 + 1<<10
	}
	b, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if err != nil {
		return err
	}
	if int64(len(b)) > limit {
		return fmt.Errorf("API response exceeds %d bytes", limit)
	}
	if out == nil || resp.StatusCode == http.StatusNoContent {
		return nil
	}
	// A paginated list keeps its cursor next to the data.
	if page, ok := out.(*listPage); ok {
		if err := json.Unmarshal(b, page); err != nil || len(page.Data) == 0 {
			return fmt.Errorf("unexpected API response without a data envelope")
		}
		return nil
	}
	// Every public JSON answer is wrapped in {"data": ...}.
	var envelope struct {
		Data json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(b, &envelope); err != nil || len(envelope.Data) == 0 {
		return fmt.Errorf("unexpected API response without a data envelope")
	}
	if err := json.Unmarshal(envelope.Data, out); err != nil {
		return fmt.Errorf("invalid JSON in API response: %w", err)
	}
	return nil
}

type apiError struct {
	Status     int
	Code       string
	Message    string
	RetryAfter time.Duration
}

func (e *apiError) Error() string {
	parts := []string{fmt.Sprintf("HTTP %d", e.Status)}
	for _, s := range []string{e.Code, e.Message} {
		if s != "" {
			parts = append(parts, s)
		}
	}
	return strings.Join(parts, " ")
}

func responseError(resp *http.Response) error {
	e := &apiError{Status: resp.StatusCode, RetryAfter: retryAfter(resp.Header.Get("Retry-After"), time.Now())}
	// The public API error shape: {"error": {"code", "message", "details"}}.
	var payload struct {
		Error struct {
			Code    string `json:"code"`
			Message string `json:"message"`
			Details struct {
				Scope string `json:"required_scope"`
			} `json:"details"`
		} `json:"error"`
	}
	if json.NewDecoder(io.LimitReader(resp.Body, 16<<10)).Decode(&payload) != nil {
		return e
	}
	e.Code, e.Message = payload.Error.Code, payload.Error.Message
	if scope := payload.Error.Details.Scope; scope != "" {
		e.Message = strings.TrimSpace(e.Message + " (requires " + scope + ")")
	}
	return e
}

func retryAfter(value string, now time.Time) time.Duration {
	if sec, err := strconv.ParseInt(value, 10, 64); err == nil && sec >= 0 {
		return time.Duration(min(sec, math.MaxInt64/int64(time.Second))) * time.Second
	}
	if t, err := http.ParseTime(value); err == nil {
		return max(0, t.Sub(now))
	}
	return 0
}

type cliError struct {
	code int
	text string
}

func (e *cliError) Error() string { return e.text }

func failed(code int, format string, args ...any) error {
	return &cliError{code: code, text: fmt.Sprintf(format, args...)}
}

func exitCode(err error) int {
	var local *cliError
	var remote *apiError
	switch {
	case err == nil:
		return 0
	case errors.As(err, &local):
		return local.code
	case errors.As(err, &remote):
		switch {
		case remote.Status == 401 || remote.Status == 403:
			return 3
		case remote.Status >= 400 && remote.Status < 500 && remote.Status != 429 && remote.Status != 408:
			return 1
		}
	case errors.Is(err, context.DeadlineExceeded):
		return 2
	}
	return 5
}
