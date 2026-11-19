package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func newFakeServer(t *testing.T, h http.Handler) *httptest.Server {
	t.Helper()
	var err error
	for port := 46120; port <= 46129; port++ {
		var listener net.Listener
		listener, err = net.Listen("tcp4", fmt.Sprintf("127.0.0.1:%d", port))
		if err == nil {
			s := &httptest.Server{Listener: listener, Config: &http.Server{Handler: h}}
			s.Start()
			t.Cleanup(s.Close)
			return s
		}
	}
	t.Fatalf("cannot start a fake on ports 46120–46129: %v", err)
	return nil
}

func testAPI(t *testing.T, h http.Handler) *apiClient {
	t.Helper()
	server := newFakeServer(t, h)
	api := newAPI(server.URL, "pls_test", runnerIdentity{
		ID: "b82be747-6be0-4387-97eb-49cf9f7a873a", Name: "test-runner", Host: "nas.local", Version: version,
	})
	t.Cleanup(api.client.CloseIdleConnections)
	return api
}

func TestAPIErrorEnvelopesAndCredentials(t *testing.T) {
	for _, tc := range []struct {
		name, body, want string
		status, code     int
	}{
		{"stream", `{"error":{"code":"unauthorized","message":"API key was revoked"}}`, "unauthorized API key was revoked", 401, 3},
		{"insight", `{"error":{"code":"insufficient_scope","message":"Scope required","details":{"required_scope":"incident.insight.write"}}}`, "insufficient_scope Scope required (requires incident.insight.write)", 403, 3},
		{"visibility", `{"error":{"code":"not_found","message":"Monitor not found"}}`, "404 not_found Monitor not found", 404, 1},
		{"unparsable", `<html>bad gateway</html>`, "HTTP 502", 502, 5},
	} {
		t.Run(tc.name, func(t *testing.T) {
			api := testAPI(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("Authorization") != "Bearer pls_test" || r.UserAgent() != "up4-cli/"+version+" ("+runtime.GOOS+"/"+runtime.GOARCH+")" {
					t.Error("request missing credential or CLI identification")
				}
				w.WriteHeader(tc.status)
				io.WriteString(w, tc.body)
			}))
			err := api.json(t.Context(), "GET", "/v1/example", nil, nil)
			if exitCode(err) != tc.code || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error = %v (exit %d)", err, exitCode(err))
			}
		})
	}
}

func TestAPIRetriesOnlyReads(t *testing.T) {
	var count atomic.Int32
	api := testAPI(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if count.Add(1) == 1 {
			w.WriteHeader(503)
			return
		}
		io.WriteString(w, `{"data":{}}`)
	}))
	if err := api.json(t.Context(), "GET", "/v1/read", nil, nil); err != nil || count.Load() != 2 {
		t.Fatalf("GET = %v, %d attempts", err, count.Load())
	}
	count.Store(0)
	if err := api.json(t.Context(), "POST", "/v1/write", struct{}{}, nil); exitCode(err) != 5 || count.Load() != 1 {
		t.Fatalf("POST = %v, %d attempts", err, count.Load())
	}
}

func TestAPIRejectsRedirectAndOversizedContext(t *testing.T) {
	dest := newFakeServer(t, http.HandlerFunc(func(http.ResponseWriter, *http.Request) { t.Error("API credentials redirected") }))
	api := testAPI(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/context") {
			io.WriteString(w, `{"data":"`+strings.Repeat("x", 70000)+`"}`)
			return
		}
		http.Redirect(w, r, dest.URL, 307)
	}))
	if err := api.json(t.Context(), "POST", "/v1/runner/test", nil, nil); err == nil {
		t.Fatal("followed redirect")
	}
	if err := api.json(t.Context(), "GET", "/v1/incidents/i/context", nil, nil); err == nil || !strings.Contains(err.Error(), "exceeds") {
		t.Fatalf("oversized context = %v", err)
	}
}

func TestAPIUnwrapsDataEnvelope(t *testing.T) {
	api := testAPI(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/bare" {
			io.WriteString(w, `{"id":"x"}`)
			return
		}
		io.WriteString(w, `{"data":{"id":"evt-1","data":{"inner":true}}}`)
	}))
	var out struct {
		ID   string          `json:"id"`
		Data json.RawMessage `json:"data"`
	}
	if err := api.json(t.Context(), "GET", "/v1/runner/events/evt-1", nil, &out); err != nil || out.ID != "evt-1" || string(out.Data) != `{"inner":true}` {
		t.Fatalf("unwrap = %#v, %v", out, err)
	}
	if err := api.json(t.Context(), "GET", "/v1/bare", nil, &out); err == nil {
		t.Fatal("a response without the data envelope was accepted")
	}
}

func TestRetryAfterHeader(t *testing.T) {
	now := time.Date(2026, 11, 19, 12, 0, 0, 0, time.UTC)
	for value, want := range map[string]time.Duration{
		"3": 3 * time.Second, now.Add(time.Minute).Format(http.TimeFormat): time.Minute,
		"-1": 0, "broken": 0, now.Add(-time.Second).Format(http.TimeFormat): 0,
	} {
		if got := retryAfter(value, now); got != want {
			t.Errorf("retryAfter(%q) = %v, want %v", value, got, want)
		}
	}
	if exitCode(context.DeadlineExceeded) != 2 {
		t.Error("timeout exit code")
	}
}

func TestHeaderSafeKeepsOneLine(t *testing.T) {
	for in, want := range map[string]string{
		" nas.local ":        "nas.local",
		"evil\r\nX-Admin: 1": "evilX-Admin: 1",
		"":                   "",
		"büro-pc":            "büro-pc",
	} {
		if got := headerSafe(in); got != want {
			t.Fatalf("headerSafe(%q) = %q, want %q", in, got, want)
		}
	}
	if got := headerSafe(strings.Repeat("ä", 300)); len([]rune(got)) != 255 {
		t.Fatalf("headerSafe kept %d characters, want 255", len([]rune(got)))
	}
}
