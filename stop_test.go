package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

// A script runs `up4 wait … && next`; a stopped wait must not let it go on.
// Only up4 listen, the service that runs until it is stopped, ends with 0.
func TestStoppedCommandsFailExceptListen(t *testing.T) {
	isolatedLocations(t)
	t.Setenv("UP4_API_KEY", "pls_stop")
	streaming := make(chan struct{}, 8)
	server := newFakeServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/incidents/incident-one":
			io.WriteString(w, `{"data":{"id":"incident-one","status":"open"}}`)
		case "/v1/monitors/monitor-one/check":
			io.WriteString(w, `{"data":{"queued":true,"check_request_id":"request-one","regions":["eu"]}}`)
		case "/v1/monitors/monitor-one/checks/request-one":
			io.WriteString(w, `{"data":{"state":"pending"}}`)
		case "/v1/runner/stream":
			w.Header().Set("Content-Type", "text/event-stream")
			fmt.Fprintf(w, "event: hello\ndata: {\"protocol\":1,\"connection_id\":\"c\",\"server_time_ms\":%d}\n\n", time.Now().UnixMilli())
			w.(http.Flusher).Flush()
			streaming <- struct{}{}
			<-r.Context().Done()
		default:
			t.Errorf("unexpected request: %s", r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	t.Setenv("UP4_API_URL", server.URL)
	config := configFileForTest(t, "handlers:\n  - name: local\n    type: exec\n    command: [/bin/true]\n")
	logFile := filepath.Join(t.TempDir(), "log.jsonl")

	cases := []struct {
		name string
		args []string
		sig  syscall.Signal
		code int
		text string
	}{
		{"wait, Ctrl+C", []string{"wait", "incident-one", "--interval", "1s"}, syscall.SIGINT, 130, "wait stopped by Ctrl+C"},
		{"wait, SIGTERM", []string{"wait", "incident-one", "--interval", "1s"}, syscall.SIGTERM, 143, "wait stopped by SIGTERM"},
		{"check --wait, SIGTERM", []string{"check", "monitor-one", "--now", "--wait"}, syscall.SIGTERM, 143, "check stopped by SIGTERM"},
		{"listen, SIGTERM", []string{"listen", "--config", config, "--log-file", logFile}, syscall.SIGTERM, 0, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancelCause(t.Context())
			defer cancel(nil)
			done := make(chan error, 1)
			go func() { done <- run(ctx, tc.args, nil, io.Discard, io.Discard) }()
			if tc.args[0] == "listen" {
				select {
				case <-streaming:
				case err := <-done:
					t.Fatalf("listen ended before the stream: %v", err)
				case <-time.After(5 * time.Second):
					t.Fatal("listen did not connect")
				}
			} else {
				time.Sleep(300 * time.Millisecond)
			}
			cancel(stopSignal{sig: tc.sig})
			var err error
			select {
			case err = <-done:
			case <-time.After(5 * time.Second):
				t.Fatal("command did not stop")
			}
			if tc.code == 0 {
				// main treats a cancelled listen as a clean stop.
				if err != nil && !errors.Is(err, context.Canceled) {
					t.Fatalf("listen stop: %v", err)
				}
				return
			}
			if errors.Is(err, context.Canceled) || exitCode(err) != tc.code || !strings.Contains(fmt.Sprint(err), tc.text) {
				t.Fatalf("got %v (exit %d), want exit %d with %q", err, exitCode(err), tc.code, tc.text)
			}
		})
	}
}
