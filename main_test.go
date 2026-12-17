package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func isolatedLocations(t *testing.T) locations {
	t.Helper()
	t.Setenv("XDG_CONFIG_HOME", t.TempDir())
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	t.Setenv("UP4_API_KEY", "")
	t.Setenv("UP4_API_URL", "")
	t.Setenv("UP4_RUNNER_NAME", "")
	loc, err := userLocations()
	if err != nil {
		t.Fatal(err)
	}
	return loc
}

func TestLoginSourcesLogoutAndOriginIsolation(t *testing.T) {
	loc := isolatedLocations(t)
	base := "http://127.0.0.1:46124"
	t.Setenv("UP4_API_URL", base)
	file := filepath.Join(t.TempDir(), "key")
	if err := os.WriteFile(file, []byte("pls_file\n"), 0600); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		source, env, input, want string
		args                     []string
	}{
		{"prompt", "", "pls_prompt\n", "pls_prompt", []string{"login"}},
		{"env", "pls_env", "", "pls_env", []string{"login"}},
		{"file", "pls_env", "", "pls_file", []string{"login", "--key-file", file}},
	} {
		t.Run(tc.source, func(t *testing.T) {
			t.Setenv("UP4_API_KEY", tc.env)
			var stdout, stderr strings.Builder
			if err := run(t.Context(), tc.args, strings.NewReader(tc.input), &stdout, &stderr); err != nil {
				t.Fatal(err)
			}
			if strings.Contains(stdout.String()+stderr.String(), tc.want) {
				t.Fatal("key printed")
			}
			keyPath := loc.keyPath(base)
			info, err := os.Stat(keyPath)
			if err != nil || info.Mode().Perm() != 0600 {
				t.Fatalf("saved key mode: %v, %v", info, err)
			}
			t.Setenv("UP4_API_KEY", "")
			if got, err := loc.apiKey(base); err != nil || got != tc.want {
				t.Fatal("saved credential missing")
			}
			if got, err := loc.apiKey(defaultAPIURL); err != nil || got != "" {
				t.Fatal("credential was available for another API URL")
			}
		})
	}
	if err := run(t.Context(), []string{"logout"}, nil, io.Discard, io.Discard); err != nil {
		t.Fatal(err)
	}
	if got, err := loc.apiKey(base); err != nil || got != "" {
		t.Fatal("key survived logout")
	}
}

func TestMachineIDConcurrentFirstUseAndRestart(t *testing.T) {
	loc := isolatedLocations(t)
	var wg sync.WaitGroup
	ids := make(chan string, 20)
	for range cap(ids) {
		wg.Go(func() {
			id, err := machineIdentity(loc.state, "nas")
			if err != nil {
				t.Error(err)
				return
			}
			ids <- id.ID
		})
	}
	wg.Wait()
	close(ids)
	later, err := machineIdentity(loc.state, "")
	if err != nil || later.Name == "" || later.Host == "" || later.Version != version || len(later.ID) != 36 || later.ID[14] != '4' {
		t.Fatalf("persistent identity %+v, %v", later, err)
	}
	for id := range ids {
		if id != later.ID {
			t.Error("different identities for the same state directory")
		}
	}
}

func TestLocalCommandsAndHelpWorkWithoutLogin(t *testing.T) {
	loc := isolatedLocations(t)
	for _, tc := range []struct {
		args []string
		code int
		text string
	}{
		{[]string{"version"}, 0, "up4 "},
		{[]string{"check", "--help"}, 0, "counts as one check execution per region"},
		{[]string{"config", "init"}, 0, "your responsibility"},
		{[]string{"config", "check"}, 0, "No handlers configured"},
		{[]string{"config", "init"}, 4, ""},
		{[]string{"login", "--key-file"}, 4, ""},
		{[]string{"listen"}, 3, ""},
		{[]string{"test"}, 3, ""},
		{[]string{"check", "m", "--now"}, 3, ""},
		{[]string{"check", "m"}, 4, ""},
		{[]string{"unknown"}, 4, ""},
	} {
		var output strings.Builder
		err := run(t.Context(), tc.args, strings.NewReader(""), &output, &output)
		if exitCode(err) != tc.code || !strings.Contains(output.String(), tc.text) {
			t.Errorf("%q: %v output %q", tc.args, err, output.String())
		}
	}
	b, err := os.ReadFile(filepath.Join(loc.config, "config.yaml"))
	if err != nil || string(b) != exampleConfig {
		t.Fatal("config init did not preserve the example")
	}
}

func TestReplayCommandPreviewsAndRequiresRunFlag(t *testing.T) {
	isolatedLocations(t)
	t.Setenv("UP4_API_KEY", "pls_replay")
	var calls atomic.Int32
	receiver := newFakeServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var p struct {
			Version  int                   `json:"package_version"`
			Delivery struct{ Replay bool } `json:"delivery"`
		}
		if err := json.NewDecoder(r.Body).Decode(&p); err != nil || p.Version != 1 || !p.Delivery.Replay || r.Header.Get("X-Up4-Signature") == "" || r.Header.Get("Authorization") != "" {
			t.Error("incorrect replay package or headers")
		}
		calls.Add(1)
		w.WriteHeader(204)
	}))
	var results atomic.Int32
	server := newFakeServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/runner/events/event-one":
			fmt.Fprintf(w, `{"data":{"id":"event-one","created_at":"%s","type":"incident.opened","client_id":null,"simulated":false,"data":{"monitor_id":"m","incident":{"id":"incident-one"}}}}`, timestamp(time.Now()))
		case "/v1/incidents/incident-one/context":
			io.WriteString(w, `{"data":{"incident":{"id":"incident-one"}}}`)
		case "/v1/runner/runs":
			var report runReport
			if err := json.NewDecoder(r.Body).Decode(&report); err != nil || (report.Stage != "started" && report.Stage != "finished") {
				t.Errorf("run report %+v: %v", report, err)
			}
			if report.Stage == "finished" {
				results.Add(1)
			}
			created(w)
		default:
			t.Errorf("unexpected API request %s", r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	path := configFileForTest(t, "handlers:\n  - name: send\n    type: forward\n    url: "+receiver.URL+"\n    secret: key\n")
	args := []string{"--api-url", server.URL, "replay", "event-one", "--config", path}
	var output strings.Builder
	if err := run(t.Context(), args, nil, io.Discard, &output); err != nil || calls.Load() != 0 || results.Load() != 0 || !strings.Contains(output.String(), "would run") || !strings.Contains(output.String(), receiver.URL) {
		t.Fatalf("preview: %v, %s", err, output.String())
	}
	if err := run(t.Context(), append(args, "--run"), nil, io.Discard, &output); err != nil || calls.Load() != 1 || results.Load() != 1 {
		t.Fatalf("explicit execution: %v, receiver=%d results=%d\n%s", err, calls.Load(), results.Load(), output.String())
	}
}

func TestListenAndTargetedTestShareMachineIdentity(t *testing.T) {
	isolatedLocations(t)
	t.Setenv("UP4_API_KEY", "pls_live")
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	ready, send := make(chan string, 1), make(chan string, 1)
	server := newFakeServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/runner/stream":
			w.Header().Set("Content-Type", "text/event-stream")
			f := w.(http.Flusher)
			fmt.Fprintf(w, "event: hello\ndata: {\"protocol\":1,\"connection_id\":\"c\",\"server_time_ms\":%d}\n\n", time.Now().UnixMilli())
			f.Flush()
			id := r.Header.Get("X-Up4-Runner-ID")
			ready <- id
			select {
			case target := <-send:
				if id == "" || target != id {
					t.Error("test command targeted a different machine")
				}
			case <-r.Context().Done():
				return
			}
			fmt.Fprintf(w, "event: event\nid: sample\ndata: {\"id\":\"sample\",\"type\":\"incident.opened\",\"created_at\":\"%s\",\"simulated\":true,\"client_id\":null,\"data\":{}}\n\n", timestamp(time.Now()))
			f.Flush()
			// A simulated event has no incident in upfour, so the skip stays in
			// the local log and no run report follows.
			fmt.Fprint(w, "event: goodbye\ndata: {\"reason\":\"key_revoked\",\"message\":\"revoked\",\"retry\":false}\n\n")
		case "/v1/runner/test":
			var target struct {
				ID string `json:"runner_id"`
			}
			if err := json.NewDecoder(r.Body).Decode(&target); err != nil {
				t.Error(err)
			}
			send <- target.ID
			w.WriteHeader(202)
			io.WriteString(w, `{"data":{"event_id":"sample","delivered":true}}`)
		case "/v1/runner/acks":
			w.WriteHeader(204)
		case "/v1/runner/runs":
			t.Error("a simulated test event must not send a run report")
			w.WriteHeader(201)
			io.WriteString(w, `{"data":{"id":"skipped"}}`)
		default:
			t.Errorf("unexpected request: %s", r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	t.Setenv("UP4_API_URL", server.URL)
	path := configFileForTest(t, "handlers:\n  - name: local\n    type: exec\n    command: [/bin/false]\n")
	logPath := filepath.Join(t.TempDir(), "log.jsonl")
	done := make(chan error, 1)
	go func() {
		done <- run(ctx, []string{"listen", "--config", path, "--log-file", logPath}, nil, io.Discard, io.Discard)
	}()
	select {
	case <-ready:
	case err := <-done:
		t.Fatalf("listen before hello: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err := run(ctx, []string{"test"}, nil, io.Discard, io.Discard); err != nil {
		t.Fatal(err)
	}
	if err := <-done; exitCode(err) != 3 {
		t.Fatalf("listen exit: %v", err)
	}
	file, err := os.Open(logPath)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	var text strings.Builder
	scan := bufio.NewScanner(file)
	for scan.Scan() {
		var row struct{ Timestamp string }
		if err := json.Unmarshal(scan.Bytes(), &row); err != nil {
			t.Fatal(err)
		}
		if _, err := time.Parse("2006-01-02T15:04:05.000Z", row.Timestamp); err != nil {
			t.Fatal(err)
		}
		text.Write(scan.Bytes())
	}
	if err := scan.Err(); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"would run", "/bin/false", "max_age=1m0s", "Connected to upfour", "Received incident.opened", "goodbye"} {
		if !strings.Contains(text.String(), want) {
			t.Errorf("JSON-lines log missing %q", want)
		}
	}
}
