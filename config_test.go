package main

import (
	"errors"
	"net/http"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func configFileForTest(t *testing.T, yaml string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte(yaml), 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestHandlerConfigDefaultsAndFilters(t *testing.T) {
	t.Setenv("WORKFLOW_KEY", "signing-value")
	path := configFileForTest(t, `runner_name: agency-nas
handlers:
  - name: record
    type: exec
    command: [/bin/cat]
  - name: workflow
    type: forward
    url: http://workflow:5678/up4
    secret_env: WORKFLOW_KEY
    filters:
      events: [monitor.suspected]
      clients: [company]
      monitors: [m1]
      tags: [production]
    max_age: 12s
    timeout: 1s
    cooldown: 0s
    max_runs_per_hour: 2
    concurrency: 3
    allow_simulated: true
    with_context: false
`)
	cfg, err := loadConfig(path, false, true)
	if err != nil {
		t.Fatal(err)
	}
	a, b := cfg.Handlers[0], cfg.Handlers[1]
	if a.MaxAge != time.Minute || a.Timeout != 30*time.Second || a.Cooldown != time.Minute || a.AllowSimulated || !a.WithContext || a.Concurrency != 1 || a.MaxRunsPerHour != 60 || a.RunsOn != "one" || b.RunsOn != "one" || a.Lock != "" {
		t.Errorf("exec defaults = %+v", a)
	}
	if cfg.RunnerName != "agency-nas" || !cfg.wantsSuspicion() || b.Secret != "signing-value" || b.WithContext || !b.AllowSimulated || b.Cooldown != 0 || b.Concurrency != 3 {
		t.Error("explicit config values lost")
	}
	var out strings.Builder
	cfg.describe(&out)
	for _, want := range []string{"/bin/cat", "workflow:5678/up4", "max_age=12s", "timeout=1s", "cooldown=0s", "max_runs_per_hour=2", "concurrency=3", "allow_simulated=true", "with_context=false", "runs_on=one", "production", "company", "m1", "monitor.suspected"} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("config check missing %q", want)
		}
	}
	if strings.Contains(out.String(), b.Secret) {
		t.Error("config check printed the secret")
	}
}

func TestConfigRejectsInvalidHandlers(t *testing.T) {
	for name, body := range map[string]string{
		"unknown field":   " - {name: a, type: exec, command: [echo], with_contex: false}",
		"unknown filter":  " - {name: a, type: exec, command: [echo], filters: {client: [x]}}",
		"invalid type":    " - {name: a, type: run, command: [echo]}",
		"shell string":    " - {name: a, type: exec, command: 'echo value'}",
		"empty command":   " - {name: a, type: exec, command: []}",
		"duplicate":       " - {name: a, type: exec, command: [echo]}\n - {name: a, type: exec, command: [id]}",
		"concurrency":     " - {name: a, type: exec, command: [echo], concurrency: 0}",
		"timeout":         " - {name: a, type: exec, command: [echo], timeout: -1s}",
		"unsigned":        " - {name: a, type: forward, url: 'http://127.0.0.1/test'}",
		"both secrets":    " - {name: a, type: forward, url: 'https://workflow/', secret: x, secret_env: X}",
		"unset secret":    " - {name: a, type: forward, url: 'https://workflow/', secret_env: UP4_UNSET_TEST_SECRET}",
		"public forward":  " - {name: a, type: forward, url: 'http://203.0.113.4/test', secret: s}",
		"extra document":  " []\n---\nhandlers: []",
		"runs_on":         " - {name: a, type: exec, command: [echo], runs_on: twice}",
		"notify once":     " - {name: a, type: notify, runs_on: one}",
		"lock everywhere": " - {name: a, type: exec, command: [echo], runs_on: every, lock: web}",
		"lock name":       " - {name: a, type: exec, command: [echo], lock: ' web'}",
		"long hold":       " - {name: a, type: exec, command: [echo], timeout: 24h}",
	} {
		t.Run(name, func(t *testing.T) {
			path := configFileForTest(t, "handlers:\n"+body+"\n")
			if _, err := loadConfig(path, false, true); exitCode(err) != 4 {
				t.Fatalf("validation = %v", err)
			}
		})
	}
}

func TestEmptyConfigHasNoHandlers(t *testing.T) {
	for name, body := range map[string]string{
		"empty":         "",
		"comments only": "# handlers come later\n",
	} {
		t.Run(name, func(t *testing.T) {
			cfg, err := loadConfig(configFileForTest(t, body), false, true)
			if err != nil || len(cfg.Handlers) != 0 || cfg.RunnerName != "" {
				t.Fatalf("config = %+v, %v", cfg, err)
			}
		})
	}
	if _, err := loadConfig(configFileForTest(t, "---\nhandlers: []\n---\nhandlers: []\n"), false, true); exitCode(err) != 4 {
		t.Fatalf("two documents = %v", err)
	}
}

func TestLocalForwardRedirects(t *testing.T) {
	if !localIP(netip.MustParseAddr("fd00::2")) || !localIP(netip.MustParseAddr("192.168.1.2")) || localIP(netip.MustParseAddr("::ffff:203.0.113.4")) {
		t.Fatal("local IP classification")
	}
	var forwarded bool
	dest := newFakeServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		forwarded = r.Method == "POST" && r.Header.Get("X-Up4-Signature") == "test"
		w.WriteHeader(204)
	}))
	redirect := newFakeServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		to := dest.URL
		if r.URL.Path == "/outside" {
			to = "http://203.0.113.4/"
		}
		http.Redirect(w, r, to, 307)
	}))
	client := newForwardClient()
	defer client.CloseIdleConnections()
	for _, path := range []string{"/local", "/outside"} {
		req, err := http.NewRequestWithContext(t.Context(), "POST", redirect.URL+path, strings.NewReader("{}"))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("X-Up4-Signature", "test")
		r, err := client.Do(req)
		if r != nil {
			r.Body.Close()
		}
		if path == "/local" && (err != nil || !forwarded) {
			t.Fatalf("local redirect: %v", err)
		}
		if path == "/outside" && (err == nil || !strings.Contains(err.Error(), "private LAN")) {
			t.Fatalf("remote redirect: %v", err)
		}
	}
	if _, err := dialLocal(t.Context(), "tcp", "203.0.113.4:443"); err == nil || errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatal("dial did not reject non-local address before connecting")
	}
}

func TestLocalForwardAcceptsOverlayNetworks(t *testing.T) {
	for raw, ok := range map[string]bool{
		"http://127.0.0.1:5678/webhook":   true,
		"http://192.168.1.20/hook":        true,
		"http://100.101.102.103:5678/up4": true, // Tailscale
		"http://100.128.0.1/hook":         false,
		"http://203.0.113.4/hook":         false,
	} {
		if err := localForwardURL(raw); (err == nil) != ok {
			t.Errorf("localForwardURL(%q) = %v, want ok=%t", raw, err, ok)
		}
	}
}

func TestRunsOnAndLockGroup(t *testing.T) {
	cfg, err := loadConfig(configFileForTest(t, `handlers:
  - {name: restart-nginx, type: exec, command: [echo], lock: web}
  - {name: record, type: exec, command: [echo], runs_on: every}
  - {name: desk, type: notify, runs_on: every}
`), false, true)
	if err != nil {
		t.Fatal(err)
	}
	a, b, c := cfg.Handlers[0], cfg.Handlers[1], cfg.Handlers[2]
	if !a.once() || a.Lock != "web" || b.once() || c.once() {
		t.Fatalf("runs_on = %+v / %+v / %+v", a, b, c)
	}
	var out strings.Builder
	cfg.describe(&out)
	if !strings.Contains(out.String(), `runs_on=one lock="web"`) || !strings.Contains(out.String(), "runs_on=every") {
		t.Fatalf("config check:\n%s", out.String())
	}
}
