package main

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestExecReceivesPackageAndProtocolEnvironment(t *testing.T) {
	dir := t.TempDir()
	copyPath := filepath.Join(dir, "package.json")
	envPath := filepath.Join(dir, "environment.txt")
	script := "cat \"$UP4_PACKAGE_FILE\" > " + shellQuote(copyPath) + "; env | grep '^UP4_' > " + shellQuote(envPath)
	api := newAPI("http://127.0.0.1", "", runnerIdentity{ID: "runner-1", Name: "nas", Host: "nas.local", Version: "test"})
	e := &engine{api: api, cfg: config{}, stateDir: dir}
	h := handlerConfig{Name: "diagnose", Type: "exec", Command: []string{"/bin/sh", "-c", script}}
	d := delivery{Event: event{ID: "evt-1", Type: "incident.opened", IncidentID: "inc-1", MonitorID: "mon-1", ClientID: "client-1", Raw: []byte(`{"type":"incident.opened"}`)}, Received: time.Now().UTC()}
	body := []byte(`{"package_version":1,"event":{"id":"evt-1"}}`)
	if code, outcome := e.executeExec(context.Background(), h, d, body); code != 0 || outcome != "succeeded" {
		t.Fatalf("executeExec = %d/%s", code, outcome)
	}
	gotBody, err := os.ReadFile(copyPath)
	if err != nil {
		t.Fatalf("package copy: %v", err)
	}
	if string(gotBody) != string(body) {
		t.Fatalf("package = %q", gotBody)
	}
	env, err := os.ReadFile(envPath)
	if err != nil {
		t.Fatalf("environment: %v", err)
	}
	text := string(env)
	for _, want := range []string{"UP4_EVENT_ID=evt-1", "UP4_EVENT_TYPE=incident.opened", "UP4_INCIDENT_ID=inc-1", "UP4_MONITOR_ID=mon-1", "UP4_CLIENT_ID=client-1", "UP4_SIMULATED=false", "UP4_RUNNER_NAME=nas"} {
		if !strings.Contains(text, want) {
			t.Errorf("environment lacks %q: %s", want, text)
		}
	}
	if strings.Contains(text, "UP4_API_KEY") {
		t.Error("API key leaked into handler environment")
	}
}

func TestExecTimeoutKillsProcessGroup(t *testing.T) {
	api := newAPI("http://127.0.0.1", "", runnerIdentity{Name: "test"})
	e := &engine{api: api, cfg: config{}, stateDir: t.TempDir()}
	h := handlerConfig{Name: "slow", Type: "exec", Command: []string{"/bin/sh", "-c", "sleep 10"}}
	d := delivery{Event: event{ID: "evt-timeout", Type: "incident.opened", Raw: []byte(`{"type":"incident.opened"}`)}, Received: time.Now().UTC()}
	start := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	code, outcome := e.executeExec(ctx, h, d, nil)
	if outcome != "failed" && outcome != "timeout" {
		t.Fatalf("timeout outcome = %d/%s", code, outcome)
	}
	if time.Since(start) > 2*time.Second {
		t.Fatalf("timeout took %v", time.Since(start))
	}
}

func TestBoundedHandlerOutputDoesNotGrowWithoutLimit(t *testing.T) {
	var output boundedBuffer
	input := strings.Repeat("x", maxLocalHandlerOutput+1024)
	if n, err := output.Write([]byte(input)); err != nil || n != len(input) {
		t.Fatalf("bounded write = %d/%v", n, err)
	}
	if len(output.String()) != maxLocalHandlerOutput || !output.truncated {
		t.Fatalf("bounded output = %d bytes, truncated=%t", len(output.String()), output.truncated)
	}
}

func TestForwardUsesWebhookSignature(t *testing.T) {
	secret := "forward-secret"
	var gotBody []byte
	var gotSignature string
	server := newFakeServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotBody, _ = io.ReadAll(r.Body)
		gotSignature = r.Header.Get("X-Up4-Signature")
		w.WriteHeader(http.StatusNoContent)
	}))
	e := &engine{api: newAPI("http://127.0.0.1", "", runnerIdentity{}), cfg: config{}}
	h := handlerConfig{Name: "workflow", Type: "forward", URL: server.URL, Secret: secret}
	body := []byte(`{"package_version":1,"event":{"id":"evt-2"}}`)
	if code, outcome := e.executeForward(context.Background(), h, body); code != 0 || outcome != "succeeded" {
		t.Fatalf("executeForward = %d/%s", code, outcome)
	}
	if string(gotBody) != string(body) {
		t.Fatalf("forward body = %q", gotBody)
	}
	parts := strings.Split(gotSignature, ",")
	if len(parts) != 2 || !strings.HasPrefix(parts[0], "t=") || !strings.HasPrefix(parts[1], "v1=") {
		t.Fatalf("signature header = %q", gotSignature)
	}
	timestampText := strings.TrimPrefix(parts[0], "t=")
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write([]byte(timestampText + "."))
	_, _ = mac.Write(body)
	if want := hex.EncodeToString(mac.Sum(nil)); strings.TrimPrefix(parts[1], "v1=") != want {
		t.Fatalf("signature = %q, want %q", gotSignature, want)
	}
}

func shellQuote(value string) string {
	return "'" + strings.ReplaceAll(value, "'", "'\\''") + "'"
}
