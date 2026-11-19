package main

import (
	"encoding/json"
	"io"
	"net/http"
	"reflect"
	"strings"
	"testing"
)

func TestReorderCommandArgsAllowsPositionalFirst(t *testing.T) {
	got := reorderCommandArgs([]string{"monitor-1", "--now", "--wait", "--timeout", "2s"}, map[string]bool{"timeout": true})
	want := []string{"--now", "--wait", "--timeout", "2s", "--", "monitor-1"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("reordered args = %#v, want %#v", got, want)
	}
}

func TestReorderCommandArgsKeepsInlineValues(t *testing.T) {
	got := reorderCommandArgs([]string{"incident-1", "--headline=DNS", "--point", "TTL 60", "--basis", "observed"}, map[string]bool{
		"headline": true,
		"point":    true,
		"basis":    true,
	})
	want := []string{"--headline=DNS", "--point", "TTL 60", "--basis", "observed", "--", "incident-1"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("reordered args = %#v, want %#v", got, want)
	}
}

func TestTestCommandSendsRunnerTargetAndReportsEvent(t *testing.T) {
	api := testAPI(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/v1/runner/test" {
			t.Fatalf("request = %s %s", r.Method, r.URL.Path)
		}
		if r.Header.Get("X-Up4-Runner-ID") != "b82be747-6be0-4387-97eb-49cf9f7a873a" || r.Header.Get("X-Up4-Runner-Name") != "test-runner" || r.Header.Get("X-Up4-Runner-Host") != "nas.local" {
			t.Fatal("runner identity headers missing")
		}
		var body struct {
			RunnerID  string `json:"runner_id"`
			Type      string `json:"type"`
			MonitorID string `json:"monitor_id"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Fatal(err)
		}
		if body.RunnerID != "b82be747-6be0-4387-97eb-49cf9f7a873a" || body.Type != "incident.resolved" || body.MonitorID != "monitor-1" {
			t.Fatalf("body = %+v", body)
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		io.WriteString(w, `{"data":{"event_id":"evt-1","delivered":true}}`)
	}))
	var out strings.Builder
	if err := testCommand(t.Context(), api, []string{"--type", "incident.resolved", "--monitor", "monitor-1"}, &out); err != nil {
		t.Fatalf("test command = %v", err)
	}
	if !strings.Contains(out.String(), "evt-1") {
		t.Fatalf("output = %q", out.String())
	}
}

func TestTestCommandReportsRunnerNotConnected(t *testing.T) {
	api := testAPI(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusConflict)
		io.WriteString(w, `{"error":{"code":"runner_not_connected","message":"No matching runner connection is online"}}`)
	}))
	var out strings.Builder
	err := testCommand(t.Context(), api, nil, &out)
	if exitCode(err) != 1 || !strings.Contains(err.Error(), "runner_not_connected") {
		t.Fatalf("error = %v (exit %d)", err, exitCode(err))
	}
}

func TestInsightCommandPostsRunnerOrigin(t *testing.T) {
	api := testAPI(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/v1/incidents/incident-1/insights" {
			t.Fatalf("request = %s %s", r.Method, r.URL.Path)
		}
		var body struct {
			Headline string   `json:"headline"`
			Points   []string `json:"points"`
			Basis    string   `json:"basis"`
			Origin   struct {
				Kind string `json:"kind"`
				Name string `json:"name"`
				Host string `json:"host"`
			} `json:"origin"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Fatal(err)
		}
		if body.Headline != "DNS changed" || !reflect.DeepEqual(body.Points, []string{"TTL 60", "two regions"}) || body.Basis != "observed" || body.Origin.Kind != "agent" || body.Origin.Name != "test-runner" || body.Origin.Host != "nas.local" {
			t.Fatalf("body = %+v", body)
		}
		w.WriteHeader(http.StatusCreated)
		io.WriteString(w, `{"data":{"id":"insight-1"}}`)
	}))
	var out strings.Builder
	args := []string{"incident-1", "--headline", "DNS changed", "--point", "TTL 60", "--point", "two regions", "--basis", "observed"}
	if err := insightCommand(t.Context(), api, args, &out); err != nil {
		t.Fatalf("insight command = %v", err)
	}
	if !strings.Contains(out.String(), "insight-1") {
		t.Fatalf("output = %q", out.String())
	}
}

func TestInsightCommandReadOnlyKeyExit(t *testing.T) {
	api := testAPI(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusForbidden)
		io.WriteString(w, `{"error":{"code":"read_only_api_key","message":"Read-only API keys cannot use write permissions"}}`)
	}))
	err := insightCommand(t.Context(), api, []string{"incident-1", "--headline", "x", "--point", "y", "--basis", "z"}, io.Discard)
	if exitCode(err) != 3 || !strings.Contains(err.Error(), "read_only_api_key") {
		t.Fatalf("error = %v (exit %d)", err, exitCode(err))
	}
}

func TestCheckCommandQueuesWithoutWaiting(t *testing.T) {
	var gets int
	api := testAPI(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			gets++
			return
		}
		if r.Method != http.MethodPost || r.URL.Path != "/v1/monitors/monitor-1/check" {
			t.Fatalf("request = %s %s", r.Method, r.URL.Path)
		}
		w.WriteHeader(http.StatusAccepted)
		io.WriteString(w, `{"data":{"queued":true,"check_request_id":"req-1","regions":["eu","us"]}}`)
	}))
	var out strings.Builder
	if err := checkCommand(t.Context(), api, []string{"monitor-1", "--now"}, &out); err != nil {
		t.Fatalf("check command = %v", err)
	}
	if gets != 0 || !strings.Contains(out.String(), "eu, us") {
		t.Fatalf("gets = %d output = %q", gets, out.String())
	}
}

func TestCheckCommandWaitsForEveryRegion(t *testing.T) {
	var polls int
	api := testAPI(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			w.WriteHeader(http.StatusAccepted)
			io.WriteString(w, `{"data":{"queued":true,"check_request_id":"req-1","regions":["eu","us"]}}`)
			return
		}
		polls++
		if polls == 1 {
			io.WriteString(w, `{"data":{"state":"pending","up":null,"results":[]}}`)
			return
		}
		io.WriteString(w, `{"data":{"state":"done","up":true,"results":[{"region":"eu","status":"up","response_time_ms":42},{"region":"us","status":"up","response_time_ms":51}]}}`)
	}))
	var out strings.Builder
	if err := checkCommand(t.Context(), api, []string{"monitor-1", "--now", "--wait", "--timeout", "2s"}, &out); err != nil {
		t.Fatalf("check command = %v", err)
	}
	if polls < 2 || !strings.Contains(out.String(), "eu: up") || !strings.Contains(out.String(), "us: up") {
		t.Fatalf("polls = %d output = %q", polls, out.String())
	}
}

func TestCheckCommandRejectsDownMissingAndUnknownResults(t *testing.T) {
	tests := []struct {
		name, body, want string
		code             int
	}{
		{name: "down", body: `{"state":"done","up":true,"results":[{"region":"eu","status":"down"}]}`, want: "down", code: 1},
		{name: "missing", body: `{"state":"done","up":true,"results":[{"region":"eu","status":"up"}]}`, want: "missing result", code: 5},
		{name: "unknown", body: `{"state":"done","up":true,"results":[{"region":"eu","status":"maybe"}]}`, want: "unknown status", code: 5},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			api := testAPI(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPost {
					w.WriteHeader(http.StatusAccepted)
					io.WriteString(w, `{"data":{"queued":true,"check_request_id":"req-1","regions":["eu","us"]}}`)
					return
				}
				io.WriteString(w, `{"data":`+test.body+`}`)
			}))
			err := checkCommand(t.Context(), api, []string{"monitor-1", "--now", "--wait", "--timeout", "2s"}, io.Discard)
			if exitCode(err) != test.code || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("error = %v (exit %d)", err, exitCode(err))
			}
		})
	}
}

func TestCheckCommandTimeoutAndExpired(t *testing.T) {
	tests := []struct {
		name, body string
		want       int
	}{
		{name: "pending timeout", body: `{"state":"pending","up":null,"results":[]}`, want: 2},
		{name: "expired", body: `{"state":"expired","up":null,"results":[]}`, want: 2},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			api := testAPI(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPost {
					w.WriteHeader(http.StatusAccepted)
					io.WriteString(w, `{"data":{"queued":true,"check_request_id":"req-1","regions":["eu"]}}`)
					return
				}
				io.WriteString(w, `{"data":`+test.body+`}`)
			}))
			err := checkCommand(t.Context(), api, []string{"monitor-1", "--now", "--wait", "--timeout", "30ms"}, io.Discard)
			if exitCode(err) != test.want {
				t.Fatalf("error = %v (exit %d), want %d", err, exitCode(err), test.want)
			}
		})
	}
}
