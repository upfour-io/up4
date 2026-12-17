package main

import (
	"encoding/json"
	"slices"
	"testing"
	"time"
)

func TestParseEventDerivesIncidentMonitorHostAndTags(t *testing.T) {
	raw := json.RawMessage(`{"payload_version":2,"type":"incident.opened","id":"evt-1","created_at":"2026-11-19T12:00:00.123Z","client_id":"client-a","simulated":true,"data":{"incident":{"id":"inc-1"},"monitor":{"id":"mon-1","target":"https://status.example.test/path","tags":["production","web"]}}}`)
	ev, err := parseEvent(raw)
	if err != nil {
		t.Fatal(err)
	}
	if ev.ID != "evt-1" || ev.Type != "incident.opened" || ev.ClientID != "client-a" || !ev.Simulated {
		t.Fatalf("envelope = %#v", ev)
	}
	if ev.IncidentID != "inc-1" || ev.MonitorID != "mon-1" || ev.TargetHost != "status.example.test" {
		t.Fatalf("derived IDs/host = %#v", ev)
	}
	if len(ev.Tags) != 2 || ev.Tags[0] != "production" || ev.Tags[1] != "web" {
		t.Fatalf("tags = %#v", ev.Tags)
	}
	if !ev.CreatedAt.Equal(time.Date(2026, 11, 19, 12, 0, 0, 123000000, time.UTC)) {
		t.Fatalf("created_at = %v", ev.CreatedAt)
	}
	if string(ev.Raw) != string(raw) {
		t.Fatal("raw event was changed")
	}
}

// upfour sends created_at in whole seconds next to the precise created_at_ms.
func TestParseEventPrefersMillisecondsOverWholeSecondCreatedAt(t *testing.T) {
	ev, err := parseEvent(json.RawMessage(`{"type":"incident.opened","created_at":"2026-11-19T23:48:41Z","created_at_ms":1795132121398,"data":{}}`))
	if err != nil {
		t.Fatal(err)
	}
	if !ev.CreatedAt.Equal(time.UnixMilli(1795132121398).UTC()) {
		t.Fatalf("created_at = %v; want the created_at_ms time", ev.CreatedAt)
	}
	if _, err := parseEvent(json.RawMessage(`{"type":"incident.opened","created_at":"yesterday","created_at_ms":1795132121398,"data":{}}`)); err == nil {
		t.Fatal("an invalid created_at was accepted")
	}
}

func TestParseEventUsesMillisecondsAndAllowsSSECursorID(t *testing.T) {
	ev, err := parseEvent(json.RawMessage(`{"type":"incident.resolved","created_at_ms":1763553600123,"data":{}}`))
	if err != nil {
		t.Fatal(err)
	}
	if !ev.CreatedAt.Equal(time.UnixMilli(1763553600123).UTC()) {
		t.Fatalf("created_at_ms = %v", ev.CreatedAt)
	}
	if ev.ID != "" {
		t.Fatalf("unexpected id = %q", ev.ID)
	}
}

func TestParseEventRejectsMalformedEnvelope(t *testing.T) {
	for _, raw := range []string{`{`, `{"id":"e"}`, `{"type":"x","id":"e"}`} {
		if _, err := parseEvent(json.RawMessage(raw)); err == nil {
			t.Errorf("parseEvent(%s) accepted malformed input", raw)
		}
	}
}

func TestContextMonitorFollowsTheEventMonitor(t *testing.T) {
	raw := json.RawMessage(`{"context_version":1,"monitors":[
		{"id":"mon-1","target":"https://shop.example.test/health","tags":["shop"]},
		{"id":"mon-2","target":"db.example.test:5432","tags":["database","production"]}]}`)
	if host, tags := contextTargetHost(raw, "mon-1"), contextTags(raw, "mon-1"); host != "shop.example.test" || !slices.Equal(tags, []string{"shop"}) {
		t.Fatalf("mon-1: host %q tags %v", host, tags)
	}
	if host, tags := contextTargetHost(raw, "mon-2"), contextTags(raw, "mon-2"); host != "db.example.test:5432" || !slices.Equal(tags, []string{"database", "production"}) {
		t.Fatalf("mon-2: host %q tags %v", host, tags)
	}
	// Without a matching ID a grouped context names no single monitor.
	if host := contextTargetHost(raw, ""); host != "" {
		t.Fatalf("ambiguous context chose %q", host)
	}
	single := json.RawMessage(`{"monitors":[{"id":"mon-9","target":"https://only.example.test","tags":["only"]}]}`)
	if host := contextTargetHost(single, ""); host != "only.example.test" {
		t.Fatalf("single monitor: %q", host)
	}
}
