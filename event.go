package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/url"
	"strings"
	"time"
)

// event is the public-event envelope delivered by the runner stream. Raw is
// retained so a handler receives the exact event object sent by the API.
// Fields derived from data are conveniences for filtering and package
// metadata. They never change Raw.
type event struct {
	Raw         json.RawMessage
	ID          string
	Type        string
	AppURL      string
	CreatedAt   time.Time
	CreatedAtMS int64
	ClientID    string
	Simulated   bool
	Data        map[string]any
	IncidentID  string
	MonitorID   string
	TargetHost  string
	Tags        []string
}

// delivery is the unit passed from the stream reader to the handler engine.
// Replay marks up4 replay: with --run it acts without a lock, on purpose.
type delivery struct {
	Event        event
	Received     time.Time
	Replay       bool
	Preview      bool
	BufferWindow time.Duration
}

func parseEvent(raw json.RawMessage) (event, error) {
	var in struct {
		ID          string          `json:"id"`
		Type        string          `json:"type"`
		AppURL      string          `json:"app_url"`
		CreatedAt   string          `json:"created_at"`
		CreatedAtMS int64           `json:"created_at_ms"`
		ClientID    *string         `json:"client_id"`
		Simulated   bool            `json:"simulated"`
		Data        json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(raw, &in); err != nil {
		return event{}, fmt.Errorf("invalid event JSON: %w", err)
	}
	if strings.TrimSpace(in.Type) == "" {
		return event{}, fmt.Errorf("event type is missing")
	}
	created, err := parseEventTime(in.CreatedAt, in.CreatedAtMS)
	if err != nil {
		return event{}, fmt.Errorf("event %s has invalid created_at: %w", in.ID, err)
	}
	data := map[string]any{}
	if len(in.Data) != 0 && !bytes.Equal(bytes.TrimSpace(in.Data), []byte("null")) {
		if err := json.Unmarshal(in.Data, &data); err != nil {
			return event{}, fmt.Errorf("event %s has invalid data: %w", in.ID, err)
		}
	}
	clientID := ""
	if in.ClientID != nil {
		clientID = strings.TrimSpace(*in.ClientID)
	}
	e := event{
		Raw:         append(json.RawMessage(nil), raw...),
		ID:          in.ID,
		Type:        in.Type,
		AppURL:      in.AppURL,
		CreatedAt:   created,
		CreatedAtMS: in.CreatedAtMS,
		ClientID:    clientID,
		Simulated:   in.Simulated,
		Data:        data,
	}
	e.IncidentID = stringValue(data, "incident_id")
	e.MonitorID = stringValue(data, "monitor_id")
	e.TargetHost = targetHostFromMap(data)
	e.Tags = stringSlice(data["tags"])
	if monitor, ok := data["monitor"].(map[string]any); ok {
		if e.MonitorID == "" {
			e.MonitorID = stringValue(monitor, "id")
		}
		if e.TargetHost == "" {
			e.TargetHost = targetHostFromMap(monitor)
		}
		if len(e.Tags) == 0 {
			e.Tags = stringSlice(monitor["tags"])
		}
	}
	if e.IncidentID == "" {
		if incident, ok := data["incident"].(map[string]any); ok {
			e.IncidentID = stringValue(incident, "id")
		}
	}
	return e, nil
}

// parseEventTime prefers created_at_ms: upfour writes created_at in whole seconds,
// which made age_ms and max_age up to a second too old (Plan 116 S4).
func parseEventTime(value string, milliseconds int64) (time.Time, error) {
	var parsed time.Time
	if strings.TrimSpace(value) != "" {
		t, err := time.Parse(time.RFC3339Nano, value)
		if err != nil {
			return time.Time{}, err
		}
		parsed = t.UTC()
	}
	if milliseconds > 0 {
		return time.UnixMilli(milliseconds).UTC(), nil
	}
	if !parsed.IsZero() {
		return parsed, nil
	}
	return time.Time{}, fmt.Errorf("created_at is missing")
}

func stringValue(m map[string]any, key string) string {
	value, _ := m[key].(string)
	return strings.TrimSpace(value)
}

func stringSlice(value any) []string {
	items, ok := value.([]any)
	if !ok {
		if strings, ok := value.([]string); ok {
			return append([]string(nil), strings...)
		}
		return nil
	}
	result := make([]string, 0, len(items))
	for _, item := range items {
		if text, ok := item.(string); ok && strings.TrimSpace(text) != "" {
			result = append(result, strings.TrimSpace(text))
		}
	}
	return result
}

func targetHostFromMap(m map[string]any) string {
	for _, key := range []string{"target_host", "host", "hostname"} {
		if value := stringValue(m, key); value != "" {
			return value
		}
	}
	for _, key := range []string{"target", "url", "endpoint"} {
		value := stringValue(m, key)
		if value == "" {
			continue
		}
		if parsed, err := url.Parse(value); err == nil && parsed.Hostname() != "" {
			return parsed.Hostname()
		}
		return value
	}
	return ""
}

// contextMonitor picks the event's monitor from an incident context. Its
// monitors[] holds the incident monitor and, for a grouped incident, the
// members (docs/runner/CONTEXT.md), so the ID decides; a lone entry is the
// incident's own.
func contextMonitor(raw json.RawMessage, monitorID string) map[string]any {
	var doc struct {
		Monitors []map[string]any `json:"monitors"`
	}
	if len(raw) == 0 || json.Unmarshal(raw, &doc) != nil {
		return nil
	}
	for _, monitor := range doc.Monitors {
		if monitorID != "" && stringValue(monitor, "id") == monitorID {
			return monitor
		}
	}
	if len(doc.Monitors) == 1 {
		return doc.Monitors[0]
	}
	return nil
}

func contextTargetHost(raw json.RawMessage, monitorID string) string {
	if monitor := contextMonitor(raw, monitorID); monitor != nil {
		return targetHostFromMap(monitor)
	}
	return ""
}

func contextTags(raw json.RawMessage, monitorID string) []string {
	if monitor := contextMonitor(raw, monitorID); monitor != nil {
		return stringSlice(monitor["tags"])
	}
	return nil
}
