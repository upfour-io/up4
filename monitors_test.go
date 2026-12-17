package main

import (
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
)

func monitorListAPI(t *testing.T, clients func(w http.ResponseWriter)) (*apiClient, *int) {
	t.Helper()
	pages := 0
	api := testAPI(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/monitors":
			q := r.URL.Query()
			if q.Get("all_clients") != "true" || q.Get("limit") != "250" {
				t.Fatalf("query = %s", r.URL.RawQuery)
			}
			pages++
			if q.Get("cursor") == "" {
				io.WriteString(w, `{"data":[
					{"id":"m-shop","name":"Shop","url":"https://shop.nordwerk.example","monitor_type":"http","state":"UP","client_id":"c-nord"},
					{"id":"m-api","name":"api","url":"https://api.example.com","monitor_type":"http","state":"DOWN"},
					{"id":"m-db","name":"Database","monitor_type":"tcp","state":"UP","tcp_host":"db.alpen.example","tcp_port":5432,"client_id":"c-alpen","is_degraded":true}
				],"pagination":{"next_cursor":"p2","has_more":true,"limit":250}}`)
				return
			}
			if q.Get("cursor") != "p2" {
				t.Fatalf("cursor = %q", q.Get("cursor"))
			}
			io.WriteString(w, `{"data":[
				{"id":"m-dns","name":"Mail\nrecords","monitor_type":"dns","state":"PAUSED","dns_query":"nordwerk.example","dns_type":"MX","client_id":"c-nord"},
				{"id":"m-new","name":"Blog","url":"https://blog.example.com","monitor_type":"keyword","state":"UP","is_pending":true}
			],"pagination":{"next_cursor":null,"has_more":false,"limit":250}}`)
		case "/v1/clients":
			clients(w)
		default:
			t.Fatalf("path = %s", r.URL.Path)
		}
	}))
	return api, &pages
}

func TestMonitorListGroupsByClient(t *testing.T) {
	api, pages := monitorListAPI(t, func(w http.ResponseWriter) {
		io.WriteString(w, `{"data":[{"id":"c-nord","name":"Nordwerk"},{"id":"c-alpen","name":"alpenhof"}]}`)
	})
	var out strings.Builder
	if err := monitorListCommand(t.Context(), api, nil, &out); err != nil {
		t.Fatal(err)
	}
	if *pages != 2 {
		t.Fatalf("pages = %d, want 2", *pages)
	}
	text := out.String()
	order := []string{
		"Company (no client) (2)",
		"m-api", "down", "https://api.example.com",
		"m-new", "pending", "keyword",
		"alpenhof (1)",
		"m-db", "degraded", "tcp", "db.alpen.example:5432",
		"Nordwerk (2)",
		"m-dns", "paused", "Mail records", "nordwerk.example MX",
		"m-shop", "up", "https://shop.nordwerk.example",
	}
	at := 0
	for _, want := range order {
		i := strings.Index(text[at:], want)
		if i < 0 {
			t.Fatalf("missing %q after offset %d:\n%s", want, at, text)
		}
		at += i + len(want)
	}
	if strings.Contains(text, "not readable") {
		t.Fatalf("unexpected note:\n%s", text)
	}

	out.Reset()
	if err := monitorListCommand(t.Context(), api, []string{"--client", "nord"}, &out); err != nil {
		t.Fatal(err)
	}
	if text := out.String(); !strings.Contains(text, "Nordwerk (2)") || strings.Contains(text, "m-api") || strings.Contains(text, "m-db") {
		t.Fatalf("client filter:\n%s", text)
	}

	out.Reset()
	if err := monitorListCommand(t.Context(), api, []string{"--client", "none", "--json"}, &out); err != nil {
		t.Fatal(err)
	}
	var rows []monitorRow
	if err := json.Unmarshal([]byte(out.String()), &rows); err != nil || len(rows) != 2 || rows[0].ID != "m-api" || rows[0].ClientID != "" {
		t.Fatalf("json = %v %s", err, out.String())
	}
}

func TestMonitorListWithoutClientRead(t *testing.T) {
	api, _ := monitorListAPI(t, func(w http.ResponseWriter) {
		w.WriteHeader(http.StatusForbidden)
		io.WriteString(w, `{"error":{"code":"insufficient_scope","message":"Scope required","details":{"required_scope":"client.read"}}}`)
	})
	var out strings.Builder
	if err := monitorListCommand(t.Context(), api, nil, &out); err != nil {
		t.Fatal(err)
	}
	text := out.String()
	for _, want := range []string{"Client c-alpen (1)", "Client c-nord (2)", "Client names not readable with this key", "client.read"} {
		if !strings.Contains(text, want) {
			t.Errorf("lacks %q:\n%s", want, text)
		}
	}
}

func TestMonitorListWithoutClients(t *testing.T) {
	api := testAPI(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/monitors" {
			t.Fatalf("path = %s", r.URL.Path)
		}
		io.WriteString(w, `{"data":[{"id":"m-1","name":"Site","url":"https://example.com","monitor_type":"http","state":"UP"}],"pagination":{"has_more":false}}`)
	}))
	var out strings.Builder
	if err := monitorListCommand(t.Context(), api, nil, &out); err != nil {
		t.Fatal(err)
	}
	if text := out.String(); strings.Contains(text, "Company") || !strings.HasPrefix(text, "m-1  up  http  Site  https://example.com") {
		t.Fatalf("ungrouped list:\n%q", text)
	}
}
