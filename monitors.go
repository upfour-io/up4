package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"text/tabwriter"
)

// up4 monitor list: every monitor with its ID, grouped by client, so the IDs
// for `up4 check`, `up4 monitor pause` and handler filters are one command away.

type monitorRow struct {
	ID         string `json:"id"`
	Name       string `json:"name"`
	State      string `json:"state"`
	Type       string `json:"type"`
	Target     string `json:"target"`
	ClientID   string `json:"client_id,omitempty"`
	ClientName string `json:"client_name,omitempty"`
}

// apiMonitor holds the fields of GET /v1/monitors the list shows.
type apiMonitor struct {
	ID          string  `json:"id"`
	Name        string  `json:"name"`
	URL         string  `json:"url"`
	MonitorType string  `json:"monitor_type"`
	State       string  `json:"state"`
	IsPending   bool    `json:"is_pending"`
	IsDegraded  bool    `json:"is_degraded"`
	ClientID    *string `json:"client_id"`
	TCPHost     string  `json:"tcp_host"`
	TCPPort     *int    `json:"tcp_port"`
	DNSQuery    string  `json:"dns_query"`
	DNSType     string  `json:"dns_type"`
}

// listPage receives a whole cursor-paginated answer instead of only its data.
type listPage struct {
	Data       json.RawMessage `json:"data"`
	Pagination struct {
		NextCursor *string `json:"next_cursor"`
		HasMore    bool    `json:"has_more"`
	} `json:"pagination"`
}

// The API returns at most 250 monitors a page; 200 pages end a runaway loop.
const (
	monitorPageSize = 250
	monitorMaxPages = 200
)

func loadMonitors(ctx context.Context, api *apiClient) ([]apiMonitor, error) {
	var all []apiMonitor
	cursor := ""
	for page := 0; page < monitorMaxPages; page++ {
		q := url.Values{"all_clients": {"true"}, "limit": {strconv.Itoa(monitorPageSize)}}
		if cursor != "" {
			q.Set("cursor", cursor)
		}
		var p listPage
		if err := api.json(ctx, http.MethodGet, "/v1/monitors?"+q.Encode(), nil, &p); err != nil {
			return nil, err
		}
		var items []apiMonitor
		if err := json.Unmarshal(p.Data, &items); err != nil {
			return nil, fmt.Errorf("invalid monitor list: %w", err)
		}
		all = append(all, items...)
		if !p.Pagination.HasMore || p.Pagination.NextCursor == nil || *p.Pagination.NextCursor == "" {
			return all, nil
		}
		cursor = *p.Pagination.NextCursor
	}
	return nil, fmt.Errorf("monitor list did not end after %d pages", monitorMaxPages)
}

// loadClientNames maps client IDs to names. A key without client.read, or a
// Company without clients, still gets the list; note says why names are missing.
func loadClientNames(ctx context.Context, api *apiClient) (names map[string]string, note string, err error) {
	var clients []struct {
		ID   string `json:"id"`
		Name string `json:"name"`
	}
	if err := api.json(ctx, http.MethodGet, "/v1/clients?include_archived=true", nil, &clients); err != nil {
		var remote *apiError
		if errors.As(err, &remote) && remote.Status == http.StatusForbidden {
			return nil, "Client names not readable with this key: " + remote.Error(), nil
		}
		if errors.As(err, &remote) && remote.Status == http.StatusNotFound {
			return nil, "", nil
		}
		return nil, "", fmt.Errorf("reading clients: %w", err)
	}
	names = make(map[string]string, len(clients))
	for _, c := range clients {
		names[c.ID] = oneLine(c.Name)
	}
	return names, "", nil
}

func monitorState(m apiMonitor) string {
	switch {
	case strings.EqualFold(m.State, "PAUSED"):
		return "paused"
	case m.IsPending:
		return "pending"
	case strings.EqualFold(m.State, "DOWN"):
		return "down"
	case m.IsDegraded:
		return "degraded"
	}
	return strings.ToLower(m.State)
}

func monitorTarget(m apiMonitor) string {
	switch {
	case m.URL != "":
		return m.URL
	case m.TCPHost != "" && m.TCPPort != nil:
		return m.TCPHost + ":" + strconv.Itoa(*m.TCPPort)
	case m.TCPHost != "":
		return m.TCPHost
	case m.DNSQuery != "" && m.DNSType != "":
		return m.DNSQuery + " " + m.DNSType
	}
	return m.DNSQuery
}

func monitorRows(monitors []apiMonitor, names map[string]string) []monitorRow {
	rows := make([]monitorRow, 0, len(monitors))
	for _, m := range monitors {
		r := monitorRow{
			ID:     m.ID,
			Name:   oneLine(m.Name),
			State:  monitorState(m),
			Type:   strings.ToLower(m.MonitorType),
			Target: oneLine(monitorTarget(m)),
		}
		if m.ClientID != nil && *m.ClientID != "" {
			r.ClientID = *m.ClientID
			r.ClientName = names[r.ClientID]
		}
		rows = append(rows, r)
	}
	// Company-level monitors first, then clients by name, monitors by name.
	sort.SliceStable(rows, func(i, j int) bool {
		a, b := rows[i], rows[j]
		if (a.ClientID == "") != (b.ClientID == "") {
			return a.ClientID == ""
		}
		if ka, kb := clientSortKey(a), clientSortKey(b); ka != kb {
			return ka < kb
		}
		if na, nb := strings.ToLower(a.Name), strings.ToLower(b.Name); na != nb {
			return na < nb
		}
		return a.ID < b.ID
	})
	return rows
}

func clientSortKey(r monitorRow) string {
	if r.ClientName != "" {
		return strings.ToLower(r.ClientName) + "\x00" + r.ClientID
	}
	return "￿" + r.ClientID
}

// filterRows keeps one client: its exact ID, "none" for company-level
// monitors, or a case-insensitive part of its name.
func filterRows(rows []monitorRow, client string) []monitorRow {
	if client == "" {
		return rows
	}
	want := strings.ToLower(strings.TrimSpace(client))
	var kept []monitorRow
	for _, r := range rows {
		switch {
		case want == "none" && r.ClientID == "":
		case r.ClientID != "" && strings.EqualFold(r.ClientID, want):
		case r.ClientName != "" && strings.Contains(strings.ToLower(r.ClientName), want):
		default:
			continue
		}
		kept = append(kept, r)
	}
	return kept
}

func groupLabel(r monitorRow) string {
	switch {
	case r.ClientID == "":
		return "Company (no client)"
	case r.ClientName != "":
		return r.ClientName
	}
	return "Client " + r.ClientID
}

func renderMonitors(w io.Writer, rows []monitorRow) {
	grouped := false
	for _, r := range rows {
		if r.ClientID != "" {
			grouped = true
			break
		}
	}
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	indent := ""
	if grouped {
		indent = "  "
	}
	for i := 0; i < len(rows); {
		j := i
		for j < len(rows) && rows[j].ClientID == rows[i].ClientID {
			j++
		}
		if grouped {
			if i > 0 {
				fmt.Fprintln(tw)
			}
			fmt.Fprintf(tw, "%s (%d)\n", groupLabel(rows[i]), j-i)
		}
		for _, r := range rows[i:j] {
			fmt.Fprintf(tw, "%s%s\t%s\t%s\t%s\t%s\n", indent, r.ID, r.State, r.Type, r.Name, r.Target)
		}
		i = j
	}
	tw.Flush()
}

func monitorListCommand(ctx context.Context, api *apiClient, args []string, out io.Writer) error {
	fs := flags("monitor list")
	asJSON := fs.Bool("json", false, "print JSON")
	client := fs.String("client", "", "only this client: name, ID or none")
	if err := parseFlags(fs, args, 0); err != nil {
		return err
	}
	monitors, err := loadMonitors(ctx, api)
	if err != nil {
		return err
	}
	var names map[string]string
	note := ""
	for _, m := range monitors {
		if m.ClientID != nil && *m.ClientID != "" {
			if names, note, err = loadClientNames(ctx, api); err != nil {
				return err
			}
			break
		}
	}
	rows := filterRows(monitorRows(monitors, names), *client)
	if *asJSON {
		enc := json.NewEncoder(out)
		enc.SetIndent("", "  ")
		return enc.Encode(rows)
	}
	switch {
	case len(rows) == 0 && *client != "":
		fmt.Fprintf(out, "No monitors for client %q\n", *client)
	case len(rows) == 0:
		fmt.Fprintln(out, "No monitors")
	default:
		renderMonitors(out, rows)
	}
	if note != "" {
		fmt.Fprintln(out, note)
	}
	return nil
}
