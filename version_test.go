package main

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestVersionCheck(t *testing.T) {
	var status int
	var body, userAgent, auth string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		userAgent, auth = r.UserAgent(), r.Header.Get("Authorization")
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	}))
	defer server.Close()
	oldURL, oldVersion := latestReleaseURL, version
	defer func() { latestReleaseURL, version = oldURL, oldVersion }()
	latestReleaseURL = server.URL + "/cli/latest.json"
	t.Setenv("UP4_API_KEY", "pls_never_sent")

	for _, tc := range []struct {
		name, current, body string
		status, code        int
		text                string
	}{
		{"newer", "v0.1.0", `{"version":"v0.2.0","released":"2026-12-01"}`, 200, 0, "v0.2.0 is available (released 2026-12-01). upfour does not update itself"},
		{"same", "v0.2.0", `{"version":"v0.2.0","released":"2026-12-01"}`, 200, 0, "This is the latest release."},
		{"newer than published", "v0.3.0", `{"version":"v0.2.0"}`, 200, 0, "This is the latest release."},
		{"pre-release before release", "v0.2.0-rc.1", `{"version":"v0.2.0"}`, 200, 0, "v0.2.0 is available. upfour does not update itself"},
		{"development build", "dev", `{"version":"v0.2.0","released":"2026-12-01"}`, 200, 0, "This is a development build. The latest release is v0.2.0 (released 2026-12-01)."},
		{"commit without a release", "dev-ec84279277bb", `{"version":"v0.2.0"}`, 200, 0, "This is a development build. The latest release is v0.2.0."},
		{"bad date is dropped", "v0.1.0", `{"version":"v0.2.0","released":"soon"}`, 200, 0, "v0.2.0 is available. upfour"},
		{"no release yet", "v0.1.0", `not found`, 404, 0, "No release has been published yet."},
		{"server error", "v0.1.0", `oops`, 500, 5, ""},
		{"not a version", "v0.1.0", `{"version":"latest"}`, 200, 5, ""},
		{"not JSON", "v0.1.0", `<html>`, 200, 5, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			version, status, body = tc.current, tc.status, tc.body
			var out, stderr bytes.Buffer
			err := run(context.Background(), []string{"version", "--check"}, strings.NewReader(""), &out, &stderr)
			if got := exitCode(err); got != tc.code {
				t.Fatalf("exit %d, want %d (err %v)", got, tc.code, err)
			}
			if !strings.HasPrefix(out.String(), "up4 "+tc.current+"\n") || !strings.Contains(out.String(), tc.text) {
				t.Fatalf("output %q, want %q", out.String(), tc.text)
			}
			if auth != "" || !strings.HasPrefix(userAgent, "up4-cli/"+tc.current+" (") {
				t.Fatalf("request sent Authorization %q, User-Agent %q", auth, userAgent)
			}
		})
	}

	var out bytes.Buffer
	if err := run(context.Background(), []string{"version", "--now"}, strings.NewReader(""), &out, &out); exitCode(err) != 4 {
		t.Fatalf("unknown flag: exit %d", exitCode(err))
	}
}

func TestVersionWithoutCheckStaysOffline(t *testing.T) {
	oldURL := latestReleaseURL
	defer func() { latestReleaseURL = oldURL }()
	latestReleaseURL = "http://127.0.0.1:1/unreachable"
	var out bytes.Buffer
	if err := run(context.Background(), []string{"version"}, strings.NewReader(""), &out, &out); err != nil || out.String() != "up4 "+version+"\n" {
		t.Fatalf("up4 version: %v %q", err, out.String())
	}
}

// The recorded values are the ones go install and go build write.
func TestBuildVersion(t *testing.T) {
	for recorded, want := range map[string]string{
		"v1.2.3":                                    "v1.2.3",
		"v1.2.3-rc.1":                               "v1.2.3-rc.1",
		"v0.0.0-20261201142457-ec84279277bb":        "dev-ec84279277bb",
		"v1.2.4-0.20261201142457-ec84279277bb":      "dev-ec84279277bb",
		"v1.2.3-rc.1.0.20261201142457-ec84279277bb": "dev-ec84279277bb",
		"v1.2.3+dirty":                              "dev",
		"v1.2.3-rc.1+dirty":                         "dev",
		"v0.0.0-20261201142457-ec84279277bb+dirty":  "dev",
		"(devel)": "dev",
		"":        "dev",
	} {
		got := buildVersion(recorded)
		if got != want {
			t.Errorf("buildVersion(%q) = %q, want %q", recorded, got, want)
		}
		// upfour keeps the version of a request only up to this length.
		if len(got) > 32 {
			t.Errorf("buildVersion(%q) = %q is longer than 32 characters", recorded, got)
		}
	}
	if version == "" {
		t.Error("a build without -ldflags has no version")
	}
}

func TestCompareReleases(t *testing.T) {
	for _, tc := range []struct {
		a, b string
		want int
	}{
		{"v1.2.3", "v1.2.3", 0},
		{"1.2.3", "v1.2.3", 0},
		{"v1.2.3", "v1.10.0", -1},
		{"v2.0.0", "v1.99.99", 1},
		{"v1.0.0-rc.1", "v1.0.0", -1},
		{"v1.0.0-rc.2", "v1.0.0-rc.1", 1},
	} {
		if got := compareReleases(tc.a, tc.b); got != tc.want {
			t.Errorf("compareReleases(%s, %s) = %d, want %d", tc.a, tc.b, got, tc.want)
		}
	}
	for _, bad := range []string{"dev", "v1.2", "v1.2.3.4", "v01.2.3", "v1.-2.3", "", "v1.2.3+dirty", "v1.2.3-rc.1+dirty", "dev-ec84279277bb"} {
		if _, ok := parseRelease(bad); ok {
			t.Errorf("parseRelease(%q) accepted", bad)
		}
	}
}
