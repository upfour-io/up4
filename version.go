package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"runtime"
	"runtime/debug"
	"strconv"
	"strings"
	"time"
)

// version names this build. Release archives set it with
// -ldflags "-X main.version=v1.2.3"; every other build takes it from what Go
// recorded, so go install knows its release too.
var version string

func init() {
	if version != "" {
		return
	}
	version = "dev"
	if info, ok := debug.ReadBuildInfo(); ok {
		version = buildVersion(info.Main.Version)
	}
}

// pseudoVersion is what Go records for a commit without a release tag, for
// example v0.0.0-20261201142457-ec84279277bb.
var pseudoVersion = regexp.MustCompile(`[-.][0-9]{14}-([0-9a-f]{12})$`)

// buildVersion keeps a release tag and shortens a commit without one to
// dev-<commit>. Anything else, such as a build with local changes, is dev.
func buildVersion(recorded string) string {
	if m := pseudoVersion.FindStringSubmatch(recorded); m != nil {
		return "dev-" + m[1]
	}
	if _, ok := parseRelease(recorded); !ok {
		return "dev"
	}
	return recorded
}

// latestReleaseURL is the file the release process publishes on the upfour
// website (scripts/release.sh writes it). up4 version --check sends no key and nothing
// about this machine beyond the request itself, and it never installs
// anything: an update stays the user's step.
var latestReleaseURL = "https://upfour.io/cli/latest.json"

type latestRelease struct {
	Version  string `json:"version"`
	Released string `json:"released"`
}

func versionCommand(ctx context.Context, args []string, out io.Writer) error {
	check := false
	switch {
	case len(args) == 0:
	case len(args) == 1 && args[0] == "--check":
		check = true
	default:
		return failed(4, "usage: up4 version [--check]")
	}
	fmt.Fprintln(out, "up4 "+version)
	if !check {
		return nil
	}
	latest, err := fetchLatestRelease(ctx)
	if err != nil {
		return err
	}
	if latest == nil {
		fmt.Fprintln(out, "No release has been published yet.")
		return nil
	}
	released := ""
	if latest.Released != "" {
		released = " (released " + latest.Released + ")"
	}
	if _, ok := parseRelease(version); !ok {
		fmt.Fprintf(out, "This is a development build. The latest release is %s%s.\n", latest.Version, released)
		return nil
	}
	if compareReleases(version, latest.Version) < 0 {
		fmt.Fprintf(out, "%s is available%s. upfour does not update itself: update it the way you installed it.\n", latest.Version, released)
		return nil
	}
	fmt.Fprintln(out, "This is the latest release.")
	return nil
}

// fetchLatestRelease returns nil without an error while no release exists.
func fetchLatestRelease(ctx context.Context) (*latestRelease, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, latestReleaseURL, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", fmt.Sprintf("up4-cli/%s (%s/%s)", version, runtime.GOOS, runtime.GOARCH))
	req.Header.Set("Accept", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, failed(5, "could not check for a newer version: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return nil, nil
	}
	if resp.StatusCode != http.StatusOK {
		return nil, failed(5, "could not check for a newer version: %s answered HTTP %d", latestReleaseURL, resp.StatusCode)
	}
	var latest latestRelease
	if err := json.NewDecoder(io.LimitReader(resp.Body, 4<<10)).Decode(&latest); err != nil {
		return nil, failed(5, "could not check for a newer version: unexpected answer from %s", latestReleaseURL)
	}
	if _, ok := parseRelease(latest.Version); !ok {
		return nil, failed(5, "could not check for a newer version: unexpected answer from %s", latestReleaseURL)
	}
	if _, err := time.Parse(time.DateOnly, latest.Released); latest.Released != "" && err != nil {
		latest.Released = ""
	}
	return &latest, nil
}

type release struct {
	core       [3]int
	prerelease string
}

// parseRelease accepts v1.2.3 and v1.2.3-rc.1, with or without the v. A +
// marks a build that is no release, such as v1.2.3+dirty.
func parseRelease(value string) (release, bool) {
	var r release
	if strings.Contains(value, "+") {
		return r, false
	}
	value = strings.TrimPrefix(value, "v")
	value, r.prerelease, _ = strings.Cut(value, "-")
	parts := strings.Split(value, ".")
	if len(parts) != 3 {
		return r, false
	}
	for i, part := range parts {
		n, err := strconv.Atoi(part)
		if err != nil || n < 0 || (len(part) > 1 && part[0] == '0') {
			return r, false
		}
		r.core[i] = n
	}
	return r, true
}

// compareReleases orders two valid versions; a pre-release comes before its
// release.
func compareReleases(a, b string) int {
	ra, _ := parseRelease(a)
	rb, _ := parseRelease(b)
	for i := range ra.core {
		if ra.core[i] != rb.core[i] {
			if ra.core[i] < rb.core[i] {
				return -1
			}
			return 1
		}
	}
	switch {
	case ra.prerelease == rb.prerelease:
		return 0
	case ra.prerelease == "":
		return 1
	case rb.prerelease == "":
		return -1
	}
	return strings.Compare(ra.prerelease, rb.prerelease)
}
