package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"runtime"
	"strings"
	"unicode/utf8"
)

// R39: the notify handler shows a desktop notification. It only tells the
// person at this machine and changes nothing, so it runs on every connected
// machine, acting or observing.

// notifierCommand returns the program and arguments that show a notification.
// The texts are passed as arguments, never inside a script, so text from an
// event cannot become a command.
var notifierCommand = func(title, body string) ([]string, error) {
	switch runtime.GOOS {
	case "darwin":
		return []string{"osascript",
			"-e", "on run argv",
			"-e", "display notification (item 2 of argv) with title (item 1 of argv)",
			"-e", "end run",
			"--", title, body}, nil
	case "linux":
		if _, err := exec.LookPath("notify-send"); err != nil {
			return nil, errors.New("notify-send not found; install libnotify-bin (Debian, Ubuntu) or libnotify (Fedora, Arch)")
		}
		return []string{"notify-send", "--app-name=up4", "--", title, body}, nil
	}
	return nil, fmt.Errorf("desktop notifications need macOS or a Linux desktop, not %s", runtime.GOOS)
}

func notifySupported() error {
	switch runtime.GOOS {
	case "darwin", "linux":
		return nil
	}
	return fmt.Errorf("type notify needs macOS or a Linux desktop, not %s", runtime.GOOS)
}

var eventHeadlines = map[string]string{
	"incident.opened":              "Incident opened",
	"incident.acknowledged":        "Incident acknowledged",
	"incident.resolved":            "Incident resolved",
	"incident.reopened":            "Incident reopened",
	"incident.escalated":           "Incident escalated",
	"incident.partially_recovered": "Incident partly recovered",
	"monitor.degraded_changed":     "Monitor speed changed",
	"monitor.unstable":             "Monitor unstable",
	"monitor.suspected":            "Possible outage, checking",
	"monitor.suspicion_cleared":    "Possible outage cleared",
	"heartbeat.missed":             "Scheduled job missed",
	"heartbeat.recovered":          "Scheduled job back",
	"certificate.expiring":         "Certificate expiring",
}

// notificationText builds title and body from the event. Names and causes
// come from the API; control characters are dropped and the texts are short.
func notificationText(ev event) (string, string) {
	data := ev.Data
	headline, ok := eventHeadlines[ev.Type]
	switch {
	case ev.Type == "monitor.status_changed" && strings.EqualFold(stringValue(data, "state"), "DOWN"):
		headline = "Monitor down"
	case ev.Type == "monitor.status_changed" && strings.EqualFold(stringValue(data, "state"), "UP"):
		headline = "Monitor up again"
	case !ok:
		headline = ev.Type
	}
	title := "up4: " + headline
	if ev.Simulated {
		title = "up4 test: " + headline
	}
	incident, _ := data["incident"].(map[string]any)
	monitor, _ := data["monitor"].(map[string]any)
	name := oneLine(firstNonEmpty(stringValue(data, "name"), stringValue(data, "title"), stringValue(monitor, "name"),
		stringValue(incident, "title")))
	cause := oneLine(firstNonEmpty(stringValue(data, "cause"), stringValue(incident, "cause")))
	body := name
	if cause != "" && cause != name {
		if body != "" {
			body += " · "
		}
		body += cause
	}
	if body == "" && ev.MonitorID != "" {
		body = "Monitor " + ev.MonitorID
	}
	if body == "" {
		body = ev.Type
	}
	return truncateRunes(title, 80), truncateRunes(body, 200)
}

// desktopEnvironment adds what a notifier needs to reach the session.
func desktopEnvironment() []string {
	env := allowedHandlerEnvironment()
	for _, name := range []string{"DISPLAY", "WAYLAND_DISPLAY", "DBUS_SESSION_BUS_ADDRESS", "XDG_RUNTIME_DIR"} {
		if value, ok := os.LookupEnv(name); ok {
			env = append(env, name+"="+value)
		}
	}
	return env
}

func truncateRunes(s string, n int) string {
	if utf8.RuneCountInString(s) <= n {
		return s
	}
	r := []rune(s)
	return strings.TrimSpace(string(r[:n-1])) + "…"
}

func (e *engine) executeNotify(ctx context.Context, h handlerConfig, d delivery) (int, string) {
	title, body := notificationText(d.Event)
	argv, err := notifierCommand(title, body)
	if err != nil {
		e.writeLog("handler.notify", "cannot show a desktop notification", map[string]any{"handler": h.Name, "error": err.Error()})
		return -1, "failed"
	}
	cmd := exec.CommandContext(ctx, argv[0], argv[1:]...)
	cmd.Env = desktopEnvironment()
	output, err := cmd.CombinedOutput()
	if ctx.Err() != nil {
		return -1, "timeout"
	}
	if err != nil {
		code := -1
		var exit *exec.ExitError
		if errors.As(err, &exit) {
			code = exit.ExitCode()
		}
		e.writeLog("handler.notify", "desktop notification failed", map[string]any{"handler": h.Name, "error": err.Error(), "output": truncateRunes(oneLine(string(output)), 300)})
		return code, "failed"
	}
	return 0, "succeeded"
}
