package main

import (
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"go.yaml.in/yaml/v3"
)

type filters struct {
	Events   []string `yaml:"events"`
	Clients  []string `yaml:"clients"`
	Monitors []string `yaml:"monitors"`
	Tags     []string `yaml:"tags"`
}

type handlerConfig struct {
	Name, Type, URL, Secret, SecretEnv string
	Command                            []string
	Filters                            filters
	MaxAge, Timeout, Cooldown          time.Duration
	MaxRunsPerHour, Concurrency        int
	AllowSimulated, WithContext        bool
}

type config struct {
	RunnerName   string
	KeepPackages bool
	Handlers     []handlerConfig
}

// Pointer fields distinguish an omitted setting from an explicit false or zero.
type fileHandler struct {
	Name           string         `yaml:"name"`
	Type           string         `yaml:"type"`
	Command        []string       `yaml:"command"`
	URL            string         `yaml:"url"`
	Secret         string         `yaml:"secret"`
	SecretEnv      string         `yaml:"secret_env"`
	Filters        filters        `yaml:"filters"`
	MaxAge         *time.Duration `yaml:"max_age"`
	Timeout        *time.Duration `yaml:"timeout"`
	Cooldown       *time.Duration `yaml:"cooldown"`
	MaxRunsPerHour *int           `yaml:"max_runs_per_hour"`
	Concurrency    *int           `yaml:"concurrency"`
	AllowSimulated bool           `yaml:"allow_simulated"`
	WithContext    *bool          `yaml:"with_context"`
}

func valueOr[T any](v *T, fallback T) T {
	if v != nil {
		return *v
	}
	return fallback
}

func printable(s string) bool {
	return utf8.ValidString(s) && strings.IndexFunc(s, func(r rune) bool { return !unicode.IsPrint(r) }) < 0
}

func validName(s string) bool {
	return len(strings.TrimSpace(s)) > 0 && s == strings.TrimSpace(s) && utf8.RuneCountInString(s) <= 64 && printable(s)
}

func loadConfig(path string, allowMissing, resolveSecrets bool) (config, error) {
	var c config
	file, err := os.Open(path)
	if allowMissing && errors.Is(err, os.ErrNotExist) {
		return c, nil
	}
	if err != nil {
		return c, failed(4, "open config %s: %v", path, err)
	}
	defer file.Close()
	var doc struct {
		RunnerName   string        `yaml:"runner_name"`
		KeepPackages bool          `yaml:"keep_packages"`
		Handlers     []fileHandler `yaml:"handlers"`
	}
	dec := yaml.NewDecoder(file)
	dec.KnownFields(true)
	if err := dec.Decode(&doc); err != nil {
		return c, failed(4, "read config %s: %v", path, err)
	}
	if err := dec.Decode(new(any)); err != io.EOF {
		return c, failed(4, "expected a single YAML document in %s", path)
	}
	if doc.RunnerName != "" && !validName(doc.RunnerName) {
		return c, failed(4, "runner_name must contain 1–64 printable characters")
	}
	c.RunnerName, c.KeepPackages = doc.RunnerName, doc.KeepPackages
	names := make(map[string]bool)
	for _, item := range doc.Handlers {
		h := handlerConfig{
			Name: item.Name, Type: item.Type, Command: item.Command, URL: item.URL,
			Secret: item.Secret, SecretEnv: item.SecretEnv, Filters: item.Filters,
			MaxAge: valueOr(item.MaxAge, time.Minute), Timeout: valueOr(item.Timeout, 30*time.Second),
			Cooldown: valueOr(item.Cooldown, time.Minute), MaxRunsPerHour: valueOr(item.MaxRunsPerHour, 60),
			// A desktop notice reads the event only; it fetches the context only when asked.
			Concurrency: valueOr(item.Concurrency, 1), AllowSimulated: item.AllowSimulated, WithContext: valueOr(item.WithContext, item.Type != "notify"),
		}
		if !validName(h.Name) || names[h.Name] {
			return c, failed(4, "each handler needs a unique printable name of 1–64 characters")
		}
		names[h.Name] = true
		if err := h.validate(resolveSecrets); err != nil {
			return c, failed(4, "handler %q: %v", h.Name, err)
		}
		c.Handlers = append(c.Handlers, h)
	}
	return c, nil
}

func (h *handlerConfig) validate(resolveSecrets bool) error {
	if h.MaxAge <= 0 || h.Timeout <= 0 || h.Cooldown < 0 || h.MaxRunsPerHour < 1 || h.Concurrency < 1 {
		return errors.New("max_age, timeout, max_runs_per_hour and concurrency must be positive. Cooldown may be zero")
	}
	for _, list := range [][]string{h.Filters.Events, h.Filters.Clients, h.Filters.Monitors, h.Filters.Tags} {
		for _, s := range list {
			if strings.TrimSpace(s) == "" || !printable(s) {
				return errors.New("filters need nonempty printable values")
			}
		}
	}
	switch h.Type {
	case "exec":
		if len(h.Command) == 0 || strings.TrimSpace(h.Command[0]) == "" || h.URL != "" || h.Secret != "" || h.SecretEnv != "" {
			return errors.New("exec requires a command argv list, with URL and secret fields omitted")
		}
		for _, arg := range h.Command {
			if strings.ContainsRune(arg, 0) {
				return errors.New("command arguments cannot contain NUL")
			}
		}
	case "forward":
		if len(h.Command) != 0 || (h.Secret == "") == (h.SecretEnv == "") {
			return errors.New("forward requires a local URL and one of secret or secret_env")
		}
		if err := localForwardURL(h.URL); err != nil {
			return err
		}
		if h.SecretEnv != "" && resolveSecrets {
			h.Secret = os.Getenv(h.SecretEnv)
			if h.Secret == "" {
				return fmt.Errorf("set the environment variable %s", h.SecretEnv)
			}
		}
	case "notify":
		if len(h.Command) != 0 || h.URL != "" || h.Secret != "" || h.SecretEnv != "" {
			return errors.New("notify takes no command, URL or secret")
		}
		if err := notifySupported(); err != nil {
			return err
		}
	default:
		return errors.New("type must be exec, forward or notify")
	}
	return nil
}

func (h handlerConfig) destination() string {
	switch h.Type {
	case "forward":
		return h.URL
	case "notify":
		return "desktop notification"
	}
	argv := make([]string, len(h.Command))
	for i, s := range h.Command {
		argv[i] = strconv.Quote(s)
	}
	return strings.Join(argv, " ")
}

func (c config) wantsSuspicion() bool {
	for _, h := range c.Handlers {
		if slices.Contains(h.Filters.Events, "monitor.suspected") || slices.Contains(h.Filters.Events, "monitor.suspicion_cleared") {
			return true
		}
	}
	return false
}

func (c config) describe(w io.Writer) {
	fmt.Fprintln(w, "Handlers run under your responsibility.")
	if len(c.Handlers) == 0 {
		fmt.Fprintln(w, "No handlers configured. Events will be logged.")
	}
	for _, h := range c.Handlers {
		fmt.Fprintf(w, "%s (%s) → %s\n", h.Name, h.Type, h.destination())
		fmt.Fprintf(w, "  events=%q clients=%q monitors=%q tags=%q\n", h.Filters.Events, h.Filters.Clients, h.Filters.Monitors, h.Filters.Tags)
		fmt.Fprintf(w, "  max_age=%s timeout=%s cooldown=%s max_runs_per_hour=%d concurrency=%d allow_simulated=%t with_context=%t\n",
			h.MaxAge, h.Timeout, h.Cooldown, h.MaxRunsPerHour, h.Concurrency, h.AllowSimulated, h.WithContext)
	}
}

const exampleConfig = `# up4 CLI configuration. Handlers run under your responsibility.
# runner_name defaults to this machine's hostname.
# runner_name: agency-nas
# keep_packages: false
handlers: []

# To enable a handler, replace "handlers: []" above with this block.
# handlers:
#   - name: diagnose
#     type: exec
#     command: ["/opt/agency/bin/record-incident", "--stdin"]
#     filters:
#       events: [incident.opened]
#       # clients: [company]       # company-level resources, or list client IDs
#       # monitors: [monitor-id]
#       # tags: [production]
#     max_age: 60s
#     timeout: 30s
#     cooldown: 1m
#     max_runs_per_hour: 60
#     concurrency: 1
#     allow_simulated: false
#     with_context: true
#   - name: workflow
#     type: forward
#     url: http://127.0.0.1:5678/webhook/up4
#     secret_env: UP4_WORKFLOW_SECRET
#     filters:
#       events: [incident.resolved]
#   # A desktop notification (macOS, Linux desktop). It runs on every
#   # connected machine, acting or observing.
#   - name: desk
#     type: notify
#     filters:
#       events: [incident.opened, incident.resolved]
#     allow_simulated: true
`
