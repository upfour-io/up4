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
	// RunsOn is "one" (one machine per disturbance, behind a lock at upfour)
	// or "every" (each connected machine). Lock names a lock group that
	// handlers share instead of locking each on its own.
	RunsOn, Lock string
}

// once says whether the handler runs on one machine only and needs the lock.
func (h handlerConfig) once() bool { return h.RunsOn == "one" }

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
	RunsOn         string         `yaml:"runs_on"`
	Lock           string         `yaml:"lock"`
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
	// An empty file, or one with only comments, is a configuration without
	// handlers, the same as no file at all.
	if err := dec.Decode(&doc); err != nil && err != io.EOF {
		return c, failed(4, "read config %s: %v", path, err)
	} else if err == nil {
		if err := dec.Decode(new(any)); err != io.EOF {
			return c, failed(4, "expected a single YAML document in %s", path)
		}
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
			// exec and forward act on the server, so one machine does it;
			// a desktop notice is for the person at each machine.
			RunsOn: item.RunsOn, Lock: item.Lock,
		}
		if h.RunsOn == "" {
			h.RunsOn = "one"
			if h.Type == "notify" {
				h.RunsOn = "every"
			}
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
	switch {
	case h.RunsOn != "one" && h.RunsOn != "every":
		return errors.New("runs_on must be one or every")
	case h.Type == "notify" && h.RunsOn != "every":
		return errors.New("notify runs on every machine; runs_on: one is for exec and forward")
	case h.Lock != "" && (!validName(h.Lock) || h.RunsOn != "one"):
		return errors.New("lock needs runs_on: one and a printable name of 1–64 characters")
	case h.once() && (h.Timeout+lockBuffer > lockHoldMax || h.Cooldown > lockHoldMax):
		return errors.New("with runs_on: one, timeout may be at most 23h59m30s and cooldown at most 24h")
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
		fmt.Fprintf(w, "  max_age=%s timeout=%s cooldown=%s max_runs_per_hour=%d concurrency=%d allow_simulated=%t with_context=%t runs_on=%s",
			h.MaxAge, h.Timeout, h.Cooldown, h.MaxRunsPerHour, h.Concurrency, h.AllowSimulated, h.WithContext, h.RunsOn)
		if h.Lock != "" {
			fmt.Fprintf(w, " lock=%q", h.Lock)
		}
		fmt.Fprintln(w)
	}
}

const exampleConfig = `# upfour CLI configuration. Handlers run under your responsibility.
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
#     # With several connected machines, exec and forward run on one of
#     # them per disturbance; the others log which machine acted. Handlers
#     # with the same lock exclude each other.
#     runs_on: one              # or every: each machine runs it
#     # lock: restart-web
#   - name: workflow
#     type: forward
#     url: http://127.0.0.1:5678/webhook/up4
#     secret_env: UP4_WORKFLOW_SECRET
#     filters:
#       events: [incident.resolved]
#   # A desktop notification (macOS, Linux desktop). It runs on every
#   # connected machine.
#   - name: desk
#     type: notify
#     filters:
#       events: [incident.opened, incident.resolved]
#     allow_simulated: true
`
