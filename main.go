package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"
)

const usage = `up4 — the upfour CLI

Receive events on this machine
  up4 login [--key-file <file>]
  up4 logout
  up4 config init
  up4 config check
  up4 listen [--config <file>] [--dry-run] [--log-file <file>]
  up4 test [<monitor-id>] [--type incident.opened|incident.resolved]
  up4 replay <event-id> [--run]

Look and wait
  up4 status [--json]
  up4 watch [--interval 10s]
  up4 wait <incident-id> [--until resolved|acknowledged] [--timeout 10m]
  up4 check <monitor-id> --now [--wait] [--timeout 60s]
  up4 monitor list [--client <name | ID | none>] [--json]

Act
  up4 incident insight <incident-id> --headline <text> --point <text> [--point <text> ...] --basis <text>
  up4 incident note <incident-id> <text> [--notify]
  up4 incident ack <incident-id>
  up4 monitor pause <monitor-id> [--for 30m | --until <RFC 3339 time>]
  up4 monitor resume <monitor-id>

Scheduled jobs
  up4 run <job-id | check-in URL | slug> -- <command> [args...]
  up4 heartbeat ping <job-id | check-in URL | slug> [--fail | --exit-code N]

  up4 version [--check]

--api-url <url> overrides UP4_API_URL (default https://app.upfour.io).
--config <file> selects the YAML configuration. UP4_API_KEY overrides the saved key.
A check-in URL or slug needs no API key. UP4_HEARTBEAT_SECRET signs check-ins.
An immediate check counts as one check execution per region.
`

func main() {
	if len(os.Args) > 1 && os.Args[1] == guardCommand {
		os.Exit(guardMain(os.Args[2:]))
	}
	ctx, stop := signalContext()
	err := run(ctx, os.Args[1:], os.Stdin, os.Stdout, os.Stderr)
	stop()
	if err != nil && !errors.Is(err, context.Canceled) {
		// up4 run passes on its command's exit code without a message.
		if err.Error() != "" {
			fmt.Fprintln(os.Stderr, "up4:", err)
		}
		os.Exit(exitCode(err))
	}
}

type globalOptions struct {
	base, configFile string
	help             bool
}

func globalArgs(args []string) (globalOptions, []string, error) {
	opts := globalOptions{base: os.Getenv("UP4_API_URL")}
	if opts.base == "" {
		opts.base = defaultAPIURL
	}
	var rest []string
	for i := 0; i < len(args); i++ {
		arg := args[i]
		name, value, inline := strings.Cut(arg, "=")
		switch name {
		case "--api-url", "--config":
			if !inline && i+1 < len(args) {
				i++
				value = args[i]
			}
			if value == "" {
				return opts, nil, failed(4, "%s requires a value", name)
			}
			if name == "--api-url" {
				opts.base = value
			} else {
				opts.configFile = value
			}
		case "--help", "-h":
			opts.help = true
		case "--":
			return opts, append(rest, args[i:]...), nil
		default:
			rest = append(rest, arg)
			// Preserve a flag-like value, e.g. --point "--help".
			switch name {
			case "--headline", "--point", "--basis", "--timeout", "--type", "--monitor", "--key-file", "--log-file",
				"--until", "--for", "--interval", "--exit-code":
				if !inline && i+1 < len(args) {
					i++
					rest = append(rest, args[i])
				}
			}
		}
	}
	return opts, rest, nil
}

// stopSignal is the cause of the context when Ctrl+C or SIGTERM stops upfour.
type stopSignal struct{ sig syscall.Signal }

func (s stopSignal) Error() string { return s.sig.String() }

// signalContext ends on the first interrupt or termination and keeps the
// signal as its cause; later signals are caught and ignored until stop.
func signalContext() (context.Context, func()) {
	ctx, cancel := context.WithCancelCause(context.Background())
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, os.Interrupt, syscall.SIGTERM)
	go func() {
		select {
		case sig := <-signals:
			if s, ok := sig.(syscall.Signal); ok {
				cancel(stopSignal{sig: s})
			} else {
				cancel(nil)
			}
		case <-ctx.Done():
		}
	}()
	return ctx, func() {
		signal.Stop(signals)
		cancel(nil)
	}
}

// run treats a stop as success only for up4 listen, the service that runs
// until it is stopped (status --watch and watch return on their own). Any
// other command stopped before it finished leaves with 128 plus the signal,
// 130 for Ctrl+C and 143 for SIGTERM, so `up4 wait … && next` does not go on.
func run(ctx context.Context, args []string, in io.Reader, out, stderr io.Writer) error {
	err := runCommandLine(ctx, args, in, out, stderr)
	if err == nil || !errors.Is(err, context.Canceled) || ctx.Err() == nil {
		return err
	}
	_, rest, parseErr := globalArgs(args)
	if parseErr != nil || len(rest) == 0 || rest[0] == "listen" {
		return err
	}
	name := rest[0]
	if (name == "incident" || name == "monitor" || name == "heartbeat" || name == "config") && len(rest) > 1 {
		name += " " + rest[1]
	}
	code, via := 130, "Ctrl+C"
	var s stopSignal
	if errors.As(context.Cause(ctx), &s) && s.sig != syscall.SIGINT {
		code, via = 128+int(s.sig), "SIGTERM"
	}
	return failed(code, "%s stopped by %s before it finished", name, via)
}

func runCommandLine(ctx context.Context, args []string, in io.Reader, out, stderr io.Writer) error {
	opts, args, err := globalArgs(args)
	if err != nil {
		return err
	}
	if opts.help || len(args) == 0 || args[0] == "help" {
		fmt.Fprint(out, usage)
		return nil
	}
	command := args[0]
	args = args[1:]
	if command == "config" || command == "incident" || command == "monitor" || command == "heartbeat" {
		if len(args) == 0 {
			return failed(4, "missing %s subcommand. See up4 --help", command)
		}
		command += " " + args[0]
		args = args[1:]
	}
	switch command {
	case "version":
		return versionCommand(ctx, args, out)
	case "login", "logout", "config init", "config check", "listen", "test", "check", "incident insight", "replay",
		"incident note", "incident ack", "monitor list", "monitor pause", "monitor resume", "heartbeat ping", "run", "status", "watch", "wait":
	default:
		return failed(4, "unknown command %q. See up4 --help", command)
	}

	loc, err := userLocations()
	if err != nil {
		return err
	}
	path := opts.configFile
	if path == "" {
		path = filepath.Join(loc.config, "config.yaml")
	}
	if strings.HasPrefix(command, "config ") {
		return configuration(command, path, args, out)
	}
	base, err := apiURL(opts.base)
	if err != nil {
		return err
	}
	switch command {
	case "login":
		f := flags(command)
		keyFile := f.String("key-file", "", "read the API key from this file")
		if err := parseFlags(f, args, 0); err != nil {
			return err
		}
		return login(loc, base, *keyFile, in, out, stderr)
	case "logout":
		if len(args) != 0 {
			return failed(4, "usage: up4 logout")
		}
		return logout(loc, base, out)
	}

	var cfg config
	var runner runnerIdentity
	// Only commands that speak as this machine read its configuration and
	// identity; the others work from any shell, cron or CI job.
	switch command {
	case "listen", "replay", "test", "incident insight":
		handlerCommand := command == "listen" || command == "replay"
		cfg, err = loadConfig(path, opts.configFile == "", handlerCommand)
		if err != nil {
			return err
		}
		runner, err = machineIdentity(loc.state, cfg.RunnerName)
		if err != nil {
			return failed(4, "load runner identity: %v", err)
		}
	}
	key, err := loc.apiKey(base)
	if err != nil {
		return err
	}
	api := newAPI(base, key, runner)
	defer api.client.CloseIdleConnections()
	switch command {
	case "test":
		return testCommand(ctx, api, args, out)
	case "check":
		return checkCommand(ctx, api, args, out)
	case "incident insight":
		return insightCommand(ctx, api, args, out)
	case "incident note":
		return incidentNoteCommand(ctx, api, args, out)
	case "incident ack":
		return incidentAckCommand(ctx, api, args, out)
	case "monitor list":
		return monitorListCommand(ctx, api, args, out)
	case "monitor pause", "monitor resume":
		return monitorPauseCommand(ctx, api, command, args, out)
	case "heartbeat ping":
		return heartbeatPingCommand(ctx, api, base, args, out)
	case "run":
		return runCommand(ctx, api, base, args, in, out, stderr)
	case "status":
		return statusCommand(ctx, api, args, out)
	case "watch":
		return watchCommand(ctx, api, args, out)
	case "wait":
		return waitCommand(ctx, api, args, out)
	case "listen":
		return listenCommand(ctx, api, cfg, loc.state, args, stderr)
	default:
		return replayCommand(ctx, api, cfg, loc.state, args, stderr)
	}
}

func flags(command string) *flag.FlagSet {
	f := flag.NewFlagSet(command, flag.ContinueOnError)
	f.SetOutput(io.Discard)
	return f
}

func parseFlags(f *flag.FlagSet, args []string, n int) error {
	if err := f.Parse(args); err != nil {
		return failed(4, "%s: %v", f.Name(), err)
	}
	if f.NArg() != n {
		return failed(4, "invalid arguments for up4 %s. See up4 --help", f.Name())
	}
	return nil
}

func configuration(command, path string, args []string, out io.Writer) error {
	if len(args) != 0 {
		return failed(4, "usage: up4 %s [--config <file>]", command)
	}
	if command == "config init" {
		if err := writePrivate(path, []byte(exampleConfig), false); err != nil {
			return failed(4, "create example config %s: %v", path, err)
		}
		fmt.Fprintf(out, "Created %s\nHandlers run under your responsibility.\n", path)
		return nil
	}
	cfg, err := loadConfig(path, false, true)
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "Valid configuration in %s\n", path)
	cfg.describe(out)
	return nil
}

func listenCommand(ctx context.Context, api *apiClient, cfg config, state string, args []string, stderr io.Writer) error {
	f := flags("listen")
	dry := f.Bool("dry-run", false, "preview matched handlers")
	logPath := f.String("log-file", "", "append a JSON-lines log")
	if err := parseFlags(f, args, 0); err != nil {
		return err
	}
	if api.key == "" {
		return failed(3, "no API key for %s. Run up4 login or set UP4_API_KEY", api.baseURL)
	}
	log := &logger{human: stderr}
	if *logPath != "" {
		file, err := os.OpenFile(*logPath, os.O_APPEND|os.O_WRONLY|os.O_CREATE, 0600)
		if err != nil {
			return failed(4, "open log file: %v", err)
		}
		defer file.Close()
		log.file = file
	}
	var summary strings.Builder
	cfg.describe(&summary)
	for line := range strings.SplitSeq(strings.TrimSpace(summary.String()), "\n") {
		log.write("configuration", line, nil)
	}
	engine, err := newEngine(api, cfg, state, log)
	if err != nil {
		return failed(4, "open handler state: %v", err)
	}
	defer engine.wait()
	return listen(ctx, api, log, cfg.wantsSuspicion(), filepath.Join(state, "cursor"), func(ctx context.Context, d delivery) error {
		d.Preview = *dry
		return engine.handle(ctx, d)
	})
}

func replayCommand(ctx context.Context, api *apiClient, cfg config, state string, args []string, stderr io.Writer) (err error) {
	f := flags("replay")
	execute := f.Bool("run", false, "execute matched handlers")
	// main takes a stopped command for success; a replay that was to run
	// handlers and did not get to all of them has failed.
	defer func() {
		if *execute && errors.Is(err, context.Canceled) {
			err = failed(1, "the replay was stopped before every handler could run")
		}
	}()
	if err := parseFlags(f, reorderCommandArgs(args, nil), 1); err != nil {
		return err
	}
	id, err := segment(f.Arg(0))
	if err != nil {
		return err
	}
	var raw json.RawMessage
	if err := api.json(ctx, http.MethodGet, "/v1/runner/events/"+id, nil, &raw); err != nil {
		return err
	}
	ev, err := parseEvent(raw)
	if err != nil {
		return fmt.Errorf("invalid replay event: %w", err)
	}
	if ev.ID != f.Arg(0) {
		return failed(5, "replay returned a different event ID")
	}
	log := &logger{human: stderr}
	log.write("replay", "Replaying "+ev.Type, map[string]any{"event_id": ev.ID, "run": *execute})
	cfg.describe(stderr)
	engine, err := newEngine(api, cfg, state, log)
	if err != nil {
		return failed(4, "open handler state: %v", err)
	}
	err = engine.handle(ctx, delivery{Event: ev, Received: time.Now(), Replay: true, Preview: !*execute})
	engine.wait()
	switch {
	case err != nil:
		return err
	case !*execute:
		return engine.result()
	}
	return engine.replayed(ev.ID)
}
