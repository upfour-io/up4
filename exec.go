package main

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"runtime"
	"strings"
	"syscall"
)

const maxLocalHandlerOutput = 64 << 10

func (e *engine) executeExec(ctx context.Context, h handlerConfig, d delivery, body []byte) (int, string) {
	packageFile, err := e.writePackageFile(body)
	if err != nil {
		e.writeLog("handler.exec", "could not create package file", map[string]any{"handler": h.Name, "error": err.Error()})
		return -1, "failed"
	}
	if !e.cfg.KeepPackages {
		defer os.Remove(packageFile)
	}
	// The handler runs under a guard in its own process group (guard.go).
	cmd, lifeline, keep, err := guardedCommand(h.Command)
	if err != nil {
		e.writeLog("handler.exec", "could not start handler", map[string]any{"handler": h.Name, "error": err.Error()})
		return -1, "failed"
	}
	defer keep.Close()
	cmd.Stdin = strings.NewReader(string(body))
	// Keep the environment deliberately small. Package fields and arbitrary
	// event content must never become command-line or ambient environment data.
	env := allowedHandlerEnvironment()
	env = append(env,
		"UP4_EVENT_ID="+d.Event.ID,
		"UP4_EVENT_TYPE="+d.Event.Type,
		"UP4_INCIDENT_ID="+d.Event.IncidentID,
		"UP4_MONITOR_ID="+d.Event.MonitorID,
		"UP4_CLIENT_ID="+d.Event.ClientID,
		"UP4_PACKAGE_FILE="+packageFile,
		"UP4_SIMULATED="+boolString(d.Event.Simulated),
		"UP4_RUNNER_NAME="+e.runnerName())
	cmd.Env = env
	var stdout, stderr boundedBuffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err = cmd.Start()
	lifeline.Close()
	if err != nil {
		e.writeLog("handler.exec", "could not start handler", map[string]any{"handler": h.Name, "error": err.Error()})
		return -1, "failed"
	}
	waitCh := make(chan error, 1)
	go func() { waitCh <- cmd.Wait() }()
	var waitErr error
	timedOut := false
	select {
	case waitErr = <-waitCh:
	case <-ctx.Done():
		timedOut = errors.Is(ctx.Err(), context.DeadlineExceeded)
		if runtime.GOOS != "windows" && cmd.Process != nil {
			_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		} else if cmd.Process != nil {
			_ = cmd.Process.Kill()
		}
		waitErr = <-waitCh
	}
	if text := strings.TrimSpace(stdout.String()); text != "" {
		e.writeLog("handler.stdout", "handler stdout", map[string]any{"handler": h.Name, "event_id": d.Event.ID, "output": text})
	}
	if text := strings.TrimSpace(stderr.String()); text != "" {
		e.writeLog("handler.stderr", "handler stderr", map[string]any{"handler": h.Name, "event_id": d.Event.ID, "output": text})
	}
	if timedOut {
		return -1, "timeout"
	}
	if waitErr == nil {
		return 0, "succeeded"
	}
	return processExitCode(waitErr), "failed"
}

func (e *engine) writePackageFile(body []byte) (string, error) {
	dir := e.stateDir
	if dir == "" {
		dir = os.TempDir()
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return "", err
	}
	f, err := os.CreateTemp(dir, "up4-package-*")
	if err != nil {
		return "", err
	}
	name := f.Name()
	if err := f.Chmod(0o600); err != nil {
		_ = f.Close()
		_ = os.Remove(name)
		return "", err
	}
	if _, err := f.Write(body); err != nil {
		_ = f.Close()
		_ = os.Remove(name)
		return "", err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(name)
		return "", err
	}
	return name, nil
}

type boundedBuffer struct {
	data      []byte
	truncated bool
}

func (b *boundedBuffer) Write(p []byte) (int, error) {
	remaining := maxLocalHandlerOutput - len(b.data)
	if remaining <= 0 {
		b.truncated = true
		return len(p), nil
	}
	if len(p) > remaining {
		b.data = append(b.data, p[:remaining]...)
		b.truncated = true
		return len(p), nil
	}
	b.data = append(b.data, p...)
	return len(p), nil
}

func (b *boundedBuffer) String() string { return string(b.data) }

func allowedHandlerEnvironment() []string {
	allowed := map[string]bool{
		"PATH": true, "HOME": true, "XDG_CONFIG_HOME": true,
		"XDG_STATE_HOME": true, "TMPDIR": true, "LANG": true,
	}
	result := make([]string, 0, len(allowed))
	for _, entry := range os.Environ() {
		name, _, ok := strings.Cut(entry, "=")
		if ok && allowed[name] {
			result = append(result, entry)
		}
	}
	return result
}

func (e *engine) runnerName() string {
	if e.api == nil {
		return ""
	}
	return e.api.runner.Name
}

func processExitCode(err error) int {
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		if status, ok := exitErr.Sys().(syscall.WaitStatus); ok {
			if status.Exited() {
				return status.ExitStatus()
			}
			if status.Signaled() {
				return 128 + int(status.Signal())
			}
		}
	}
	return -1
}

func boolString(value bool) string {
	if value {
		return "true"
	}
	return "false"
}
