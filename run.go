package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"syscall"
	"time"
)

// runCommand is R30: `up4 run <job> -- <command> [args...]` runs a scheduled
// job's command, reports a success as a check-in and a failure with its exit
// code, and leaves with the command's own exit code. It needs no stream, and
// with a check-in URL or slug no API key either.
func runCommand(ctx context.Context, api *apiClient, base string, args []string, in io.Reader, out, stderr io.Writer) error {
	job, command, err := splitRunArgs(args)
	if err != nil {
		return err
	}
	// Name problems (a wrong slug format, a missing key for an ID) stop here,
	// before the job runs. A lookup that fails on the network does not keep
	// the job from running; upfour then reports the run as missed.
	target, lookupErr := resolvePingTarget(ctx, api, base, job)
	var local *cliError
	if errors.As(lookupErr, &local) && local.code == 4 {
		return lookupErr
	}

	code := runChild(ctx, command, in, out, stderr)

	if lookupErr != nil {
		fmt.Fprintf(stderr, "up4: no check-in sent: %v\n", lookupErr)
		return exitWith(code)
	}
	// The job is done; report it even when an interrupt ended it.
	pingCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 45*time.Second)
	defer cancel()
	result := pingResult(code)
	if response, err := sendPing(pingCtx, pingClient(), target, result); err != nil {
		fmt.Fprintf(stderr, "up4: check-in failed: %v\n", err)
	} else if response.Status == "ignored" {
		fmt.Fprintf(stderr, "up4: check-in accepted but not counted (%s)\n", response.Reason)
	}
	return exitWith(code)
}

func splitRunArgs(args []string) (string, []string, error) {
	usage := failed(4, "usage: up4 run <job-id | check-in URL | slug> -- <command> [args...]")
	for i, arg := range args {
		if arg != "--" {
			continue
		}
		if i != 1 || len(args) == i+1 || args[i+1] == "" {
			return "", nil, usage
		}
		return args[0], args[i+1:], nil
	}
	return "", nil, usage
}

// runChild runs the command with this process's terminal and environment.
// An interrupt or termination of upfour is passed on to the command, which then
// decides how to end; upfour waits for it.
func runChild(ctx context.Context, argv []string, in io.Reader, out, stderr io.Writer) int {
	cmd := exec.Command(argv[0], argv[1:]...)
	cmd.Stdin, cmd.Stdout, cmd.Stderr = in, out, stderr
	if err := cmd.Start(); err != nil {
		fmt.Fprintf(stderr, "up4: cannot start %s: %v\n", argv[0], err)
		if errors.Is(err, exec.ErrNotFound) || errors.Is(err, os.ErrNotExist) {
			return 127
		}
		return 126
	}
	done := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			_ = cmd.Process.Signal(syscall.SIGTERM)
		case <-done:
		}
	}()
	err := cmd.Wait()
	close(done)
	if err == nil {
		return 0
	}
	var exit *exec.ExitError
	if errors.As(err, &exit) {
		if status, ok := exit.Sys().(syscall.WaitStatus); ok && status.Signaled() {
			return 128 + int(status.Signal())
		}
		return exit.ExitCode()
	}
	fmt.Fprintf(stderr, "up4: %s: %v\n", argv[0], err)
	return 1
}

// exitWith hands the command's exit code to main without a message.
func exitWith(code int) error {
	if code == 0 {
		return nil
	}
	return &cliError{code: code}
}
