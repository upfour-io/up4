package main

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"syscall"
)

// guardCommand is the internal first argument that turns this binary into the
// guard of one exec handler. It is not a user command and not in the usage.
const guardCommand = "__handler-guard"

// guardLifeline is the descriptor of the pipe whose other end only upfour holds.
const guardLifeline = 3

// guardedCommand prepares an exec handler to run under a guard: this binary,
// started as `up4 __handler-guard <path> <argv…>` in a new process group. The
// guard starts the handler in that group. When upfour ends without ending the
// handler (a crash, kill -9, out of memory), the kernel closes upfour's end of
// the lifeline and the guard kills the whole group, as a stop of up4 listen
// does. Without it the handler ran on unobserved: no timeout, a second run
// beside it despite concurrency 1, and the incident showing "unknown".
// The caller starts cmd, closes lifeline's read end and keeps keep open until
// cmd has ended.
func guardedCommand(argv []string) (cmd *exec.Cmd, read, keep *os.File, err error) {
	path, err := exec.LookPath(argv[0])
	if err != nil {
		return nil, nil, nil, err
	}
	self, err := os.Executable()
	if err != nil {
		return nil, nil, nil, err
	}
	read, keep, err = os.Pipe()
	if err != nil {
		return nil, nil, nil, err
	}
	cmd = exec.Command(self, append([]string{guardCommand, path}, argv...)...)
	cmd.ExtraFiles = []*os.File{read} // descriptor 3 in the guard
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	return cmd, read, keep, nil
}

// guardMain runs the handler <path> with arguments argv (argv[0] as
// configured) and leaves with its exit code, 128 plus the signal if it was
// killed. It only acts as a guard when upfour started it that way: as leader
// of its own process group with the lifeline pipe on descriptor 3.
func guardMain(args []string) int {
	var st syscall.Stat_t
	if len(args) < 2 || syscall.Fstat(guardLifeline, &st) != nil || st.Mode&syscall.S_IFMT != syscall.S_IFIFO || syscall.Getpgrp() != syscall.Getpid() {
		fmt.Fprintln(os.Stderr, "up4: internal command, started only by up4 listen")
		return 4
	}
	syscall.CloseOnExec(guardLifeline) // the handler never sees the lifeline
	lifeline := os.NewFile(guardLifeline, "lifeline")
	cmd := exec.Command(args[0])
	cmd.Args = args[1:]
	cmd.Stdin, cmd.Stdout, cmd.Stderr = os.Stdin, os.Stdout, os.Stderr
	if err := cmd.Start(); err != nil {
		fmt.Fprintf(os.Stderr, "up4: cannot start %s: %v\n", args[1], err)
		if errors.Is(err, os.ErrNotExist) {
			return 127
		}
		return 126
	}
	go func() {
		// upfour never writes; the read ends when its last end is closed.
		buf := make([]byte, 1)
		for {
			if _, err := lifeline.Read(buf); err != nil {
				break
			}
		}
		// Process group 0 is this guard's own: the handler and everything it
		// started, and the guard itself.
		_ = syscall.Kill(0, syscall.SIGKILL)
	}()
	if err := cmd.Wait(); err != nil {
		if code := processExitCode(err); code > 0 {
			return code
		}
		return 1
	}
	return 0
}
