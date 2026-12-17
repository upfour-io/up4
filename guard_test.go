package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

// The test binary stands in for up4: started as the guard, it runs guardMain.
func TestMain(m *testing.M) {
	if len(os.Args) > 1 && os.Args[1] == guardCommand {
		os.Exit(guardMain(os.Args[2:]))
	}
	os.Exit(m.Run())
}

func TestGuardPassesInputOutputAndExitCode(t *testing.T) {
	cmd, lifeline, keep, err := guardedCommand([]string{"sh", "-c", `read line; echo "got $line"; [ -e /dev/fd/3 ] && echo leaked; exit 7`})
	if err != nil {
		t.Fatal(err)
	}
	defer keep.Close()
	var out bytes.Buffer
	cmd.Stdin, cmd.Stdout = strings.NewReader("body\n"), &out
	err = cmd.Start()
	lifeline.Close()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Wait(); processExitCode(err) != 7 || out.String() != "got body\n" {
		t.Fatalf("exit %d, output %q", processExitCode(err), out.String())
	}
}

// upfour dies while the handler runs: the guard ends the handler and what it
// started, as a stop of up4 listen does.
func TestGuardEndsHandlerWhenUpfourDies(t *testing.T) {
	dir := t.TempDir()
	pids, marker := filepath.Join(dir, "pids"), filepath.Join(dir, "marker")
	script := `sleep 30 & echo $$ $! > "$1"; wait; touch "$2"`
	cmd, lifeline, keep, err := guardedCommand([]string{"sh", "-c", script, "handler", pids, marker})
	if err != nil {
		t.Fatal(err)
	}
	err = cmd.Start()
	lifeline.Close()
	if err != nil {
		t.Fatal(err)
	}
	var handler []int
	for deadline := time.Now().Add(5 * time.Second); len(handler) < 2; {
		if time.Now().After(deadline) {
			t.Fatal("handler did not start")
		}
		if data, err := os.ReadFile(pids); err == nil && strings.HasSuffix(string(data), "\n") {
			for _, field := range strings.Fields(string(data)) {
				pid, _ := strconv.Atoi(field)
				handler = append(handler, pid)
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	keep.Close() // what the kernel does when upfour dies
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("guard did not end")
	}
	for _, pid := range handler {
		for deadline := time.Now().Add(2 * time.Second); syscall.Kill(pid, 0) == nil; time.Sleep(20 * time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatalf("process %d still runs", pid)
			}
		}
	}
	if _, err := os.Stat(marker); err == nil {
		t.Fatal("the handler ran to the end")
	}
}

func TestGuardRefusesToRunByHand(t *testing.T) {
	if code := guardMain([]string{"/bin/true", "true"}); code != 4 {
		t.Fatalf("exit %d", code)
	}
}
