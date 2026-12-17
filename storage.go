package main

import (
	"bufio"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"

	"golang.org/x/term"
)

type locations struct{ config, state string }

func userLocations() (locations, error) {
	base := os.Getenv("XDG_CONFIG_HOME")
	if !filepath.IsAbs(base) {
		var err error
		base, err = os.UserConfigDir()
		if err != nil || !filepath.IsAbs(base) {
			return locations{}, failed(4, "cannot locate the user configuration directory")
		}
	}
	configDir := filepath.Join(base, "up4")
	if state := os.Getenv("XDG_STATE_HOME"); filepath.IsAbs(state) {
		return locations{configDir, filepath.Join(state, "up4")}, nil
	}
	if runtime.GOOS == "darwin" {
		return locations{configDir, filepath.Join(configDir, "state")}, nil
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return locations{}, failed(4, "locate the user state directory: %v", err)
	}
	return locations{configDir, filepath.Join(home, ".local", "state", "up4")}, nil
}

// Publish complete 0600 files without a window in which another process can
// observe a partial key or ID. Hard linking also supports create-if-absent.
func writePrivate(path string, data []byte, replace bool) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	f, err := os.CreateTemp(dir, ".up4-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if _, err = f.Write(data); err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	if replace {
		return os.Rename(f.Name(), path)
	}
	return os.Link(f.Name(), path)
}

func machineIdentity(dir, name string) (runnerIdentity, error) {
	host, err := os.Hostname()
	if err != nil {
		return runnerIdentity{}, err
	}
	if name == "" {
		name = os.Getenv("UP4_RUNNER_NAME")
	}
	if name == "" {
		chars := []rune(host)
		name = string(chars[:min(len(chars), 64)])
	}
	if !validName(name) {
		return runnerIdentity{}, errors.New("runner name must contain 1–64 printable characters")
	}
	path := filepath.Join(dir, "runner-id")
	b, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		var id [16]byte
		rand.Read(id[:])
		id[6], id[8] = (id[6]&0x0f)|0x40, (id[8]&0x3f)|0x80
		uuid := fmt.Sprintf("%x-%x-%x-%x-%x\n", id[:4], id[4:6], id[6:8], id[8:10], id[10:])
		if err := writePrivate(path, []byte(uuid), false); err != nil && !errors.Is(err, os.ErrExist) {
			return runnerIdentity{}, err
		}
		b, err = os.ReadFile(path)
	}
	if err != nil {
		return runnerIdentity{}, err
	}
	id := strings.TrimSpace(string(b))
	if len(id) != 36 || id[8] != '-' || id[13] != '-' || id[18] != '-' || id[23] != '-' {
		return runnerIdentity{}, fmt.Errorf("invalid runner ID in %s", path)
	}
	if raw, err := hex.DecodeString(strings.ReplaceAll(id, "-", "")); err != nil || len(raw) != 16 {
		return runnerIdentity{}, fmt.Errorf("invalid runner ID in %s", path)
	}
	return runnerIdentity{ID: id, Name: name, Host: host, Version: version}, nil
}

func (loc locations) keyPath(base string) string {
	// An API URL override must only receive credentials saved for that URL.
	return filepath.Join(loc.config, "keys", fmt.Sprintf("%x.key", sha256.Sum256([]byte(base))))
}

func (loc locations) apiKey(base string) (string, error) {
	if key := os.Getenv("UP4_API_KEY"); key != "" {
		return validateKey(key)
	}
	b, err := os.ReadFile(loc.keyPath(base))
	if errors.Is(err, os.ErrNotExist) {
		return "", nil // command usage is checked before authentication is needed
	}
	if err != nil {
		return "", failed(4, "read saved key: %v", err)
	}
	return validateKey(string(b))
}

func validateKey(raw string) (string, error) {
	key := strings.TrimSpace(raw)
	if !strings.HasPrefix(key, "pls_") || len(key) <= 4 || len(key) > 4096 || strings.IndexFunc(key, func(r rune) bool { return r < 33 || r > 126 }) >= 0 {
		return "", failed(4, "expected a single pls_ API key")
	}
	return key, nil
}

func promptKey(in io.Reader, stderr io.Writer) (string, error) {
	fmt.Fprint(stderr, "upfour API key: ")
	if f, ok := in.(*os.File); ok && term.IsTerminal(int(f.Fd())) {
		key, err := term.ReadPassword(int(f.Fd()))
		fmt.Fprintln(stderr)
		if err != nil {
			return "", err
		}
		return string(key), nil
	}
	line, err := bufio.NewReader(io.LimitReader(in, 4098)).ReadString('\n')
	if err != nil && !errors.Is(err, io.EOF) {
		return "", err
	}
	return line, nil
}

func login(loc locations, base, keyFile string, in io.Reader, out, stderr io.Writer) error {
	key := os.Getenv("UP4_API_KEY")
	var err error
	switch {
	case keyFile != "":
		var b []byte
		b, err = os.ReadFile(keyFile)
		key = string(b)
	case key == "":
		key, err = promptKey(in, stderr)
	}
	if err != nil {
		return failed(4, "read API key: %v", err)
	}
	key, err = validateKey(key)
	if err != nil {
		return err
	}
	if err := writePrivate(loc.keyPath(base), []byte(key+"\n"), true); err != nil {
		return failed(4, "save API key: %v", err)
	}
	fmt.Fprintf(out, "Saved API key for %s\n", base)
	return nil
}

func logout(loc locations, base string, out io.Writer) error {
	if err := os.Remove(loc.keyPath(base)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return failed(4, "remove API key: %v", err)
	}
	fmt.Fprintf(out, "Logged out of %s\n", base)
	if os.Getenv("UP4_API_KEY") != "" {
		fmt.Fprintln(out, "UP4_API_KEY is still set in this shell.")
	}
	return nil
}
