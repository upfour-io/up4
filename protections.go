package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"syscall"
	"time"
)

const defaultBufferWindow = 10 * time.Minute

func disturbanceKey(clientID, handler, target string) string {
	sum := sha256.Sum256([]byte(clientID + "|" + handler + "|" + target))
	return hex.EncodeToString(sum[:])
}

// Each handler has a short, time-bounded history. A shared file lock makes
// checking and reserving one operation, even for a concurrent replay process.
type admission struct {
	EventID    string    `json:"event_id"`
	Key        string    `json:"disturbance_key"`
	Started    time.Time `json:"started_at"`
	DedupeTill time.Time `json:"dedupe_until"`
	KeepTill   time.Time `json:"keep_until"`
}

type protectionStore struct{ dir string }

func protections(dir, handler string) protectionStore {
	return protectionStore{filepath.Join(dir, "handlers", fmt.Sprintf("%x", sha256.Sum256([]byte(handler))))}
}

func (s protectionStore) lock() (*os.File, error) {
	if err := os.MkdirAll(s.dir, 0700); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(filepath.Join(s.dir, "lock"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX); err != nil {
		f.Close()
		return nil, err
	}
	return f, nil
}

func (s protectionStore) history() ([]admission, error) {
	b, err := os.ReadFile(filepath.Join(s.dir, "runs.json"))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var entries []admission
	err = json.Unmarshal(b, &entries)
	return entries, err
}

func (s protectionStore) save(entries []admission) error {
	b, err := json.Marshal(entries)
	if err != nil {
		return err
	}
	return writePrivate(filepath.Join(s.dir, "runs.json"), b, true)
}

// A slot stays locked until the local process or HTTP call finishes. The OS
// also releases it if the CLI exits unexpectedly.
func (s protectionStore) slot(limit int) (*os.File, error) {
	for i := 0; i < limit; i++ {
		f, err := os.OpenFile(filepath.Join(s.dir, "slot-"+strconv.Itoa(i)), os.O_RDWR|os.O_CREATE, 0600)
		if err != nil {
			return nil, err
		}
		if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
			f.Close()
			if errors.Is(err, syscall.EWOULDBLOCK) {
				continue
			}
			return nil, err
		}
		return f, nil
	}
	return nil, nil
}

func (s protectionStore) reserve(h handlerConfig, d delivery, key string) (slot *os.File, reason string, err error) {
	lock, err := s.lock()
	if err != nil {
		return nil, "", err
	}
	defer lock.Close()
	entries, err := s.history()
	if err != nil {
		return nil, "", err
	}
	now := time.Now().UTC()
	entries = slices.DeleteFunc(entries, func(a admission) bool { return !now.Before(a.KeepTill) })
	hourly := 0
	for _, a := range entries {
		switch {
		case a.EventID == d.Event.ID && now.Before(a.DedupeTill):
			return nil, "duplicate", nil
		case a.Key == key && now.Sub(a.Started) < h.Cooldown:
			return nil, "cooldown", nil
		}
		if now.Sub(a.Started) < time.Hour {
			hourly++
		}
	}
	if hourly >= h.MaxRunsPerHour {
		return nil, "hourly_limit", nil
	}
	slot, err = s.slot(h.Concurrency)
	if err != nil {
		return nil, "", err
	}
	if slot == nil {
		return nil, "concurrency_limit", nil
	}
	if d.Preview {
		slot.Close()
		return nil, "dry_run", nil
	}
	// Permission and age may change while waiting for the file lock.
	if reason := eligibility(h, d, now); reason != "" {
		slot.Close()
		return nil, reason, nil
	}
	window := max(defaultBufferWindow, d.BufferWindow)
	entry := admission{
		EventID: d.Event.ID, Key: key, Started: now, DedupeTill: now.Add(window),
		KeepTill: now.Add(max(window, time.Hour, h.Cooldown)),
	}
	if err := s.save(append(entries, entry)); err != nil {
		slot.Close()
		return nil, "", err
	}
	return slot, "", nil
}

// A role or age change before handoff consumes no local run allowance.
func (s protectionStore) undo(id string) error {
	lock, err := s.lock()
	if err != nil {
		return err
	}
	defer lock.Close()
	entries, err := s.history()
	if err != nil {
		return err
	}
	return s.save(slices.DeleteFunc(entries, func(a admission) bool { return a.EventID == id }))
}
