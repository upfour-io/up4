package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"regexp"
	"time"
)

// Plan 116 R24 (E8): every connected machine receives every event. A handler
// that runs once per disturbance (runs_on: one, the default for exec and
// forward) first takes a lock at upfour; the first machine to get it acts, the
// others log who did. The lock outlives the run by the handler's cooldown, so
// the cooldown holds for every machine. Without a lock the handler does not
// start.

const (
	// lockBuffer is added to the handler timeout while it runs: time to stop
	// a process that overran and to end the lock afterwards. A machine that
	// stops mid-run leaves the lock until then; upfour records the run as unknown.
	lockBuffer = 30 * time.Second
	// lockHoldMax is the longest hold upfour accepts in one request.
	lockHoldMax = 24 * time.Hour
	// lockAttempts bounds the tries for one lock request.
	lockAttempts = 3
	// lockRequestTimeout bounds one try.
	lockRequestTimeout = 5 * time.Second
)

// lockRetryPause is the first pause between tries; tests shorten it.
var lockRetryPause = 250 * time.Millisecond

var uuidText = regexp.MustCompile(`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`)

// lockKey names one action across machines: the handler, or its lock group,
// for one client and target host. Test events lock apart from real ones, so a
// test never holds back a real run.
func lockKey(h handlerConfig, clientID, host string, simulated bool) string {
	name := "handler|" + h.Name
	if h.Lock != "" {
		name = "lock|" + h.Lock
	}
	space := "live"
	if simulated {
		space = "simulated"
	}
	sum := sha256.Sum256([]byte(space + "|" + clientID + "|" + name + "|" + host))
	return hex.EncodeToString(sum[:])
}

type lockRequest struct {
	ClientID   *string `json:"client_id"`
	Key        string  `json:"key"`
	EventID    string  `json:"event_id"`
	IncidentID *string `json:"incident_id,omitempty"`
	Handler    string  `json:"handler"`
	Kind       string  `json:"kind"`
	HoldMS     int64   `json:"hold_ms"`
}

type lockHolder struct {
	RunnerID string `json:"runner_id"`
	Name     string `json:"name"`
}

type lockAnswer struct {
	Acquired  bool        `json:"acquired"`
	Token     string      `json:"token"`
	ExpiresAt time.Time   `json:"expires_at"`
	Holder    *lockHolder `json:"holder"`
}

// takeLock asks upfour for the lock of one run. An answer without Acquired names
// the machine that holds it. An error means no lock could be taken.
func (e *engine) takeLock(ctx context.Context, h handlerConfig, d delivery, key string) (lockAnswer, error) {
	in := lockRequest{Key: key, EventID: d.Event.ID, Handler: h.Name, Kind: h.Type, HoldMS: (h.Timeout + lockBuffer).Milliseconds()}
	if d.Event.ClientID != "" {
		client := d.Event.ClientID
		in.ClientID = &client
	}
	// A test event's incident does not exist; upfour keeps only real ones.
	if id := d.Event.IncidentID; id != "" && !d.Event.Simulated && uuidText.MatchString(id) {
		in.IncidentID = &id
	}
	data, err := json.Marshal(in)
	if err != nil {
		return lockAnswer{}, err
	}
	var out lockAnswer
	err = e.lockRequest(ctx, "/v1/runner/locks", data, &out)
	if err == nil && out.Acquired && out.Token == "" {
		err = errors.New("lock answer without a token")
	}
	return out, err
}

// endLock ends the run behind a lock. hold keeps the lock for the handler's
// cooldown; zero frees it at once, for a run that never started. It is sent
// even while the CLI stops, so the cooldown holds.
func (e *engine) endLock(ctx context.Context, token string, hold time.Duration) error {
	id, err := segment(token)
	if err != nil {
		return err
	}
	data, err := json.Marshal(map[string]int64{"hold_ms": hold.Milliseconds()})
	if err != nil {
		return err
	}
	return e.lockRequest(context.WithoutCancel(ctx), "/v1/runner/locks/"+id+"/finish", data, nil)
}

// lockRequest sends one lock request and tries again after a network error,
// a rate limit or a server error. Repeating is safe: upfour hands the same
// machine its token again for the same run, and an ended lock stays ended.
func (e *engine) lockRequest(ctx context.Context, path string, data []byte, out any) error {
	pause := lockRetryPause
	for attempt := 1; ; attempt++ {
		try, cancel := context.WithTimeout(ctx, lockRequestTimeout)
		err := e.api.jsonOnce(try, http.MethodPost, path, data, out)
		cancel()
		if err == nil || attempt >= lockAttempts || ctx.Err() != nil {
			return err
		}
		var remote *apiError
		var network *url.Error
		wait := pause
		switch {
		case errors.As(err, &remote) && (remote.Status == http.StatusTooManyRequests || remote.Status >= 500):
			wait = min(max(wait, remote.RetryAfter), 2*time.Second)
		case errors.As(err, &network):
		default:
			return err
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return err
		case <-timer.C:
		}
		pause *= 2
	}
}
