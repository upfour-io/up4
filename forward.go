package main

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"
)

func (e *engine) executeForward(ctx context.Context, h handlerConfig, body []byte) (int, string) {
	if err := localForwardURL(h.URL); err != nil {
		e.writeLog("handler.forward", "forward destination is not local", map[string]any{"handler": h.Name, "error": err.Error()})
		return -1, "failed"
	}
	secret := h.Secret
	if secret == "" && h.SecretEnv != "" {
		secret = os.Getenv(h.SecretEnv)
	}
	if secret == "" {
		e.writeLog("handler.forward", "forward handler has no signing secret", map[string]any{"handler": h.Name})
		return -1, "failed"
	}
	timestampUnix := time.Now().Unix()
	timestampText := strconv.FormatInt(timestampUnix, 10)
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write([]byte(timestampText))
	_, _ = mac.Write([]byte("."))
	_, _ = mac.Write(body)
	signature := hex.EncodeToString(mac.Sum(nil))
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, h.URL, strings.NewReader(string(body)))
	if err != nil {
		e.writeLog("handler.forward", "could not build forward request", map[string]any{"handler": h.Name, "error": err.Error()})
		return -1, "failed"
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Up4-Signature", fmt.Sprintf("t=%s,v1=%s", timestampText, signature))
	client := newForwardClient()
	response, err := client.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return -1, "timeout"
		}
		e.writeLog("handler.forward", "forward request failed", map[string]any{"handler": h.Name, "error": err.Error()})
		return -1, "failed"
	}
	defer response.Body.Close()
	if response.StatusCode >= 200 && response.StatusCode < 300 {
		return 0, "succeeded"
	}
	// Do not copy the local endpoint's response body into an upfour report.
	e.writeLog("handler.forward", "forward endpoint returned an error", map[string]any{"handler": h.Name, "status": response.StatusCode})
	return response.StatusCode, "failed"
}
