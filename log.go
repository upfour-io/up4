package main

import (
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"sync"
	"time"
	"unicode"
)

func timestamp(t time.Time) string { return t.UTC().Format("2006-01-02T15:04:05.000Z") }

type logger struct {
	mu    sync.Mutex
	human io.Writer
	file  io.Writer
}

func (l *logger) write(kind, message string, fields map[string]any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	at := timestamp(time.Now())
	if l.human != nil {
		// One record per terminal line, including text originating in a handler or frame.
		line := strings.Map(func(r rune) rune {
			if unicode.IsControl(r) {
				return ' '
			}
			return r
		}, message)
		fmt.Fprintf(l.human, "%s %s", at, line)
		if len(fields) > 0 {
			b, _ := json.Marshal(fields)
			fmt.Fprintf(l.human, " %s", b)
		}
		fmt.Fprintln(l.human)
	}
	if l.file != nil {
		err := json.NewEncoder(l.file).Encode(struct {
			Timestamp string         `json:"timestamp"`
			Kind      string         `json:"kind"`
			Message   string         `json:"message"`
			Fields    map[string]any `json:"fields,omitempty"`
		}{at, kind, message, fields})
		if err != nil {
			if l.human != nil {
				fmt.Fprintf(l.human, "%s cannot write JSON log: %v\n", at, err)
			}
			l.file = nil
		}
	}
}
