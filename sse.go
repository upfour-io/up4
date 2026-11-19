package main

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"strings"
)

const maxSSELineBytes = 1 << 20

// sseFrame is the wire representation of one server-sent event. Data lines are
// joined with a newline as required by the SSE specification. Comments are
// intentionally not returned as frames because the stream reader observes
// their bytes through activityReader.
type sseFrame struct {
	Event string
	ID    string
	Data  string
}

// sseParser parses an SSE response without imposing bufio.Scanner's small
// token limit. A single event package may be larger than Scanner's default
// 64 KiB limit, so ReadString is used instead.
type sseParser struct {
	reader *bufio.Reader
	event  string
	id     string
	data   []string
}

func newSSEParser(reader io.Reader) *sseParser {
	return &sseParser{reader: bufio.NewReader(reader)}
}

// next returns the next complete SSE event. A partial event at EOF is not
// delivered. That avoids running a handler for a frame whose terminating blank
// line never arrived.
func (p *sseParser) next() (sseFrame, error) {
	for {
		line, err := p.readLine()
		if line != "" || err == nil {
			if line == "" {
				if len(p.data) == 0 && p.event == "" && p.id == "" {
					if err != nil {
						return sseFrame{}, err
					}
					continue
				}
				frame := sseFrame{Event: p.event, ID: p.id, Data: strings.Join(p.data, "\n")}
				p.event = ""
				p.id = ""
				p.data = nil
				if err != nil && errors.Is(err, io.EOF) {
					// A blank line was read together with EOF. It is a complete
					// frame and must still be delivered.
					return frame, nil
				}
				return frame, nil
			}
			if strings.HasPrefix(line, ":") {
				if err != nil {
					return sseFrame{}, err
				}
				continue
			}
			field, value, hasValue := strings.Cut(line, ":")
			if hasValue && strings.HasPrefix(value, " ") {
				value = value[1:]
			}
			if !hasValue {
				value = ""
			}
			switch field {
			case "event":
				p.event = value
			case "id":
				// A NUL is forbidden by the SSE grammar. Ignoring that field
				// leaves the previous cursor intact.
				if !strings.ContainsRune(value, '\x00') {
					p.id = value
				}
			case "data":
				p.data = append(p.data, value)
			}
		}
		if err != nil {
			return sseFrame{}, err
		}
	}
}

func (p *sseParser) readLine() (string, error) {
	var line []byte
	for {
		part, prefix, err := p.reader.ReadLine()
		if len(line)+len(part) > maxSSELineBytes {
			return "", fmt.Errorf("SSE line exceeds %d bytes", maxSSELineBytes)
		}
		line = append(line, part...)
		if !prefix {
			return string(line), err
		}
		if err != nil {
			return "", err
		}
	}
}

// activityReader lets the watchdog distinguish a healthy keepalive comment
// from a completely silent connection. The notification is best effort since
// the watchdog only needs to know that at least one byte arrived.
type activityReader struct {
	reader   io.Reader
	activity chan<- struct{}
}

func (r activityReader) Read(p []byte) (int, error) {
	n, err := r.reader.Read(p)
	if n > 0 {
		select {
		case r.activity <- struct{}{}:
		default:
		}
	}
	return n, err
}
