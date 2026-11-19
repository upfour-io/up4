package main

import (
	"io"
	"strings"
	"testing"
)

func TestSSEParserMultilineCommentsAndIDs(t *testing.T) {
	input := ": keepalive 1\r\n" +
		"event: event\r\n" +
		"id: evt-1\r\n" +
		"data: {\"line\":\"one\"}\r\n" +
		"data: {\"second\":true}\r\n\r\n" +
		"event: role\n" +
		"id:\n" +
		"data: {\"assignments\":[]}\n\n"

	parser := newSSEParser(strings.NewReader(input))
	first, err := parser.next()
	if err != nil {
		t.Fatalf("first frame: %v", err)
	}
	if first.Event != "event" || first.ID != "evt-1" {
		t.Fatalf("first frame metadata = %#v", first)
	}
	if first.Data != "{\"line\":\"one\"}\n{\"second\":true}" {
		t.Fatalf("multiline data = %q", first.Data)
	}
	second, err := parser.next()
	if err != nil {
		t.Fatalf("second frame: %v", err)
	}
	if second.Event != "role" || second.ID != "" || second.Data != "{\"assignments\":[]}" {
		t.Fatalf("second frame = %#v", second)
	}
	if _, err := parser.next(); err != io.EOF {
		t.Fatalf("parser EOF = %v", err)
	}
}

func TestSSEParserIgnoresIncompleteFrameAtEOF(t *testing.T) {
	parser := newSSEParser(strings.NewReader("event: event\ndata: incomplete"))
	if _, err := parser.next(); err != io.EOF {
		t.Fatalf("incomplete frame = %v", err)
	}
}

func TestSSEParserDataWithoutColon(t *testing.T) {
	parser := newSSEParser(strings.NewReader("data\n\n"))
	frame, err := parser.next()
	if err != nil {
		t.Fatalf("frame: %v", err)
	}
	if frame.Data != "" {
		t.Fatalf("data without colon = %q", frame.Data)
	}
}

func TestSSEParserBoundsAnUnterminatedLine(t *testing.T) {
	parser := newSSEParser(strings.NewReader("data: " + strings.Repeat("x", maxSSELineBytes+1)))
	if _, err := parser.next(); err == nil || !strings.Contains(err.Error(), "exceeds") {
		t.Fatalf("oversized line error = %v", err)
	}
}
