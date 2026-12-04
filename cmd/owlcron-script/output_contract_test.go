package main

import (
	"bytes"
	"encoding/json"
	"io"
	"path/filepath"
	"strings"
	"testing"
)

func TestAdapterReportsMissingExecutableOnProtocolOutput(t *testing.T) {
	command := filepath.Join(t.TempDir(), "missing")
	var out, logs bytes.Buffer
	status := run(t.Context(), []string{command}, strings.NewReader("{}"), &out, &logs)
	var result struct {
		Complete    bool
		Code        int
		Description string
	}
	if err := json.Unmarshal(out.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	if status != 1 || !result.Complete || result.Code != 1 || result.Description != "script could not complete" || logs.Len() != 0 {
		t.Fatalf("status=%d, result=%+v, logs=%q", status, result, logs.String())
	}
}

func TestAdapterReturnsFailureWhenCompletionCannotBeWritten(t *testing.T) {
	reader, writer := io.Pipe()
	if err := reader.Close(); err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	var logs bytes.Buffer
	status := run(t.Context(), []string{"/bin/cat"}, strings.NewReader(`{"text":"fixture"}`), writer, &logs)
	if status != 1 || logs.String() != "{\"text\":\"fixture\"}\n" {
		t.Fatalf("status=%d, logs=%q", status, logs.String())
	}
}
