package plugin

import (
	"bytes"
	"errors"
	"io"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/soulteary/owlcron/types"
	"go.uber.org/zap"
)

func TestPluginAcceptsFinalProtocolLineWithoutNewline(t *testing.T) {
	executor := NewPluginExecutor(zap.NewNop())
	const script = `printf '%s\n' '{"progress":-1}' '{"progress":2}' '{"complete":false}'
printf '%s' '{"complete":true,"code":3,"description":"planned failure","chain_error":"on-error","chain_params":{"label":"follow-up"}}'
exit 9`
	command := exec.CommandContext(t.Context(), "/bin/sh", "-c", script)
	var log bytes.Buffer
	var progress []float64
	var started int
	result, err := executor.ExecutePrepared(t.Context(), command, &types.Job{}, &log,
		func(pid int) { started = pid },
		func(update map[string]any) {
			if value, ok := update["progress"].(float64); ok {
				progress = append(progress, value)
			}
		})
	if err != nil || started <= 0 || command.ProcessState == nil {
		t.Fatalf("plugin did not start or reap correctly: pid=%d err=%v", started, err)
	}
	if !result.Complete || result.Code != 3 || result.Description != "planned failure" || result.Progress != 1 {
		t.Fatalf("plugin result = %+v", result)
	}
	if result.ChainError != "on-error" || result.ChainParams["label"] != "follow-up" {
		t.Fatalf("chain information was lost: %+v", result)
	}
	if !slices.Equal(progress, []float64{0, 1}) || log.Len() != 0 {
		t.Fatalf("protocol emitted progress %v and log %q", progress, log.String())
	}
}

func TestPluginLargePlainOutputDoesNotPreventCompletion(t *testing.T) {
	output := &bytes.Buffer{}
	result := &PluginResult{}
	writer := &protocolWriter{log: output, result: result}
	large := bytes.Repeat([]byte("x"), 4*1024*1024+1)
	if n, err := writer.Write(large); err != nil || n != len(large) {
		t.Fatalf("write long log = %d, %v", n, err)
	}
	if len(writer.buf) != 0 || !bytes.Equal(output.Bytes(), large) {
		t.Fatalf("large log retained %d bytes and emitted %d", len(writer.buf), output.Len())
	}
	if _, err := writer.Write([]byte(`{"complete":1,"chain":"next"}` + "\n")); err != nil {
		t.Fatal(err)
	}
	if !result.Complete || result.Chain != "next" {
		t.Fatalf("plugin lost completion after large log: %+v", result)
	}
}

func TestPluginReportsStartAndExitFailures(t *testing.T) {
	executor := NewPluginExecutor(zap.NewNop())
	missing := exec.CommandContext(t.Context(), filepath.Join(t.TempDir(), "missing"))
	started := false
	_, err := executor.ExecutePrepared(t.Context(), missing, &types.Job{}, io.Discard, func(int) { started = true }, nil)
	if err == nil || !strings.Contains(err.Error(), "failed to start plugin") || started {
		t.Fatalf("missing executable = %v, started=%v", err, started)
	}

	exits := exec.CommandContext(t.Context(), "/bin/sh", "-c", "exit 5")
	_, err = executor.ExecutePrepared(t.Context(), exits, &types.Job{}, io.Discard, nil, nil)
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 5 || !strings.Contains(err.Error(), "without reporting completion") {
		t.Fatalf("plugin exit error = %v", err)
	}
}
