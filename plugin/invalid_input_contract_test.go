package plugin

import (
	"errors"
	"io"
	"os/exec"
	"strings"
	"testing"

	"github.com/soulteary/owlcron/types"
	"go.uber.org/zap"
)

func TestPluginRejectsUnencodableInputBeforeStarting(t *testing.T) {
	job := &types.Job{ID: "invalid-input", Params: map[string]any{"unsupported": make(chan bool)}}
	cmd := exec.CommandContext(t.Context(), "/bin/cat")
	result, err := NewPluginExecutor(zap.NewNop()).ExecutePrepared(t.Context(), cmd, job, io.Discard, nil, nil)
	if err == nil || !strings.Contains(err.Error(), "unsupported type") || result != nil || cmd.Process != nil {
		t.Fatalf("unencodable input launched a plugin or produced a result: %+v, %v", result, err)
	}
}

func TestLogFailureReapsAPluginWithoutCommandCancellation(t *testing.T) {
	cmd := exec.Command("/bin/sh", "-c", "printf 'fixture output\\n'; exec /bin/sleep 2")
	failure := errors.New("unavailable log output")
	_, err := NewPluginExecutor(zap.NewNop()).ExecutePrepared(t.Context(), cmd, &types.Job{}, errorLogWriter{failure}, nil, nil)
	if !errors.Is(err, failure) || cmd.ProcessState == nil || cmd.ProcessState.Success() {
		t.Fatalf("plugin did not stop after log output failed: %v, process state=%v", err, cmd.ProcessState)
	}
}
