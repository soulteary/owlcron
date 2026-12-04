package plugin

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"testing"

	"github.com/soulteary/owlcron/types"
	"go.uber.org/zap"
)

func TestExecutorUsesConfiguredWorkingDirectoryAndEnvironment(t *testing.T) {
	dir := t.TempDir()
	script := filepath.Join(t.TempDir(), "plugin with spaces")
	if err := os.WriteFile(filepath.Join(dir, "marker"), []byte("ready"), 0600); err != nil {
		t.Fatal(err)
	}
	program := `if [ -f marker ] && [ "$OWLCRON_EXECUTION_MARKER" = configured ]; then
    printf '%s\n' '{"complete":1,"code":0,"description":"configuration applied"}'
else
    printf '%s\n' '{"complete":1,"code":3,"description":"missing execution settings"}'
fi
`
	if err := os.WriteFile(script, []byte(program), 0600); err != nil {
		t.Fatal(err)
	}
	executor := NewPluginExecutor(zap.NewNop())
	job := &types.Job{ID: "fixture-execution"}
	settings := &types.Plugin{Command: "/bin/sh " + strconv.Quote(script), CWD: dir, Env: map[string]string{"OWLCRON_EXECUTION_MARKER": "configured"}}
	result, err := executor.Execute(t.Context(), job, settings)
	if err != nil || result == nil || !result.Complete || result.Code != 0 || result.Description != "configuration applied" || job.PID <= 0 {
		t.Fatalf("plugin execution = %+v (pid=%d), %v", result, job.PID, err)
	}
}

func TestCommandParserKeepsEscapedAndExplicitlyEmptyArguments(t *testing.T) {
	for _, tc := range []struct {
		input, command string
		args           []string
	}{
		{" \t\n", "", nil},
		{"one two\\ words\tthree\n''", "one", []string{"two words", "three", ""}},
		{`program 'literal\slash' "quoted\"text"`, "program", []string{`literal\slash`, `quoted"text`}},
	} {
		command, args := ParseCommand(tc.input)
		if command != tc.command || !slices.Equal(args, tc.args) {
			t.Fatalf("ParseCommand(%q) = %q %q", tc.input, command, args)
		}
	}
}

type shortFixtureLog struct{}

func (shortFixtureLog) Write(data []byte) (int, error) { return len(data) - 1, nil }

func TestPluginLogWriterTracksFirstShortWriteAndCancelsOnce(t *testing.T) {
	canceled := 0
	writer := &lockedWriter{writer: shortFixtureLog{}, onError: func() { canceled++ }}
	for range 2 {
		if _, err := writer.Write([]byte("message")); !errors.Is(err, io.ErrShortWrite) {
			t.Fatalf("short write = %v", err)
		}
	}
	if canceled != 1 || !errors.Is(writer.Err(), io.ErrShortWrite) {
		t.Fatalf("cancellation=%d error=%v", canceled, writer.Err())
	}
}

func TestPluginCatalogReturnsASeparateSnapshot(t *testing.T) {
	manager := NewPluginManager(zap.NewNop())
	one := &types.Plugin{ID: "first", Title: "First"}
	manager.AddPlugin(one)
	manager.AddPlugin(&types.Plugin{ID: "second", Title: "Second"})
	snapshot := manager.GetAllPlugins()
	if len(snapshot) != 2 || snapshot["first"] != one {
		t.Fatalf("catalog snapshot = %+v", snapshot)
	}
	delete(snapshot, "first")
	if got, ok := manager.GetPlugin("first"); !ok || got != one {
		t.Fatal("editing a snapshot removed a live catalog entry")
	}
	manager.RemovePlugin("second")
	if _, ok := manager.GetPlugin("second"); ok {
		t.Fatal("removed plugin remained in catalog")
	}
}
