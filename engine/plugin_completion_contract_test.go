package engine

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/soulteary/owlcron/types"
)

func TestPluginCompletionAppliesPermittedEventPatchAndLaunchesChain(t *testing.T) {
	e := jobTestEngine(t)
	e.config.AllowEventUpdatesFromJobs = true
	source := installTestPlugin(t, e, `printf '%s\n' '{"complete":1,"code":0,"description":"first done","label":"Summary","perf":{"elapsed":1},"table":{"title":"Counts","rows":[["ok",2]]},"html":{"content":"<p>Saved</p>"},"chain":"follow-up","chain_data":{"done":2},"chain_params":{"answer":77},"update_event":{"title":"Updated title"}}'`)
	followup := registerCompletionTarget(t, e, "follow-up")

	ids, err := e.jobManager.LaunchJobWithIDs(source, 123)
	if err != nil || len(ids) != 1 {
		t.Fatalf("launch source = %v %v", ids, err)
	}
	root := waitFinished(t, e, ids[0])
	assertPluginReportSaved(t, root)
	chained := waitForChainReaction(t, e, followup.ID)
	if chained.SourceJob != root.ID || chained.ChainData["done"] != float64(2) || chained.Params["answer"] != float64(77) {
		t.Fatalf("chain inputs = %+v", chained)
	}
	waitForCondition(t, 3*time.Second, func() bool {
		got, ok := e.scheduler.GetEvent(source.ID)
		return ok && got.Title == "Updated title"
	})
}

func TestPluginFailureSelectsErrorChainAndIgnoresDisallowedEventPatch(t *testing.T) {
	e := jobTestEngine(t)
	source := installTestPlugin(t, e, `printf '%s\n' '{"complete":1,"code":7,"description":"source stopped","chain_error":"error-follow-up","update_event":{"title":"Should not change"}}'`)
	followup := registerCompletionTarget(t, e, "error-follow-up")
	ids, err := e.jobManager.LaunchJobWithIDs(source, 123)
	if err != nil || len(ids) != 1 {
		t.Fatalf("launch source = %v %v", ids, err)
	}
	root := waitFinished(t, e, ids[0])
	chained := waitForChainReaction(t, e, followup.ID)
	if root.Code != 7 || chained.SourceJob != root.ID || chained.ChainCode != 7 || chained.ChainDescription != "source stopped" {
		t.Fatalf("error chain = %+v", chained)
	}
	current, ok := e.scheduler.GetEvent(source.ID)
	if !ok || current.Title != source.Title {
		t.Fatalf("event changed despite updates being disabled: %+v", current)
	}
}

func registerCompletionTarget(t *testing.T, e *Engine, id string) *types.Event {
	t.Helper()
	script := filepath.Join(t.TempDir(), "follow-up.sh")
	if err := os.WriteFile(script, []byte("printf '%s\\n' '{\"complete\":1,\"code\":0}'\n"), 0700); err != nil {
		t.Fatal(err)
	}
	plugin := &types.Plugin{ID: id, Title: id, Enabled: true, Command: "/bin/sh " + script, Params: []*types.PluginParam{{ID: "answer", Type: "text"}}}
	if err := e.jobManager.SavePluginToStorage(plugin); err != nil {
		t.Fatal(err)
	}
	event := &types.Event{ID: id, Title: id, Enabled: true, Target: "local", Plugin: id}
	if err := e.scheduler.AddEvent(event); err != nil {
		t.Fatal(err)
	}
	return event
}

func assertPluginReportSaved(t *testing.T, job *types.Job) {
	t.Helper()
	table, tableOK := job.Table.(map[string]any)
	html, htmlOK := job.HTML.(map[string]any)
	perf, perfOK := job.Perf.(map[string]any)
	if job.Code != 0 || job.Label != "Summary" || !tableOK || table["title"] != "Counts" || !htmlOK || html["content"] != "<p>Saved</p>" || !perfOK || perf["elapsed"] != float64(1) {
		t.Fatalf("plugin report = %+v", job)
	}
}
