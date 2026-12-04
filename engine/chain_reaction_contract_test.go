package engine

import (
	"strings"
	"testing"
	"time"

	"github.com/soulteary/owlcron/types"
)

func TestChainReactionPassesSourceDataAndKeepsTargetParameters(t *testing.T) {
	e := jobTestEngine(t)
	event := installTestPlugin(t, e, "read input\nprintf 'input:%s\\n' \"$input\"\nprintf '%s\\n' '{\"complete\":1,\"code\":0}'\n")
	event.Params["answer"] = 10
	if err := e.scheduler.AddEvent(event); err != nil {
		t.Fatal(err)
	}
	source := &types.Job{
		ID: "source-job", Event: "source-event", EventTitle: "Source Event",
		TimeStart: 987, Code: 9, Description: "previous result",
		ChainParams: map[string]any{"answer": 42},
		ChainData:   map[string]any{"result": "finished"},
	}
	if err := e.scheduler.ChainReaction(source, event.ID); err != nil {
		t.Fatal(err)
	}
	job := waitForChainReaction(t, e, event.ID)
	if job.Params["answer"] != 42 || job.Now != int64(source.TimeStart) {
		t.Fatalf("chained job params = %v at %d", job.Params, job.Now)
	}
	if job.Source != "Chain Reaction (Source Event)" || job.SourceEvent != source.Event || job.SourceJob != source.ID {
		t.Fatalf("chained job source = %q, %q, %q", job.Source, job.SourceEvent, job.SourceJob)
	}
	if job.ChainCode != source.Code || job.ChainDescription != source.Description || job.ChainData["result"] != "finished" {
		t.Fatalf("chained job result = %d %q %v", job.ChainCode, job.ChainDescription, job.ChainData)
	}
	stored, ok := e.scheduler.GetEvent(event.ID)
	if !ok || stored.Params["answer"] != 10 || stored.ChainData != nil {
		t.Fatalf("chain mutated the scheduled event: %+v", stored)
	}
}

func TestChainReactionDoesNotDispatchDisabledOrUnknownEvent(t *testing.T) {
	e := jobTestEngine(t)
	source := &types.Job{ID: "source-job"}
	const unknownEvent = "unknown-event"
	if err := e.scheduler.ChainReaction(source, unknownEvent); err == nil || !strings.Contains(err.Error(), "event not found") {
		t.Fatalf("unknown chained event = %v", err)
	}
	if err := e.scheduler.AddEvent(&types.Event{ID: "disabled", Title: "Disabled Event"}); err != nil {
		t.Fatal(err)
	}
	if err := e.scheduler.ChainReaction(source, "disabled"); err != nil {
		t.Fatalf("disabled chained event = %v", err)
	}
	if jobs := e.GetActiveJobs(); len(jobs) != 0 {
		t.Fatalf("rejected chain created jobs: %v", jobs)
	}
	e.mu.Lock()
	e.multi.Master = false
	e.mu.Unlock()
	if err := e.scheduler.ChainReaction(source, "disabled"); err == nil || !strings.Contains(err.Error(), "only master server") {
		t.Fatalf("follower triggered a chain: %v", err)
	}
}

func waitForChainReaction(t *testing.T, e *Engine, targetID string) *types.Job {
	t.Helper()
	var jobID string
	waitForCondition(t, 5*time.Second, func() bool {
		e.mu.RLock()
		defer e.mu.RUnlock()
		for id, job := range e.activeJobs {
			if job.Event == targetID {
				jobID = id
				return true
			}
		}
		for id, job := range e.deadJobs {
			if job.Event == targetID {
				jobID = id
				return true
			}
		}
		return false
	})
	return waitFinished(t, e, jobID)
}
