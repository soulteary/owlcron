package engine

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/soulteary/owlcron/storage"
	"github.com/soulteary/owlcron/types"
)

func TestRuntimeJobUpdateRejectsInvalidPatchWithoutReplacingReservation(t *testing.T) {
	e := jobTestEngine(t)
	job := &types.Job{ID: "running", Hostname: e.Hostname(), Event: "report", Timeout: 60, Progress: 0.5, UpdateVersion: 4}
	e.activeJobs[job.ID] = job
	for _, try := range []struct {
		id, want string
		patch    map[string]any
	}{
		{"missing", "job not found", map[string]any{"timeout": 10}},
		{job.ID, "cannot unmarshal", map[string]any{"retries": "too many"}},
		{job.ID, "must be non-negative", map[string]any{"log_max_size": -1}},
		{job.ID, "between zero and one", map[string]any{"progress": 2}},
	} {
		updated, err := e.UpdateActiveJob(try.id, try.patch)
		if err == nil || !strings.Contains(err.Error(), try.want) || updated != nil {
			t.Fatalf("invalid patch returned %+v, %v, want %q", updated, err, try.want)
		}
	}
	got, ok := e.LookupJob(job.ID)
	if !ok || got.Timeout != 60 || got.Progress != 0.5 || got.UpdateVersion != 4 || got.LogMaxSize != 0 {
		t.Fatalf("invalid patch changed reservation: %+v", got)
	}
}

func TestRuntimeJobReportsDurableReservationAndDeliveryFailures(t *testing.T) {
	for _, tt := range []struct {
		name        string
		persistence bool
	}{
		{"storage fails", true},
		{"worker unavailable", false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			e := jobTestEngine(t)
			e.multi.Master = false
			job := &types.Job{ID: "running", Hostname: "remote-worker", Event: "report", Timeout: 60, UpdateVersion: 4}
			e.activeJobs[job.ID] = job
			base := e.storage
			if tt.persistence {
				e.storage = catalogBackendFailure{Storage: base, listKey: "active_jobs", err: storage.ErrUnsupported}
			}
			updated, err := e.UpdateActiveJob(job.ID, map[string]any{"timeout": 90, "command": "/bin/false"})
			if err == nil || updated == nil || updated.Timeout != 90 || updated.UpdateVersion != 5 || updated.Command != "" {
				t.Fatalf("runtime write returned %+v, %v", updated, err)
			}
			assertRuntimeJobPersistence(t, base, job.ID, tt.persistence, err)
		})
	}
}

func assertRuntimeJobPersistence(t *testing.T, store storage.Storage, id string, failed bool, updateErr error) {
	t.Helper()
	durable, err := store.ListGet(t.Context(), "active_jobs", 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if failed {
		if !errors.Is(updateErr, storage.ErrUnsupported) || len(durable) != 0 {
			t.Fatalf("failed storage reported %v and reservations %v", updateErr, durable)
		}
		return
	}
	if !strings.Contains(updateErr.Error(), "current leadership required") || len(durable) != 1 || storageItemID(durable[0]) != id {
		t.Fatalf("worker delivery failure reported %v and reservations %v", updateErr, durable)
	}
}

func TestRemoteCompletionReplayDropsRetiredWorkAndKeepsUnacknowledgedWork(t *testing.T) {
	e := jobTestEngine(t)
	e.multi.Master = false
	ctx := t.Context()
	hostname := e.Hostname()
	for _, job := range []*types.Job{
		{ID: "other-worker", Hostname: "unrelated"},
		{ID: "retired", Hostname: hostname},
		{ID: "inflight", Hostname: hostname},
	} {
		entry := map[string]any{"id": job.ID, "job": job}
		if err := e.storage.ListPush(ctx, "remote_completions", entry); err != nil {
			t.Fatal(err)
		}
	}
	if err := e.storage.Put(ctx, "deleted_jobs:retired", []byte("{}")); err != nil {
		t.Fatal(err)
	}
	// No current master can accept the pending work. The retired job is removed
	// while the ordinary completion remains durably queued.
	e.jobManager.RetryRemoteCompletions()
	items, err := e.storage.ListGet(ctx, "remote_completions", 0, 0)
	if err != nil || len(items) != 2 || storageItemID(items[0]) != "other-worker" || storageItemID(items[1]) != "inflight" {
		t.Fatalf("completion replay changed pending ownership: %+v, %v", items, err)
	}
}

func TestAbortReportsMissingLocalProcessAndUnavailableRemoteLeadership(t *testing.T) {
	e := jobTestEngine(t)
	e.multi.Master = false
	const reason = "operator request"
	for _, tt := range []struct {
		id, host, want string
	}{
		{"local-checkpoint", e.Hostname(), "job is not running"},
		{"remote-checkpoint", "unreachable-worker", "current leadership required"},
	} {
		e.activeJobs[tt.id] = &types.Job{ID: tt.id, Hostname: tt.host, Event: "fixture"}
		if err := e.jobManager.AbortJob(tt.id, reason); err == nil || !strings.Contains(err.Error(), tt.want) {
			t.Fatalf("abort for %q reported %v, want %q", tt.id, err, tt.want)
		}
		state, ok := e.LookupJob(tt.id)
		if !ok || state.AbortReason != reason {
			t.Fatalf("abort for %q did not retain recorded reason", tt.id)
		}
	}
}

func TestCompletionEnqueueRefusesToExposeMissingLogAndRetiredJobs(t *testing.T) {
	e := jobTestEngine(t)
	ctx := t.Context()
	if err := e.storage.Put(ctx, "deleted_jobs:retired", []byte("{}")); err != nil {
		t.Fatal(err)
	}
	if err := e.jobManager.enqueueRemoteCompletion(&types.Job{ID: "retired", Complete: true}); err != nil {
		t.Fatal(err)
	}
	if err := e.jobManager.enqueueRemoteCompletion(&types.Job{ID: "missing-content", Complete: true, LogFileSize: 8}); err == nil {
		t.Fatal("completion with missing durable content was queued")
	}
	items, err := e.storage.ListGet(ctx, "remote_completions", 0, 0)
	if err != nil || len(items) != 0 {
		t.Fatalf("ineligible completions were published: %+v, %v", items, err)
	}
	if err := e.jobManager.enqueueRemoteCompletion(&types.Job{ID: "ready", Complete: true, LogFile: "/fixture/private.log"}); err != nil {
		t.Fatal(err)
	}
	var stored struct{ Job *types.Job }
	items, err = e.storage.ListGet(ctx, "remote_completions", 0, 0)
	if err != nil || len(items) != 1 {
		t.Fatalf("completion did not become durable: %+v, %v", items, err)
	}
	raw, err := json.Marshal(items[0])
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, &stored); err != nil || stored.Job == nil || stored.Job.ID != "ready" || stored.Job.LogFile != "" {
		t.Fatalf("completion retained unexpected job data: %+v, %v", stored.Job, err)
	}
}
