package engine

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/soulteary/owlcron/storage"
	"github.com/soulteary/owlcron/types"
)

func TestClusterCompletionKeepsReservationUntilStoredLogIsDurable(t *testing.T) {
	e, peer, final := clusterCompletionFixture(t, "awaited-log")
	const payload = "complete worker log"
	final.LogFileSize = int64(len(payload))
	message := map[string]any{"job": remoteResultFields(t, final), "log_stored": true}
	e.comm.handleSlaveFinishJob(peer, message)
	assertRemoteCompletionStillPending(t, e, final.ID)
	if _, err := e.jobLogAppend(t.Context(), final.ID, 0, []byte(payload), false, 512); err != nil {
		t.Fatal(err)
	}
	e.comm.handleSlaveFinishJob(peer, message)
	assertRemoteCompletionStillPending(t, e, final.ID)
	if _, err := e.jobLogAppend(t.Context(), final.ID, int64(len(payload)), nil, true, 512); err != nil {
		t.Fatal(err)
	}
	e.comm.handleSlaveFinishJob(peer, message)
	assertRemoteCompletionCommitted(t, e, peer, final.ID, payload)
}

func TestClusterCompletionRetriesLegacyInlineLogAfterWriteFailure(t *testing.T) {
	e, peer, final := clusterCompletionFixture(t, "legacy-inline")
	const payload = "legacy worker output"
	message := remoteResultFields(t, final)
	message["log"] = payload
	healthy := e.storage
	e.storage = &injectedStorage{Storage: healthy, failWrites: true}
	e.comm.handleSlaveFinishJob(peer, message)
	assertRemoteCompletionStillPending(t, e, final.ID)
	e.storage = healthy
	e.comm.handleSlaveFinishJob(peer, message)
	assertRemoteCompletionCommitted(t, e, peer, final.ID, payload)
}

type remoteRetentionOutage struct {
	storage.Storage
	failKey string
}

func (s remoteRetentionOutage) Exists(ctx context.Context, key string) (bool, error) {
	if key == s.failKey {
		return false, errors.New("history marker unavailable")
	}
	return s.Storage.Exists(ctx, key)
}

func TestClusterCompletionDoesNotReviveArchivedJobs(t *testing.T) {
	e, peer, final := clusterCompletionFixture(t, "retired-result")
	result := remoteResultFields(t, final)
	healthy := e.storage
	e.storage = remoteRetentionOutage{healthy, "deleted_jobs:" + final.ID}
	e.comm.handleSlaveFinishJob(peer, result)
	assertRemoteCompletionStillPending(t, e, final.ID)
	e.storage = healthy
	delete(e.activeJobs, final.ID)
	if err := e.storage.Put(t.Context(), "deleted_jobs:"+final.ID, []byte(`{"deleted":true}`)); err != nil {
		t.Fatal(err)
	}
	e.comm.handleSlaveFinishJob(peer, result)
	if _, pres := peer.ActiveJobs[final.ID]; pres {
		t.Fatal("already archived result retained a worker reservation")
	}
	if _, err := e.storage.Get(t.Context(), "jobs:"+final.ID); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("archived result recreated its history: %v", err)
	}
}

func clusterCompletionFixture(t *testing.T, id string) (*Engine, *SlaveConnection, *types.Job) {
	t.Helper()
	e := jobTestEngine(t)
	peer := &SlaveConnection{Hostname: "fixture-worker", ActiveJobs: map[string]*types.Job{}}
	job := &types.Job{ID: id, Event: "scheduled", Hostname: peer.Hostname, TimeStart: 1}
	peer.ActiveJobs[id] = types.CloneJob(job)
	e.activeJobs[id] = job
	final := types.CloneJob(job)
	final.Complete = true
	final.TimeEnd = 2
	return e, peer, final
}

func remoteResultFields(t *testing.T, job *types.Job) map[string]any {
	t.Helper()
	raw, err := json.Marshal(job)
	if err != nil {
		t.Fatal(err)
	}
	var fields map[string]any
	if err := json.Unmarshal(raw, &fields); err != nil {
		t.Fatal(err)
	}
	return fields
}

func assertRemoteCompletionStillPending(t *testing.T, e *Engine, id string) {
	t.Helper()
	if job := e.GetActiveJobs()[id]; job == nil || job.Complete {
		t.Fatalf("failed completion removed its reservation: %+v", job)
	}
	if _, seen := e.GetDeadJob(id); seen {
		t.Fatal("failed completion was reported as done")
	}
}

func assertRemoteCompletionCommitted(t *testing.T, e *Engine, peer *SlaveConnection, id, payload string) {
	t.Helper()
	if job, ok := e.GetDeadJob(id); !ok || !job.Complete || job.StorageError != "" || job.LogFileSize != int64(len(payload)) {
		t.Fatalf("worker completion was not committed: %+v", job)
	}
	if _, seen := peer.ActiveJobs[id]; seen {
		t.Fatal("committed result retained a worker reservation")
	}
	got, _, err := e.ReadJobLogRange(t.Context(), id, 0, 512)
	if err != nil || string(got) != payload {
		t.Fatalf("committed log = %q, %v", got, err)
	}
}
