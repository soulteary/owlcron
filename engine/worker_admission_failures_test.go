package engine

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/soulteary/owlcron/storage"
	"github.com/soulteary/owlcron/types"
)

func TestRemoteLaunchRejectsInvalidAndUnavailableWorkerBeforeRunning(t *testing.T) {
	for _, tt := range []struct {
		name, want string
		prepare    func(*Engine, *types.Job) *types.Job
	}{
		{"nil", "invalid remote job", func(_ *Engine, _ *types.Job) *types.Job { return nil }},
		{"invalid ID", "invalid remote job", func(_ *Engine, job *types.Job) *types.Job { job.ID = ""; return job }},
		{"missing command", "invalid remote job", func(_ *Engine, job *types.Job) *types.Job { job.Command = ""; return job }},
		{"detached", "invalid remote job", func(_ *Engine, job *types.Job) *types.Job { job.Detached = true; return job }},
		{"shutdown", "engine is shutting down", func(e *Engine, job *types.Job) *types.Job { e.cancel(); return job }},
		{"metadata uninitialized", "storage not initialized", func(e *Engine, job *types.Job) *types.Job { e.storage = nil; return job }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			e := jobTestEngine(t)
			marker := filepath.Join(t.TempDir(), "executed")
			job := &types.Job{ID: "incoming", Command: "/usr/bin/touch " + strconv.Quote(marker)}
			if err := e.jobManager.LaunchRemoteJob(tt.prepare(e, job)); err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("unexpected launch error: %v", err)
			}
			if _, err := os.Stat(marker); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("rejected launch executed the command: %v", err)
			}
			if jobs := e.GetActiveJobs(); len(jobs) != 0 {
				t.Fatalf("rejected launch reserved %d jobs", len(jobs))
			}
		})
	}
}

func TestRemoteDispatchStorageFailureLeavesNoLiveOrDurableReservation(t *testing.T) {
	e := jobTestEngine(t)
	base := e.storage
	e.storage = catalogBackendFailure{Storage: base, listKey: "active_jobs", err: storage.ErrUnsupported}
	job := &types.Job{ID: "scheduled", Hostname: "worker", Event: "fixture", Command: "/bin/true"}
	err := e.jobManager.sendJobToRemoteServer(job.Hostname, job)
	if !errors.Is(err, storage.ErrUnsupported) || !strings.Contains(err.Error(), "persist remote reservation") {
		t.Fatalf("failed reservation was reported as a send: %v", err)
	}
	if _, ok := e.LookupJob(job.ID); ok {
		t.Fatal("failed reservation remained visible in active jobs")
	}
	if items, err := base.ListGet(t.Context(), "active_jobs", 0, 0); err != nil || len(items) != 0 {
		t.Fatalf("failed reservation became durable: %d, %v", len(items), err)
	}
}

func TestRemoteDispatchRefusalSettlesTheReservationWithoutRunningLocally(t *testing.T) {
	e := jobTestEngine(t)
	e.multi.Master = false
	marker := filepath.Join(t.TempDir(), "executed")
	job := &types.Job{ID: "scheduled", Hostname: "offline-worker", Event: "fixture", Command: "/usr/bin/touch " + strconv.Quote(marker)}
	e.jobManager.dispatchJob(job)
	finished := waitFinished(t, e, job.ID)
	if finished.Code == 0 || finished.PID != 0 || !strings.Contains(finished.Description, "current leadership required") {
		t.Fatalf("rejected dispatch did not become a failed result: %+v", finished)
	}
	if _, err := os.Stat(marker); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("dispatch refusal ran the worker command: %v", err)
	}
	durable, err := e.storage.ListGet(t.Context(), "active_jobs", 0, 0)
	if err != nil || len(durable) != 0 || len(e.GetActiveJobs()) != 0 {
		t.Fatalf("rejected dispatch retained a reservation: %d, %v", len(durable), err)
	}
}

func TestLocalExecutionFailsBeforeRunningWithUnknownGroup(t *testing.T) {
	e := jobTestEngine(t)
	marker := filepath.Join(t.TempDir(), "executed")
	group := "owlcron-absent-fixture-group"
	job := &types.Job{
		ID: "credential-error", Hostname: e.Hostname(), Event: "fixture",
		Command: "/usr/bin/touch " + strconv.Quote(marker), GID: group,
	}
	e.jobManager.launchLocalJob(job)
	finished := waitFinished(t, e, job.ID)
	if finished.Code == 0 || finished.PID != 0 || !strings.Contains(finished.Description, group) {
		t.Fatalf("invalid group produced unexpected completion: %+v", finished)
	}
	if _, err := os.Stat(marker); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("command executed with an invalid group: %v", err)
	}
}

func TestMultiplexJobStaggersOnlyLaterWorkersAndKeepsIndependentInput(t *testing.T) {
	e := jobTestEngine(t)
	event := &types.Event{ID: "fanout", Title: "Fanout", Target: "workers", Multiplex: true, Stagger: 20, Params: map[string]any{"source": "fixture"}}
	before := time.Now().Unix()
	first := e.jobManager.createJob(event, "worker-a", before, 0)
	later := e.jobManager.createJob(event, "worker-b", before, 2)
	if first.Pending || first.When != 0 || first.Hostname != "worker-a" {
		t.Fatalf("first worker was unexpectedly staggered: %+v", first)
	}
	if !later.Pending || later.When < float64(before+40) || later.When > float64(time.Now().Unix()+40) || later.Hostname != "worker-b" {
		t.Fatalf("later worker did not get its scheduled offset: %+v", later)
	}
	later.Params["source"] = "changed"
	if event.Params["source"] != "fixture" || first.Params["source"] != "fixture" {
		t.Fatal("multiplex workers shared a mutable parameter snapshot")
	}
}

func TestFlushEventQueueReturnsAndClearsOnlyTheRequestedCounter(t *testing.T) {
	e := jobTestEngine(t)
	e.eventQueue["flushed"] = 3
	e.eventQueue["retained"] = 2
	if count := e.FlushEventQueue("flushed"); count != 3 {
		t.Fatalf("flush reported %d waiting jobs", count)
	}
	if count := e.FlushEventQueue("flushed"); count != 0 {
		t.Fatalf("repeated flush observed %d stale jobs", count)
	}
	counts := e.GetEventQueues()
	if len(counts) != 1 || counts["retained"] != 2 {
		t.Fatalf("flush changed another event queue: %v", counts)
	}
}

type workerHistoryChange struct {
	storage.Storage
	afterRead func()
}

func (s workerHistoryChange) Exists(ctx context.Context, key string) (bool, error) {
	found, err := s.Storage.Exists(ctx, key)
	if strings.HasPrefix(key, "deleted_jobs:") {
		s.afterRead()
	}
	return found, err
}

func TestRemoteLaunchDoesNotReplaceCompletionRecordedDuringAdmission(t *testing.T) {
	e := jobTestEngine(t)
	job := &types.Job{ID: "already-finished", Command: "/bin/false"}
	e.storage = workerHistoryChange{Storage: e.storage, afterRead: func() {
		e.AddDeadJob(&types.Job{ID: job.ID, Complete: true, Description: "finished during lookup"})
	}}
	if err := e.jobManager.LaunchRemoteJob(job); err != nil {
		t.Fatal(err)
	}
	finished, ok := e.GetDeadJob(job.ID)
	if !ok || finished.Description != "finished during lookup" || len(e.GetActiveJobs()) != 0 {
		t.Fatalf("admission replaced a recorded completion: %+v", finished)
	}
}
