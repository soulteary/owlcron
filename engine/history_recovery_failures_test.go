package engine

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/soulteary/owlcron/types"
)

func TestHistoryMaintenanceRetainsLocalLogsWhenOutboxCannotBeRead(t *testing.T) {
	e := jobTestEngine(t)
	job := syncFixture(t, e, "awaiting-history-cleanup", "retained local log")
	now := time.Unix(100000, 0)
	if err := e.storage.Put(t.Context(), "deleted_job_logs:"+job.ID, []byte("{}")); err != nil {
		t.Fatal(err)
	}
	for _, malformed := range []string{"{", `[{"not_an_id":"worker"}]`, `["old unexpected entry"]`} {
		if err := e.storage.Put(t.Context(), "remote_completions", []byte(malformed)); err != nil {
			t.Fatal(err)
		}
		if err := e.RunHistoryMaintenance(t.Context(), now); err == nil {
			t.Fatalf("maintenance succeeded with an unreadable outbox: %q", malformed)
		}
		if data, err := os.ReadFile(job.LogFile); err != nil || string(data) != "retained local log" {
			t.Fatalf("unreadable outbox led to log removal: %q, %v", data, err)
		}
	}
	if err := e.storage.Delete(t.Context(), "remote_completions"); err != nil {
		t.Fatal(err)
	}
	if err := e.RunHistoryMaintenance(t.Context(), now); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(job.LogFile); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("maintenance did not resume pending removal: %v", err)
	}
}

func TestHistoryMaintenanceRejectsNonDirectoryJobLogLocation(t *testing.T) {
	e := jobTestEngine(t)
	if err := os.MkdirAll(e.config.LogDir, 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(e.config.LogDir, "jobs")
	writeLocalLog(t, path, "unexpected retained file")
	if err := e.RunHistoryMaintenance(t.Context(), time.Unix(100000, 0)); err == nil || !strings.Contains(err.Error(), "unsafe local job log directory") {
		t.Fatalf("invalid log directory returned %v", err)
	}
	if data, err := os.ReadFile(path); err != nil || string(data) != "unexpected retained file" {
		t.Fatalf("maintenance changed the invalid path: %q, %v", data, err)
	}
}

func TestHistoryCacheRetentionWaitsForCompletionSpoolAndOutbox(t *testing.T) {
	e := jobTestEngine(t)
	now := time.Unix(100000, 0)
	const id = "cleared-history"
	job := &types.Job{ID: id, Hostname: e.Hostname(), Complete: true}
	e.AddDeadJob(job)
	if err := e.storage.Put(t.Context(), "deleted_jobs:"+id, []byte("{}")); err != nil {
		t.Fatal(err)
	}
	if err := e.jobManager.writeCompletionSpool(job); err != nil {
		t.Fatal(err)
	}
	if err := e.evictDeletedHistory(t.Context(), 100); err != nil {
		t.Fatal(err)
	}
	assertRetainedCompletionCache(t, e, id)
	if err := e.jobManager.removeCompletionSpool(id); err != nil {
		t.Fatal(err)
	}
	if err := e.storage.ListPush(t.Context(), "remote_completions", job); err != nil {
		t.Fatal(err)
	}
	if err := e.evictDeletedHistory(t.Context(), 100); err != nil {
		t.Fatal(err)
	}
	assertRetainedCompletionCache(t, e, id)
	if err := e.storage.Delete(t.Context(), "remote_completions"); err != nil {
		t.Fatal(err)
	}
	if err := e.RunHistoryMaintenance(t.Context(), now); err != nil {
		t.Fatal(err)
	}
	if _, ok := e.GetDeadJob(id); ok {
		t.Fatal("acknowledged completion cache was retained")
	}
	if _, err := e.storage.Get(t.Context(), "deleted_jobs:"+id); err != nil {
		t.Fatalf("cache eviction removed the history tombstone: %v", err)
	}
}

func assertRetainedCompletionCache(t *testing.T, e *Engine, id string) {
	t.Helper()
	if job, ok := e.GetDeadJob(id); !ok || !job.Complete {
		t.Fatalf("pending completion lost from cache: %+v", job)
	}
}
