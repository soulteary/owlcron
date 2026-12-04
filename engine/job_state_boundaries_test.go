package engine

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/soulteary/owlcron/storage"
	"github.com/soulteary/owlcron/types"
)

func TestActiveJobProgressClampsAndReturnsDetachedSnapshot(t *testing.T) {
	e := jobTestEngine(t)
	const id = "active-progress"
	e.activeJobs[id] = &types.Job{ID: id, Params: map[string]any{"format": "original"}}
	for _, tc := range []struct{ input, want float64 }{{-0.2, 0}, {0.4, 0.4}, {1.2, 1}} {
		updated, ok := e.UpdateJobProgress(id, tc.input)
		if !ok || updated.Progress != tc.want {
			t.Fatalf("progress for %v = %+v, %t", tc.input, updated, ok)
		}
		updated.Params["format"] = "changed in caller"
		updated.Progress = -1
		retained, ok := e.LookupJob(id)
		if !ok || retained.Progress != tc.want || retained.Params["format"] != "original" {
			t.Fatalf("returned snapshot changed the active job: %+v", retained)
		}
	}
	e.AddDeadJob(&types.Job{ID: "completed", Complete: true, Progress: 1})
	for _, id := range []string{"absent", "completed"} {
		if got, ok := e.UpdateJobProgress(id, 0.1); ok || got != nil {
			t.Fatalf("updated inactive job %q: %+v", id, got)
		}
	}
	if done, ok := e.GetDeadJob("completed"); !ok || done.Progress != 1 {
		t.Fatalf("completed job changed: %+v", done)
	}
}

func TestJobLogRangeFallsBackToLocalCacheForCompletedJob(t *testing.T) {
	e := jobTestEngine(t)
	const id = "completed-local"
	e.AddDeadJob(&types.Job{ID: id, Hostname: e.Hostname(), Complete: true})
	dir := filepath.Join(e.config.LogDir, "jobs")
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	const content = "cached job output"
	if err := os.WriteFile(filepath.Join(dir, id+".log"), []byte(content), 0600); err != nil {
		t.Fatal(err)
	}
	data, size, err := e.ReadJobLogRange(t.Context(), id, 7, 3)
	if err != nil || size != int64(len(content)) || string(data) != "job" {
		t.Fatalf("completed cache range = %q, %d, %v", data, size, err)
	}
	if err := e.storage.Put(t.Context(), "deleted_jobs:"+id, []byte("{}")); err != nil {
		t.Fatal(err)
	}
	data, size, err = e.ReadJobLogRange(t.Context(), id, 0, 10)
	if !errors.Is(err, storage.ErrNotFound) || size != 0 || len(data) != 0 {
		t.Fatalf("history deletion did not hide local data: %q, %d, %v", data, size, err)
	}
}

func TestActiveJobLogHonorsCancellationAndRejectsNonRegularFile(t *testing.T) {
	e := jobTestEngine(t)
	const id = "active-directory"
	e.activeJobs[id] = &types.Job{ID: id, Hostname: e.Hostname()}
	if err := os.MkdirAll(filepath.Join(e.config.LogDir, "jobs", id+".log"), 0700); err != nil {
		t.Fatal(err)
	}
	data, size, err := e.ReadJobLogRange(t.Context(), id, 0, 10)
	if err == nil || !strings.Contains(err.Error(), "not a regular job log") || size != 0 || len(data) != 0 {
		t.Fatalf("a directory was read as a job log: %q, %d, %v", data, size, err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	data, size, err = e.ReadJobLogRange(ctx, id, 0, 10)
	if !errors.Is(err, context.Canceled) || size != 0 || len(data) != 0 {
		t.Fatalf("canceled read returned %q, %d, %v", data, size, err)
	}
}

type historyLookupOutage struct {
	storage.Storage
	key string
	err error
}

func (s historyLookupOutage) Exists(ctx context.Context, key string) (bool, error) {
	if key == s.key {
		return false, s.err
	}
	return s.Storage.Exists(ctx, key)
}

func TestJobLogRangeDoesNotReadBehindUnavailableDeletionMarkers(t *testing.T) {
	e := jobTestEngine(t)
	const id = "history-outage"
	underlying := e.storage
	e.AddDeadJob(&types.Job{ID: id, Hostname: e.Hostname(), Complete: true})
	if _, err := storage.JobLogAppend(t.Context(), underlying, id, 0, []byte("history"), true, 100); err != nil {
		t.Fatal(err)
	}
	unavailable := errors.New("metadata unavailable")
	for _, key := range []string{"deleted_jobs:" + id, "deleted_job_logs:" + id} {
		e.storage = historyLookupOutage{underlying, key, unavailable}
		data, size, err := e.ReadJobLogRange(t.Context(), id, 0, 10)
		if !errors.Is(err, unavailable) || size != 0 || len(data) != 0 {
			t.Fatalf("unavailable %s exposed %q, %d, %v", key, data, size, err)
		}
	}
	e.storage = underlying
	if got, size, err := e.ReadJobLogRange(t.Context(), id, 0, 10); err != nil || size != 7 || string(got) != "history" {
		t.Fatalf("recovery read = %q, %d, %v", got, size, err)
	}
}

type deletionChangesDuringRead struct {
	storage.Storage
	key    string
	checks int
}

func (s *deletionChangesDuringRead) Exists(ctx context.Context, key string) (bool, error) {
	if key == s.key {
		s.checks++
		if s.checks == 2 {
			if err := s.Storage.Put(ctx, key, []byte("{}")); err != nil {
				return false, err
			}
		}
	}
	return s.Storage.Exists(ctx, key)
}

func TestJobLogRangeRechecksDeletionBeforeReturningBytes(t *testing.T) {
	t.Run("active local file", func(t *testing.T) {
		e := jobTestEngine(t)
		job := syncFixture(t, e, "removed-live", "local output")
		e.activeJobs[job.ID] = job
		assertReadAfterDeletion(t, e, job.ID)
	})
	t.Run("durable completed log", func(t *testing.T) {
		e := jobTestEngine(t)
		const id = "removed-completed"
		if _, err := e.jobLogAppend(t.Context(), id, 0, []byte("durable output"), true, e.logHardLimit()); err != nil {
			t.Fatal(err)
		}
		assertReadAfterDeletion(t, e, id)
	})
}

func assertReadAfterDeletion(t *testing.T, e *Engine, id string) {
	t.Helper()
	backend := &deletionChangesDuringRead{Storage: e.storage, key: "deleted_job_logs:" + id}
	e.storage = backend
	data, size, err := e.ReadJobLogRange(t.Context(), id, 0, 64)
	if !errors.Is(err, storage.ErrNotFound) || size > 0 || len(data) != 0 || backend.checks != 2 {
		t.Fatalf("deleted log range = %q, %d, %v after %d marker reads", data, size, err, backend.checks)
	}
}

func TestLegacyLogSnapshotPreservesAReservedUpload(t *testing.T) {
	e := jobTestEngine(t)
	backend := &logSyncStorage{Storage: e.storage}
	e.storage = backend
	const id = "legacy-pending"
	if _, err := e.jobLogAppend(t.Context(), id, 0, []byte("original "), false, e.logHardLimit()); err != nil {
		t.Fatal(err)
	}
	backend.failCommit = true
	if _, err := e.jobLogAppend(t.Context(), id, 9, []byte("tail"), false, e.logHardLimit()); err == nil {
		t.Fatal("expected publication interruption")
	}
	if err := e.writeJobLog(t.Context(), id, []byte("original ta")); !errors.Is(err, storage.ErrConflict) {
		t.Fatalf("partial snapshot was allowed to replace pending batch: %v", err)
	}
	manifest, err := e.jobLogInfo(t.Context(), id)
	if err != nil || manifest.Offset != 9 || manifest.PendingEnd != 13 || manifest.Final {
		t.Fatalf("invalid snapshot changed pending reservation: %+v, %v", manifest, err)
	}
	if err := e.writeJobLog(t.Context(), id, []byte("original tail")); err != nil {
		t.Fatal(err)
	}
	data, size, err := e.ReadJobLogRange(t.Context(), id, 0, 64)
	if err != nil || size != 13 || string(data) != "original tail" {
		t.Fatalf("resumed snapshot = %q, %d, %v", data, size, err)
	}
}

func TestCompletedLegacyLogMustContainAllReportedBytes(t *testing.T) {
	e := jobTestEngine(t)
	const id = "published-legacy"
	// The legacy filesystem format stores the raw log bytes as a record.
	if err := e.storage.Put(t.Context(), "job_logs:"+id, []byte("legacy output")); err != nil {
		t.Fatal(err)
	}
	job := &types.Job{ID: id, LogFileSize: 13, Complete: true}
	if err := e.jobManager.uploadJobLogToStorage(job); err != nil {
		t.Fatalf("durable legacy log was rejected: %v", err)
	}
	job.LogFileSize++
	if err := e.jobManager.uploadJobLogToStorage(job); err == nil || !strings.Contains(err.Error(), "job log missing before completion persistence") {
		t.Fatalf("short legacy log was accepted: %v", err)
	}
}

func TestRecoverJobsRetainsRemoteReservationOnlyOnMaster(t *testing.T) {
	for _, tc := range []struct {
		name   string
		master bool
	}{{"master", true}, {"worker", false}} {
		t.Run(tc.name, func(t *testing.T) {
			e := jobTestEngine(t)
			e.multi.Master = tc.master
			const id = "remote-reservation"
			remote := &types.Job{ID: id, Hostname: "remote-worker", Progress: 0.5}
			for _, record := range []any{remote, "old activity entry", &types.Job{Hostname: "old-worker"}} {
				if err := e.storage.ListPush(t.Context(), "active_jobs", record); err != nil {
					t.Fatal(err)
				}
			}
			if err := e.jobManager.RecoverJobs(); err != nil {
				t.Fatal(err)
			}
			jobs := e.GetActiveJobs()
			if tc.master {
				got := jobs[id]
				if len(jobs) != 1 || got == nil || got.Hostname != remote.Hostname || got.Progress != 0.5 || got.Complete {
					t.Fatalf("master did not retain the worker's active reservation: %+v", jobs)
				}
			} else if len(jobs) != 0 {
				t.Fatalf("worker recovered a reservation assigned elsewhere: %+v", jobs)
			}
			history, err := readStoredHistory(t.Context(), e.storage, "")
			if err != nil || len(history) != 0 {
				t.Fatalf("remote reservation became local history: %+v, %v", history, err)
			}
		})
	}
}

func TestUnreadableLogMetadataCannotBeReplacedByLocalSync(t *testing.T) {
	e := jobTestEngine(t)
	job := syncFixture(t, e, "bad-log-manifest", "local upload")
	key := storage.JobLogManifestKey(job.ID)
	corrupt := []byte("{")
	if err := e.storage.Put(t.Context(), key, corrupt); err != nil {
		t.Fatal(err)
	}
	for _, action := range []struct {
		name string
		run  func() error
	}{
		{"local sync", func() error { return e.jobManager.uploadJobLogToStorage(job) }},
		{"legacy completion", func() error { return e.writeJobLog(t.Context(), job.ID, []byte("legacy snapshot")) }},
	} {
		if err := action.run(); err == nil {
			t.Fatalf("%s overwrote an unreadable job log manifest", action.name)
		}
	}
	got, err := e.storage.Get(t.Context(), key)
	if err != nil || string(got) != string(corrupt) {
		t.Fatalf("unreadable manifest changed: %q, %v", got, err)
	}
}
