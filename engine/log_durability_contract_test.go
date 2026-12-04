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

func TestMissingLocalJobLogRequiresDurableBytesBeforeCompletion(t *testing.T) {
	e := jobTestEngine(t)
	ctx := t.Context()
	id := "durable-check"
	path := filepath.Join(t.TempDir(), "missing")
	job := &types.Job{ID: id, LogFile: path, LogFileSize: 6, Complete: true}
	if err := e.jobManager.uploadJobLogToStorage(job); err == nil || !strings.Contains(err.Error(), "log missing") {
		t.Fatalf("missing durable log accepted: %v", err)
	}
	if _, err := e.jobLogAppend(ctx, id, 0, []byte("stored"), false, e.logHardLimit()); err != nil {
		t.Fatal(err)
	}
	if err := e.jobManager.uploadJobLogToStorage(job); err == nil || !strings.Contains(err.Error(), "not durable") {
		t.Fatalf("unsealed durable log accepted: %v", err)
	}
	job.Complete = false
	if err := e.jobManager.uploadJobLogToStorage(job); err != nil {
		t.Fatalf("live upload rejected durable partial log: %v", err)
	}
	if _, err := e.jobLogAppend(ctx, id, 6, nil, true, e.logHardLimit()); err != nil {
		t.Fatal(err)
	}
	job.Complete = true
	job.LogFile = ""
	if err := e.jobManager.uploadJobLogToStorage(job); err != nil {
		t.Fatalf("sealed durable log rejected: %v", err)
	}
}

func TestLogUploadPreservesCommittedBytesOnTruncationAndLimit(t *testing.T) {
	e := jobTestEngine(t)
	e.config.JobLogHardMaxSize = 6
	path := filepath.Join(t.TempDir(), "job.log")
	writeLocalLog(t, path, "stored")
	id := "truncated-check"
	job := &types.Job{ID: id, LogFile: path}
	if err := e.jobManager.uploadJobLogToStorage(job); err != nil {
		t.Fatal(err)
	}
	writeLocalLog(t, path, "cut")
	if err := e.jobManager.uploadJobLogToStorage(job); err == nil || !strings.Contains(err.Error(), "shorter than durable upload") {
		t.Fatalf("truncated live file = %v", err)
	}
	job.Complete = true
	job.LogFileSize = 6
	if err := e.jobManager.uploadJobLogToStorage(job); err == nil || !strings.Contains(err.Error(), "completed local job log was truncated") {
		t.Fatalf("truncated completed file = %v", err)
	}
	writeLocalLog(t, path, "too large")
	if err := e.jobManager.uploadJobLogToStorage(job); !errors.Is(err, storage.ErrJobLogLimit) {
		t.Fatalf("oversized log error = %v", err)
	}
	log, err := e.ReadStoredJobLog(t.Context(), id)
	if err != nil || string(log) != "stored" {
		t.Fatalf("failed upload changed durable log to %q: %v", log, err)
	}
}

func TestLegacyCompletionSnapshotCannotReplacePreviouslyUploadedLog(t *testing.T) {
	e := jobTestEngine(t)
	ctx := t.Context()
	id := "legacy-snapshot"
	if _, err := e.jobLogAppend(ctx, id, 0, []byte("prefix"), false, e.logHardLimit()); err != nil {
		t.Fatal(err)
	}
	if err := e.writeJobLog(ctx, id, []byte("edited")); !errors.Is(err, storage.ErrConflict) {
		t.Fatalf("changed prefix accepted: %v", err)
	}
	if err := e.writeJobLog(ctx, id, []byte("pre")); err != nil {
		t.Fatalf("matching stale snapshot failed: %v", err)
	}
	if err := e.writeJobLog(ctx, id, []byte("prefix tail")); err != nil {
		t.Fatalf("matching final snapshot failed: %v", err)
	}
	log, total, err := e.ReadJobLogRange(ctx, id, 7, 32)
	if err != nil || string(log) != "tail" || total != 11 {
		t.Fatalf("completed range = %q %d, %v", log, total, err)
	}
	if m, err := e.jobLogInfo(ctx, id); err != nil || !m.Final {
		t.Fatalf("legacy snapshot not sealed: %+v %v", m, err)
	}
}

func TestJobLogUploadAndReadHonorCanceledContext(t *testing.T) {
	e := jobTestEngine(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, _, err := e.ReadJobLogRange(ctx, "canceled", 0, 1); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled read = %v", err)
	}
	e.cancel()
	if err := e.jobManager.uploadJobLogToStorage(&types.Job{ID: "canceled"}); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled upload = %v", err)
	}
}

func writeLocalLog(t *testing.T, path, body string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(body), 0600); err != nil {
		t.Fatal(err)
	}
}
