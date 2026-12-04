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

func TestLocalLogRangeRejectsDirectoriesAndPreservesEOFPosition(t *testing.T) {
	e := jobTestEngine(t)
	root := filepath.Join(e.config.LogDir, "jobs")
	if err := os.MkdirAll(filepath.Join(root, "directory.log"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "regular.log"), []byte("line"), 0600); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"directory", "regular"} {
		e.activeJobs[id] = &types.Job{ID: id, Hostname: e.Hostname()}
	}
	ctx := t.Context()
	if data, total, err := e.ReadJobLogRange(ctx, "directory", 0, 2); err == nil || !strings.Contains(err.Error(), "not a regular job log") || total != 0 || data != nil {
		t.Fatalf("directory was returned as log content: %q, %d, %v", data, total, err)
	}
	if data, total, err := e.ReadJobLogRange(ctx, "regular", 10, 2); err != nil || total != 4 || len(data) != 0 {
		t.Fatalf("range past EOF returned %q, %d, %v", data, total, err)
	}
	if data, total, err := e.ReadJobLogRange(ctx, "regular", 2, 100); err != nil || total != 4 || string(data) != "ne" {
		t.Fatalf("range was not bounded by the file length: %q, %d, %v", data, total, err)
	}
}

type changingLogDeletionMarker struct {
	storage.Storage
	reads int
	err   error
}

func (s *changingLogDeletionMarker) Exists(ctx context.Context, key string) (bool, error) {
	if strings.HasPrefix(key, "deleted_job_logs:") {
		s.reads++
		if s.reads == 2 {
			return s.err == nil, s.err
		}
	}
	return s.Storage.Exists(ctx, key)
}

func TestLocalLogRangeRechecksDeletionBeforeReturningBytes(t *testing.T) {
	for _, tt := range []struct {
		name, want string
		err        error
	}{
		{"marker is created", "not found", nil},
		{"marker becomes unreadable", "unsupported", storage.ErrUnsupported},
	} {
		t.Run(tt.name, func(t *testing.T) {
			e := jobTestEngine(t)
			dir := filepath.Join(e.config.LogDir, "jobs")
			if err := os.MkdirAll(dir, 0700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dir, "fixture.log"), []byte("private log"), 0600); err != nil {
				t.Fatal(err)
			}
			e.activeJobs["fixture"] = &types.Job{ID: "fixture", Hostname: e.Hostname()}
			e.storage = &changingLogDeletionMarker{Storage: e.storage, err: tt.err}
			data, total, err := e.ReadJobLogRange(t.Context(), "fixture", 0, 1024)
			want := tt.err
			if want == nil {
				want = storage.ErrNotFound
			}
			if !errors.Is(err, want) || total != 0 || data != nil {
				t.Fatalf("log leak during marker change: %q, %d, %v (want %s)", data, total, err, tt.want)
			}
		})
	}
}

func TestInlineLogSealPreservesCommittedBytesOnStorageFailure(t *testing.T) {
	e := jobTestEngine(t)
	ctx := t.Context()
	const id = "pending"
	const data = "already stored"
	if _, err := e.jobLogAppend(ctx, id, 0, []byte(data), false, storage.JobLogAbsoluteMax); err != nil {
		t.Fatal(err)
	}
	base := e.storage
	e.storage = &eventCreateFailureStorage{Storage: base, failKey: storage.JobLogManifestKey(id)}
	if err := e.writeJobLog(ctx, id, []byte(data)); err == nil {
		t.Fatal("inline log seal ignored the failed write")
	}
	e.storage = base
	if got, info, err := e.jobLogRead(ctx, id, 0, 1024); err != nil || string(got) != data || info.Final {
		t.Fatalf("failed seal changed committed bytes: %q, %+v, %v", got, info, err)
	}
	if err := e.writeJobLog(ctx, id, []byte(data)); err != nil {
		t.Fatal(err)
	}
	if info, err := e.jobLogInfo(ctx, id); err != nil || !info.Final || info.Offset != int64(len(data)) {
		t.Fatalf("seal retry could not finalize existing data: %+v, %v", info, err)
	}
}

func TestCompletionJournalRejectsOversizeCheckpointWithoutChangingPriorSlot(t *testing.T) {
	e := jobTestEngine(t)
	jm := e.GetJobManager()
	job := &types.Job{ID: "existing-job", Hostname: e.Hostname(), Description: "earlier result"}
	if err := jm.ensureCompletionReservation(job); err != nil {
		t.Fatal(err)
	}
	path := jm.completionJournalPath(job.ID)
	previous, err := readCompletionJournal(path)
	if err != nil {
		t.Fatal(err)
	}
	job.Params = map[string]interface{}{"large": strings.Repeat("x", int(previous.capacity)+1)}
	if err := jm.writeCompletionCheckpoint(job, completionPhaseReported); !errors.Is(err, ErrSpoolCapacityExceeded) {
		t.Fatalf("oversized checkpoint returned %v", err)
	}
	current, err := readCompletionJournal(path)
	if err != nil || current.generation != previous.generation || current.checkpoint.Job.Description != "earlier result" {
		t.Fatalf("failed checkpoint lost the preceding slot: %+v, %v", current, err)
	}
}

func TestCompletionDiagnosticKeepsValidUTF8AtItsByteLimit(t *testing.T) {
	prefix := strings.Repeat("x", 255)
	if got := boundedCompletionDiagnostic(prefix + "界suffix"); got != prefix {
		t.Fatalf("diagnostic truncation corrupted a multibyte character: %q", got)
	}
}

func TestStoredLogRangeRechecksDeletionBeforeReturningBytes(t *testing.T) {
	e := jobTestEngine(t)
	const id = "archived"
	ctx := t.Context()
	if err := e.writeJobLog(ctx, id, []byte("stored fixture bytes")); err != nil {
		t.Fatal(err)
	}
	base := e.storage
	defer func() { e.storage = base }()
	for _, markerError := range []error{nil, storage.ErrUnsupported} {
		e.storage = &changingLogDeletionMarker{Storage: base, err: markerError}
		data, total, err := e.ReadJobLogRange(ctx, id, 0, 10)
		want := markerError
		if want == nil {
			want = storage.ErrNotFound
		}
		if !errors.Is(err, want) || data != nil || total != 0 {
			t.Fatalf("archived log survived deletion recheck: %q, %d, %v", data, total, err)
		}
	}
}

func TestInlineAndLocalLogUploadsDoNotResurrectALogWithADeletedManifest(t *testing.T) {
	e := jobTestEngine(t)
	ctx := t.Context()
	const id = "retired"
	if err := e.jobLogDelete(ctx, id); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "old.log")
	if err := os.WriteFile(path, []byte("expired local bytes"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := e.jobManager.uploadJobLogToStorage(&types.Job{ID: id, LogFile: path, Complete: true}); err != nil {
		t.Fatal(err)
	}
	if err := e.writeJobLog(ctx, id, []byte("expired inline bytes")); err != nil {
		t.Fatal(err)
	}
	info, err := e.jobLogInfo(ctx, id)
	if err != nil || !info.Deleted || info.Offset != 0 {
		t.Fatalf("retry replaced log tombstone: %+v, %v", info, err)
	}
	if data, total, err := e.ReadJobLogRange(ctx, id, 0, 100); !errors.Is(err, storage.ErrNotFound) || data != nil || total != 0 {
		t.Fatalf("log read exposed a deleted object: %q, %d, %v", data, total, err)
	}
}
