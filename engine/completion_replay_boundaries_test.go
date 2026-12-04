package engine

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/soulteary/owlcron/storage"
	"github.com/soulteary/owlcron/types"
)

func TestReportedCompletionWaitsDuringMaintenanceAndRecoversAtStartup(t *testing.T) {
	e := jobTestEngine(t)
	job := syncFixture(t, e, "reported-after-restart", "completed output")
	job.Event = "maintenance"
	job.TimeStart = 1
	job.Pending = true
	job.Progress = 0.4
	job.Complete = true
	job.Description = "preserved report"
	writeCompletionFixture(t, e.jobManager, job, completionPhaseReported)
	path := e.jobManager.completionJournalPath(job.ID)
	if err := e.jobManager.RetryPendingCompletions(); err != nil {
		t.Fatal(err)
	}
	if _, ok := e.GetDeadJob(job.ID); ok {
		t.Fatal("maintenance finalized an unsealed report")
	}
	if journal, err := readCompletionJournal(path); err != nil || journal.checkpoint.Phase != completionPhaseReported {
		t.Fatalf("maintenance changed the unsealed journal: %+v, %v", journal, err)
	}
	if err := e.jobManager.RecoverJobs(); err != nil {
		t.Fatal(err)
	}
	assertRecoveredCompletion(t, e, job)
	if data, err := e.ReadStoredJobLog(t.Context(), job.ID); err != nil || string(data) != "completed output" {
		t.Fatalf("recovered completion log = %q, %v", data, err)
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("successful recovery retained the sealed journal: %v", err)
	}
}

func assertRecoveredCompletion(t *testing.T, e *Engine, job *types.Job) {
	t.Helper()
	finished, ok := e.GetDeadJob(job.ID)
	if !ok || !finished.Complete || finished.Pending || finished.Progress != 1 || finished.TimeEnd <= job.TimeStart ||
		finished.Elapsed != finished.TimeEnd-job.TimeStart || finished.Action != "job_complete" || finished.Description != job.Description {
		t.Fatalf("startup changed the reported result: %+v", finished)
	}
}

func TestStartupLeavesReportedCompletionWhenLogCannotBeOpened(t *testing.T) {
	e := jobTestEngine(t)
	const id = "unopenable-job-log"
	logFile := filepath.Join(t.TempDir(), "cannot-open-as-file")
	if err := os.Mkdir(logFile, 0700); err != nil {
		t.Fatal(err)
	}
	job := &types.Job{ID: id, Hostname: e.Hostname(), Complete: true, LogFile: logFile, Description: "completed result"}
	writeCompletionFixture(t, e.jobManager, job, completionPhaseReported)
	path := e.jobManager.completionJournalPath(id)
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	err = e.jobManager.RecoverJobs()
	if err == nil || !strings.Contains(err.Error(), "recover completion journal") {
		t.Fatalf("unexpected log layout reported success: %v", err)
	}
	if after, err := os.ReadFile(path); err != nil || !bytes.Equal(before, after) {
		t.Fatalf("failed recovery changed the durable report: %v", err)
	}
	if _, err := e.storage.Get(t.Context(), "jobs:"+id); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("failed recovery published a completion: %v", err)
	}
	if err := os.Remove(logFile); err != nil {
		t.Fatal(err)
	}
	writeLocalLog(t, logFile, "recovered output")
	if err := e.jobManager.RecoverJobs(); err != nil {
		t.Fatalf("retry with a readable log failed: %v", err)
	}
	if got, ok := e.GetDeadJob(id); !ok || !got.Complete || got.LogFileSize != int64(len("recovered output")) {
		t.Fatalf("recovered job = %+v", got)
	}
}

func TestCompletionReplayRetainsJournalsWithWrongNameOrUnfinishedResult(t *testing.T) {
	for _, tc := range []struct {
		name     string
		complete bool
		rename   string
		want     string
	}{
		{"mismatched journal name", true, "another-job", "invalid completion journal job"},
		{"unfinished sealed result", false, "", "invalid completion journal result"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := jobTestEngine(t)
			job := &types.Job{ID: "held-result", Hostname: e.Hostname(), Complete: tc.complete}
			writeCompletionFixture(t, e.jobManager, job, completionPhaseSealed)
			path := e.jobManager.completionJournalPath(job.ID)
			if tc.rename != "" {
				destination := e.jobManager.completionJournalPath(tc.rename)
				if err := os.Rename(path, destination); err != nil {
					t.Fatal(err)
				}
				path = destination
			}
			before, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if err := e.jobManager.RetryPendingCompletions(); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("invalid completion journal returned %v, want %q", err, tc.want)
			}
			if after, err := os.ReadFile(path); err != nil || !bytes.Equal(before, after) {
				t.Fatalf("invalid journal was modified or removed: %v", err)
			}
			if len(e.GetDeadJobs()) != 0 {
				t.Fatal("invalid journal appeared in job history")
			}
		})
	}
}

func TestCompletionSpoolCleanupReportsUndeletableEntry(t *testing.T) {
	e := jobTestEngine(t)
	const id = "blocked-cleanup"
	path := e.jobManager.legacyCompletionSpoolPath(id)
	if err := os.MkdirAll(path, 0700); err != nil {
		t.Fatal(err)
	}
	marker := filepath.Join(path, "retained")
	writeLocalLog(t, marker, "retain original")
	if err := e.jobManager.removeCompletionSpool(id); err == nil || !strings.Contains(err.Error(), path) {
		t.Fatalf("cleanup failed silently: %v", err)
	}
	if got, err := os.ReadFile(marker); err != nil || string(got) != "retain original" {
		t.Fatalf("cleanup discarded unexpected data: %q, %v", got, err)
	}
}

func writeCompletionFixture(t *testing.T, manager *JobManager, job *types.Job, phase string) {
	t.Helper()
	if err := manager.ensureCompletionReservation(job); err != nil {
		t.Fatal(err)
	}
	if err := manager.writeCompletionCheckpoint(job, phase); err != nil {
		t.Fatal(err)
	}
}
