package engine

import (
	"bytes"
	"errors"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/soulteary/owlcron/types"
)

func TestCompletionCheckpointRejectsCorruptExistingJournalBeforeAdmission(t *testing.T) {
	e := jobTestEngine(t)
	job := &types.Job{ID: "corrupt-journal", Hostname: e.Hostname()}
	path := e.jobManager.completionJournalPath(job.ID)
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		t.Fatal(err)
	}
	const original = "interrupted journal allocation"
	if err := os.WriteFile(path, []byte(original), 0600); err != nil {
		t.Fatal(err)
	}
	if err := e.jobManager.publishJob(job); err == nil || !strings.Contains(err.Error(), "invalid completion journal layout") {
		t.Fatalf("corrupt journal was accepted: %v", err)
	}
	if got, err := os.ReadFile(path); err != nil || string(got) != original {
		t.Fatalf("rejected admission overwrote its original journal: %q, %v", got, err)
	}
	if len(e.GetActiveJobs()) != 0 {
		t.Fatal("rejected checkpoint created a running reservation")
	}
}

func TestCompletionCheckpointCannotWrapItsGeneration(t *testing.T) {
	e := jobTestEngine(t)
	m := e.jobManager
	job := &types.Job{ID: "exhausted-journal", Hostname: e.Hostname(), Description: "previous result"}
	path := m.completionJournalPath(job.ID)
	if err := m.ensureCompletionReservation(job); err != nil {
		t.Fatal(err)
	}
	previous := replaceFixtureJournalGeneration(t, path, job)
	job.Description = "new result"
	for _, save := range []func() error{
		func() error { return m.writeCompletionCheckpoint(job, completionPhaseReported) },
		func() error {
			job.Params = map[string]any{"large_snapshot": strings.Repeat("x", 16<<10)}
			return m.ensureCompletionReservation(job)
		},
	} {
		if err := save(); err == nil || !strings.Contains(err.Error(), "generation exhausted") {
			t.Fatalf("exhausted journal was updated: %v", err)
		}
		if after, err := os.ReadFile(path); err != nil || !bytes.Equal(previous, after) {
			t.Fatalf("rejected update changed durable slot: %v", err)
		}
	}
}

func replaceFixtureJournalGeneration(t *testing.T, path string, job *types.Job) []byte {
	t.Helper()
	original, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	body, err := checkpointBytes(job, completionPhaseActive)
	if err != nil {
		t.Fatal(err)
	}
	copy(original, completionHeader(math.MaxUint64, body))
	copy(original[completionJournalHeader:], body)
	if err := os.WriteFile(path, original, 0600); err != nil {
		t.Fatal(err)
	}
	return original
}

func TestCompletionCheckpointRejectsWritingBeforeReservation(t *testing.T) {
	e := jobTestEngine(t)
	job := &types.Job{ID: "not-reserved", Hostname: e.Hostname()}
	if err := e.jobManager.writeCompletionCheckpoint(job, completionPhaseSealed); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("checkpoint without allocated recovery space = %v", err)
	}
	if _, err := os.Stat(e.jobManager.completionJournalPath(job.ID)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("checkpoint allocated a file: %v", err)
	}
}
