package engine

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/soulteary/owlcron/storage"
	"github.com/soulteary/owlcron/types"
)

func TestHistoryDeletionRejectsDamagedRecoveryIntents(t *testing.T) {
	e := jobTestEngine(t)
	job := cleanupJob(t, e, "target-history")
	key := historyCleanupKey(job.ID, true)
	for _, body := range []string{"{", `{"id":"some-other-job","history":true}`, `{"id":"target-history","history":false}`} {
		if err := e.storage.Put(t.Context(), key, []byte(body)); err != nil {
			t.Fatal(err)
		}
		if err := e.DeleteJobHistory(job.ID); err == nil {
			t.Fatalf("accepted invalid cleanup intent %q", body)
		}
		if saved, ok := e.LookupJob(job.ID); !ok || !saved.Complete {
			t.Fatal("invalid cleanup intent changed the job")
		}
	}
	if err := e.storage.Delete(t.Context(), key); err != nil {
		t.Fatal(err)
	}
	if err := e.DeleteJobHistory(job.ID); err != nil {
		t.Fatalf("valid cleanup after replacing malformed intent: %v", err)
	}
	if _, ok := e.LookupJob(job.ID); ok {
		t.Fatal("successful cleanup kept job history visible")
	}
}

func TestHistoryDeletionDoesNotChangeStateOnUnrecordedIntent(t *testing.T) {
	e := jobTestEngine(t)
	job := cleanupJob(t, e, "another-history")
	base := e.storage
	e.storage = &cleanupTestStorage{Storage: base, failOp: "put", failPrefix: historyCleanupPrefix}
	if err := e.DeleteJobLog(job.ID); err == nil || !strings.Contains(err.Error(), "injected cleanup failure") {
		t.Fatalf("cleanup intent write failure = %v", err)
	}
	e.storage = base
	if data, err := e.ReadStoredJobLog(t.Context(), job.ID); err != nil || string(data) != "durable log" {
		t.Fatalf("unrecorded cleanup changed log: %q %v", data, err)
	}
	if err := e.DeleteJobHistory("absent-record"); err != nil {
		t.Fatalf("idempotent deletion of absent job = %v", err)
	}
	if err := e.DeleteJobHistory(""); err == nil || !strings.Contains(err.Error(), "missing job id") {
		t.Fatalf("blank job id = %v", err)
	}
}

func TestHistoryDeletionFencesReservationsRecordedByAnotherWorker(t *testing.T) {
	for _, key := range []string{"active_jobs", "remote_completions"} {
		t.Run(key, func(t *testing.T) {
			e := jobTestEngine(t)
			job := cleanupJob(t, e, "reserved-history")
			if err := e.storage.ListPush(t.Context(), key, map[string]string{"id": job.ID}); err != nil {
				t.Fatal(err)
			}
			if err := e.DeleteJobHistory(job.ID); !errors.Is(err, ErrHistoryCleanupPending) {
				t.Fatalf("remote reservation was not fenced: %v", err)
			}
			if _, err := e.storage.Get(t.Context(), historyCleanupKey(job.ID, true)); !errors.Is(err, storage.ErrNotFound) {
				t.Fatalf("attempt created cleanup intent: %v", err)
			}
		})
	}
}

func TestHistoryMaintenanceRespectsCancellationAndRejectsUnavailableStorage(t *testing.T) {
	e := jobTestEngine(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := e.RunHistoryMaintenance(ctx, time.Now()); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled cleanup = %v", err)
	}
	e.storage = nil
	if err := e.RunHistoryMaintenance(t.Context(), time.Now()); err == nil || !strings.Contains(err.Error(), "storage not initialized") {
		t.Fatalf("no backend cleanup = %v", err)
	}
}

func TestPendingHistoryJobsRejectsMissingIdentities(t *testing.T) {
	e := jobTestEngine(t)
	if err := e.storage.ListPush(t.Context(), "remote_completions", &types.Job{Event: "local-fixture"}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.pendingHistoryJobs(t.Context()); err == nil || !strings.Contains(err.Error(), "remote completion missing id") {
		t.Fatalf("invalid completion row = %v", err)
	}
}
