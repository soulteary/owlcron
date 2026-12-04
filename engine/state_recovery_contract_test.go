package engine

import (
	"context"
	"errors"
	"testing"

	"github.com/soulteary/owlcron/storage"
	"github.com/soulteary/owlcron/types"
)

func TestRestoreRemoteJobsLeavesLocalAndKnownReservationsUntouched(t *testing.T) {
	e := securityEngine(t)
	t.Cleanup(e.cancel)
	e.activeJobs["known"] = &types.Job{ID: "known", Hostname: "remote-worker", Progress: 0.75}
	for _, entry := range []any{
		types.Job{ID: "known", Hostname: "remote-worker", Progress: 0.25},
		types.Job{ID: "remote", Hostname: "remote-worker", Progress: 0.5, Params: map[string]any{"message": "keep"}},
		types.Job{ID: "local-alias", Hostname: "local"},
		types.Job{ID: "local-host", Hostname: e.Hostname()},
		types.Job{Hostname: "remote-worker"},
		"not a job",
	} {
		if err := e.storage.ListPush(t.Context(), "active_jobs", entry); err != nil {
			t.Fatal(err)
		}
	}
	if err := e.jobManager.RestoreRemoteJobs(); err != nil {
		t.Fatal(err)
	}
	jobs := e.GetActiveJobs()
	if len(jobs) != 2 || jobs["known"] == nil || jobs["known"].Progress != 0.75 {
		t.Fatalf("restored job reservations = %+v", jobs)
	}
	if remote := jobs["remote"]; remote == nil || remote.Hostname != "remote-worker" || remote.Params["message"] != "keep" {
		t.Fatalf("remote reservation = %+v", remote)
	}
	if err := e.jobManager.RestoreRemoteJobs(); err != nil {
		t.Fatalf("replay failed: %v", err)
	}
	if jobs := e.GetActiveJobs(); len(jobs) != 2 {
		t.Fatalf("replay changed the number of active jobs: %d", len(jobs))
	}
}

func TestActivityReadsNewestFirstAndSkipsLegacyNonRecords(t *testing.T) {
	e := securityEngine(t)
	t.Cleanup(e.cancel)
	e.LogActivity("first", map[string]any{"event": "alpha"})
	if err := e.storage.ListUnshift(t.Context(), "logs/activity", "legacy summary"); err != nil {
		t.Fatal(err)
	}
	e.LogActivity("recent", map[string]any{"event": "beta"})

	page, err := e.GetActivity(-1, 0)
	if err != nil || len(page) != 2 || page[0]["action"] != "recent" || page[1]["action"] != "first" {
		t.Fatalf("activity page = %+v, %v", page, err)
	}
	page, err = e.GetActivity(2, 1)
	if err != nil || len(page) != 1 || page[0]["action"] != "first" {
		t.Fatalf("activity page at offset 2 = %+v, %v", page, err)
	}
}

type activityFailureStorage struct {
	storage.Storage
	err error
}

func (s activityFailureStorage) ListGet(_ context.Context, key string, _, _ int) ([]interface{}, error) {
	return nil, s.err
}

func TestActivityAndReservationReadsPreserveStorageFailures(t *testing.T) {
	e := securityEngine(t)
	t.Cleanup(e.cancel)
	base := e.storage
	e.storage = activityFailureStorage{Storage: base, err: storage.ErrNotFound}
	if rows, err := e.GetActivity(0, 50); err != nil || len(rows) != 0 {
		t.Fatalf("missing activity log = %v, %v", rows, err)
	}
	offline := errors.New("metadata backend unavailable")
	e.storage = activityFailureStorage{Storage: base, err: offline}
	if _, err := e.GetActivity(0, 50); !errors.Is(err, offline) {
		t.Fatalf("activity error = %v, want backend failure", err)
	}
	if err := e.jobManager.RestoreRemoteJobs(); !errors.Is(err, offline) {
		t.Fatalf("reservation recovery error = %v, want backend failure", err)
	}
}
