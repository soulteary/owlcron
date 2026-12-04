package engine

import (
	"context"
	"errors"
	"testing"

	"github.com/soulteary/owlcron/storage"
	"github.com/soulteary/owlcron/types"
)

func TestPreparedQueueBatchRemainsPendingWhenAggregateCapacityIsTooSmall(t *testing.T) {
	for _, tc := range []struct{ limit, want string }{
		{"event", "queued admission exceeds event concurrency limit"},
		{"category", "queued admission exceeds category concurrency limit"},
		{"global", "queued admission exceeds global concurrency limit"},
	} {
		t.Run(tc.limit, func(t *testing.T) {
			e := jobTestEngine(t)
			event, jobs := makePreparedBatchFixture(t, e, tc.limit)
			const token = "capacity-reservation"
			if err := e.jobManager.stageQueueAdmission(token, jobs); err != nil {
				t.Fatal(err)
			}
			ids, found, err := e.jobManager.resumeQueueAdmission(token)
			if err == nil || err.Error() != tc.want || !found || len(ids) != 2 {
				t.Fatalf("replay under %s limit = %v, found=%t, error=%v", tc.limit, ids, found, err)
			}
			if active := e.GetActiveJobs(); len(active) != 1 || active["in-progress"] == nil {
				t.Fatalf("whole-batch capacity check admitted part of the batch: %+v", active)
			}
			reservation, err := e.jobManager.loadQueueAdmission(token)
			if err != nil || reservation == nil || len(reservation.Jobs) != 2 || reservation.EventID != event.ID || reservation.Jobs[0].ID != jobs[0].ID || reservation.Jobs[1].ID != jobs[1].ID {
				t.Fatalf("deferred batch changed its durable reservations: %+v, %v", reservation, err)
			}
		})
	}
}

func makePreparedBatchFixture(t *testing.T, e *Engine, limit string) (*types.Event, []*types.Job) {
	t.Helper()
	event := &types.Event{ID: "maintenance", Title: "Maintenance", Enabled: true, Category: "jobs"}
	category := &types.Category{ID: "jobs", Title: "Scheduled jobs", Enabled: true}
	switch limit {
	case "event":
		event.MaxChildren = 2
	case "category":
		category.MaxChildren = 2
	case "global":
		e.config.MaxJobs = 2
	}
	if err := e.SaveCategoryToStorage(category); err != nil {
		t.Fatal(err)
	}
	if err := e.scheduler.AddEvent(event); err != nil {
		t.Fatal(err)
	}
	e.activeJobs["in-progress"] = &types.Job{ID: "in-progress", Event: event.ID, Category: category.ID}
	jobs := []*types.Job{
		{ID: "prepared-first", Event: event.ID, Category: category.ID, Now: 17, Target: "local"},
		{ID: "prepared-second", Event: event.ID, Category: category.ID, Now: 17, Target: "local"},
	}
	return event, jobs
}

func TestPreparedQueueBatchReportsMissingEventAndUnknownCategory(t *testing.T) {
	e := jobTestEngine(t)
	const token = "needs-configuration"
	job := &types.Job{ID: "needs-category", Event: "needs-event", Category: "missing", Now: 17}
	if err := e.jobManager.stageQueueAdmission(token, []*types.Job{job}); err != nil {
		t.Fatal(err)
	}
	assertPreparedBatchDeferred(t, e, token, "queued event no longer enabled")
	event := &types.Event{ID: job.Event, Title: "Recovered event", Enabled: true, Category: job.Category}
	if err := e.scheduler.AddEvent(event); err != nil {
		t.Fatal(err)
	}
	assertPreparedBatchDeferred(t, e, token, "queued category is disabled")
	if _, err := e.jobManager.loadQueueAdmission(token); err != nil {
		t.Fatalf("deferred task reservation could not be read: %v", err)
	}
}

func assertPreparedBatchDeferred(t *testing.T, e *Engine, token, reason string) {
	t.Helper()
	if _, exists, err := e.jobManager.resumeQueueAdmission(token); !exists || err == nil || err.Error() != reason {
		t.Fatalf("resume returned exists=%t, error=%v, want %q", exists, err, reason)
	}
	if len(e.GetActiveJobs()) != 0 || len(e.GetDeadJobs()) != 0 {
		t.Fatal("invalid configuration published a job")
	}
}

func TestPreparedQueueReplayDoesNotRepeatDurableOrDeletedJobs(t *testing.T) {
	e := jobTestEngine(t)
	const token = "already-issued"
	jobs := []*types.Job{
		{ID: "reserved-on-worker", Event: "maintenance", Command: "/bin/true", Hostname: "worker", Now: 17},
		{ID: "deleted-after-completion", Event: "maintenance", Command: "/bin/true", Hostname: "worker", Now: 17},
	}
	if err := e.jobManager.stageQueueAdmission(token, jobs); err != nil {
		t.Fatal(err)
	}
	if err := e.storage.ListPush(t.Context(), "active_jobs", jobs[0]); err != nil {
		t.Fatal(err)
	}
	if err := e.storage.Put(t.Context(), "deleted_jobs:"+jobs[1].ID, []byte("{}")); err != nil {
		t.Fatal(err)
	}
	ids, found, err := e.jobManager.resumeQueueAdmission(token)
	if err != nil || !found || len(ids) != 2 || ids[0] != jobs[0].ID || ids[1] != jobs[1].ID {
		t.Fatalf("known admissions did not retain their IDs: %v, %t, %v", ids, found, err)
	}
	if len(e.GetActiveJobs()) != 0 || len(e.GetDeadJobs()) != 0 {
		t.Fatal("known prepared jobs ran again")
	}
	items, err := e.storage.ListGet(t.Context(), "active_jobs", 0, 0)
	if err != nil || len(items) != 1 || storageItemID(items[0]) != jobs[0].ID {
		t.Fatalf("replay changed the existing reservation: %v, %v", items, err)
	}
}

func TestPreparedQueueReplayPreservesAdmissionDuringStorageOutage(t *testing.T) {
	e := jobTestEngine(t)
	const token = "outage-retained"
	job := &types.Job{ID: "pending-outage", Event: "maintenance", Now: 17}
	if err := e.jobManager.stageQueueAdmission(token, []*types.Job{job}); err != nil {
		t.Fatal(err)
	}
	original := e.storage
	offline := errors.New("job retention metadata temporarily unavailable")
	e.storage = preparedQueueReadFailure{Storage: original, deletionKey: "deleted_jobs:" + job.ID, err: offline}
	ids, found, err := e.jobManager.resumeQueueAdmission(token)
	if !errors.Is(err, offline) || !found || len(ids) != 1 || ids[0] != job.ID {
		t.Fatalf("retention outage changed prepared admission: %v, %t, %v", ids, found, err)
	}

	e.storage = preparedQueueReadFailure{Storage: original, failActiveList: true, err: offline}
	if _, found, err := e.jobManager.resumeQueueAdmission(token); !errors.Is(err, offline) || !found {
		t.Fatalf("active-job inventory outage returned %t, %v", found, err)
	}
	e.storage = original
	stored, err := e.jobManager.loadQueueAdmission(token)
	if err != nil || stored == nil || len(stored.Jobs) != 1 || stored.Jobs[0].ID != job.ID {
		t.Fatalf("backend error lost the durable admission: %+v, %v", stored, err)
	}
}

type preparedQueueReadFailure struct {
	storage.Storage
	deletionKey    string
	failActiveList bool
	err            error
}

func (s preparedQueueReadFailure) Update(ctx context.Context, key string, transform func([]byte) ([]byte, error)) error {
	return s.Storage.(storage.AtomicStorage).Update(ctx, key, transform)
}

func (s preparedQueueReadFailure) Exists(ctx context.Context, key string) (bool, error) {
	if key == s.deletionKey {
		return false, s.err
	}
	return s.Storage.Exists(ctx, key)
}

func (s preparedQueueReadFailure) ListGet(ctx context.Context, key string, offset, limit int) ([]any, error) {
	if s.failActiveList && key == "active_jobs" {
		return nil, s.err
	}
	return s.Storage.ListGet(ctx, key, offset, limit)
}
