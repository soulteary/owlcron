package engine

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/soulteary/owlcron/storage"
	"github.com/soulteary/owlcron/types"
)

func TestSchedulerPersistenceErrorsDoNotReplaceItsCurrentSchedule(t *testing.T) {
	e := jobTestEngine(t)
	event := &types.Event{ID: "scheduled", Title: "Original", Enabled: true}
	if err := e.scheduler.AddEvent(event); err != nil {
		t.Fatal(err)
	}
	base := e.storage
	e.storage = catalogBackendFailure{Storage: base, recordKey: "events:scheduled", err: storage.ErrUnsupported}
	if err := e.scheduler.AddEvent(&types.Event{ID: event.ID, Title: "Changed"}); !errors.Is(err, storage.ErrUnsupported) {
		t.Fatalf("failed event update reported %v", err)
	}
	if err := e.scheduler.RemoveEvent(event.ID); !errors.Is(err, storage.ErrUnsupported) {
		t.Fatalf("failed event delete reported %v", err)
	}
	if got, ok := e.scheduler.GetEvent(event.ID); !ok || got.Title != event.Title || !got.Enabled.Bool() {
		t.Fatalf("failed event writes replaced the current schedule: %+v", got)
	}
}

func TestSchedulerFlushFailurePreservesBothQueueRepresentations(t *testing.T) {
	e := jobTestEngine(t)
	id := "scheduled"
	key := "global/event_queue/" + id
	if err := e.storage.ListPush(t.Context(), key, map[string]any{"id": "queued"}); err != nil {
		t.Fatal(err)
	}
	e.eventQueue[id] = 1
	base := e.storage
	e.storage = catalogBackendFailure{Storage: base, listKey: key, err: storage.ErrUnsupported}
	if count, err := e.scheduler.FlushEventQueue(id); count != 0 || !errors.Is(err, storage.ErrUnsupported) {
		t.Fatalf("failed queue flush returned %d, %v", count, err)
	}
	if items, err := base.ListGet(t.Context(), key, 0, 0); err != nil || len(items) != 1 || e.GetEventQueues()[id] != 1 {
		t.Fatalf("failed queue flush lost durable or in-memory entries: %+v, %v", items, err)
	}
	e.storage = base
	if count, err := e.scheduler.FlushEventQueue(id); err != nil || count != 1 || e.GetEventQueues()[id] != 0 {
		t.Fatalf("queue flush retry returned %d, %v", count, err)
	}
}

func TestSchedulerGroupsWithUnavailableOrMalformedPatternsHaveNoMembers(t *testing.T) {
	e := schedulingPeers(t)
	target := &types.Event{ID: "group-job", Target: "workers"}
	group := &types.ServerGroup{ID: target.Target, Regexp: "["}
	if err := e.SaveServerGroupToStorage(group); err != nil {
		t.Fatal(err)
	}
	if got := e.jobManager.chooseServers(target); len(got) != 0 {
		t.Fatalf("malformed group pattern selected workers: %v", got)
	}
	path := filepath.Join(e.config.StorageBaseDir, "server_groups.json")
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(path, 0700); err != nil {
		t.Fatal(err)
	}
	if got := e.jobManager.chooseServers(target); len(got) != 0 {
		t.Fatalf("unavailable group inventory selected workers: %v", got)
	}
}

func TestLeastBusySelectsUsingAllActiveJobsOnAnEligibleWorker(t *testing.T) {
	e := schedulingPeers(t)
	group := &types.ServerGroup{ID: "workers", Regexp: "^worker-", MaxJobs: 5}
	if err := e.SaveServerGroupToStorage(group); err != nil {
		t.Fatal(err)
	}
	for _, item := range []struct{ id, host string }{{"a-one", "worker-a"}, {"a-two", "worker-a"}, {"b-one", "worker-b"}} {
		e.activeJobs[item.id] = &types.Job{ID: item.id, Hostname: item.host}
	}
	got := e.jobManager.chooseServers(&types.Event{ID: "next", Target: "workers", Algo: "least_busy"})
	if len(got) != 1 || got[0] != "worker-b" {
		t.Fatalf("two jobs on worker-a and one on worker-b produced %v", got)
	}
}

type schedulerQueueReadSpy struct {
	storage.Storage
	reads map[string]int
}

func (s schedulerQueueReadSpy) ListGet(ctx context.Context, key string, offset, limit int) ([]interface{}, error) {
	s.reads[key]++
	return s.Storage.ListGet(ctx, key, offset, limit)
}

func (s schedulerQueueReadSpy) Update(ctx context.Context, key string, update func([]byte) ([]byte, error)) error {
	return s.Storage.(storage.AtomicStorage).Update(ctx, key, update)
}

func TestSchedulerQueueTickChecksEligibilityBeforeReadingTheHead(t *testing.T) {
	e := jobTestEngine(t)
	setMasterForTest(e)
	for _, event := range []*types.Event{
		{ID: "paused"},
		{ID: "full", Enabled: true, MaxChildren: 1},
		{ID: "zero", Enabled: true},
		{ID: "invalid-head", Enabled: true},
	} {
		if err := e.scheduler.AddEvent(event); err != nil {
			t.Fatal(err)
		}
		e.eventQueue[event.ID] = 1
	}
	e.eventQueue["zero"] = 0
	e.activeJobs["active"] = &types.Job{ID: "active", Event: "full"}
	const prefix = "global/event_queue/"
	if err := e.storage.ListPush(t.Context(), prefix+"invalid-head", "malformed legacy entry"); err != nil {
		t.Fatal(err)
	}
	spy := schedulerQueueReadSpy{Storage: e.storage, reads: map[string]int{}}
	e.storage = spy
	e.scheduler.checkEventQueues()
	for _, id := range []string{"paused", "full", "zero"} {
		if spy.reads[prefix+id] != 0 {
			t.Fatalf("ineligible event %q read its queue head", id)
		}
	}
	if spy.reads[prefix+"invalid-head"] != 1 || e.GetEventQueues()["invalid-head"] != 1 || len(e.GetActiveJobs()) != 1 {
		t.Fatalf("scheduler removed or executed malformed work: reads %v, queues %v", spy.reads, e.GetEventQueues())
	}
}

func TestSchedulerStartupCanRetryAfterAnUnreadableEventInventory(t *testing.T) {
	e := jobTestEngine(t)
	ctx := t.Context()
	if err := e.storage.Put(ctx, "events", []byte("{")); err != nil {
		t.Fatal(err)
	}
	if err := e.scheduler.Startup(); err == nil {
		t.Fatal("scheduler started without reading its event inventory")
	}
	if e.scheduler.cancel != nil || len(e.scheduler.GetAllEvents()) != 0 {
		t.Fatal("failed startup installed a scheduler loop or a partial schedule")
	}
	if err := e.storage.Put(ctx, "events", []byte("[]")); err != nil {
		t.Fatal(err)
	}
	if err := e.scheduler.Startup(); err != nil {
		t.Fatalf("scheduler could not retry after storage repair: %v", err)
	}
	defer e.scheduler.Shutdown()
	if e.scheduler.cancel == nil {
		t.Fatal("successful retry did not install a scheduler loop")
	}
}
