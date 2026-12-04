package engine

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/soulteary/owlcron/storage"
	"github.com/soulteary/owlcron/types"
)

type localQueueUnavailable struct{ storage.Storage }

func (s localQueueUnavailable) ListPush(ctx context.Context, key string, value any) error {
	if strings.HasPrefix(key, "global/event_queue/") {
		return errors.New("queue backend unavailable")
	}
	return s.Storage.ListPush(ctx, key, value)
}

func (s localQueueUnavailable) Update(ctx context.Context, key string, update func([]byte) ([]byte, error)) error {
	return s.Storage.(storage.AtomicStorage).Update(ctx, key, update)
}

func TestQueueAdmissionDefersWhenTheEventHasNoAvailableWorker(t *testing.T) {
	e := jobTestEngine(t)
	event := installTestPlugin(t, e, "printf '%s\\n' '{\"complete\":1}'\n")
	event.Target = "missing-worker"
	event.Queue = true
	event.QueueMax = 1

	ids, err := e.jobManager.LaunchOrQueueJobWithIDs(event, 123)
	if err != nil || ids == nil || len(ids) != 0 || e.GetEventQueues()[event.ID] != 1 {
		t.Fatalf("deferred admission = %v %v, queue=%v", ids, err, e.GetEventQueues())
	}
	rows, err := e.storage.ListGet(t.Context(), "global/event_queue/"+event.ID, 0, 0)
	if err != nil || len(rows) != 1 {
		t.Fatalf("persisted queue = %v %v", rows, err)
	}
	if _, err := e.jobManager.LaunchOrQueueJobWithIDs(event, 124); err == nil || !strings.Contains(err.Error(), "queue is full") {
		t.Fatalf("queue capacity error = %v", err)
	}
	if e.GetEventQueues()[event.ID] != 1 {
		t.Fatal("rejected job changed queue length")
	}
}

func TestUnavailableQueueBackendSpoolsJobAndRetainsTimestamp(t *testing.T) {
	e := jobTestEngine(t)
	event := installTestPlugin(t, e, "printf '%s\\n' '{\"complete\":1,\"description\":\"from spool\"}'\n")
	e.storage = localQueueUnavailable{e.storage}
	timestamp := time.Now().Add(-time.Minute).Unix()
	if err := e.jobManager.queueJob(event, timestamp); err != nil {
		t.Fatal(err)
	}
	path := soleExternalQueueFile(t, e)
	var task types.QueueTask
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err = json.Unmarshal(raw, &task); err != nil || task.Action != "launch_job" || task.Data["event_id"] != event.ID {
		t.Fatalf("spooled job = %+v, %v", task, err)
	}
	e.queue.processExternalQueue()
	job := waitForChainReaction(t, e, event.ID)
	if job.Now != timestamp || job.Code != 0 || job.Description != "from spool" {
		t.Fatalf("spooled execution = %d %d %q", job.Now, job.Code, job.Description)
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("consumed spool file still exists: %v", err)
	}
}

func TestExternalQueueRetainsFutureTasksAndDropsUnreadableRecords(t *testing.T) {
	e := jobTestEngine(t)
	event := installTestPlugin(t, e, "printf '%s\\n' '{\"complete\":1}'\n")
	future := &types.QueueTask{Action: "launch_job", When: float64(time.Now().Add(time.Hour).Unix()), Data: map[string]any{"event_id": event.ID}}
	e.queue.EnqueueInternal(future)
	e.queue.Shutdown()
	path := soleExternalQueueFile(t, e)
	broken := filepath.Join(e.config.QueueDir, "broken.json")
	if err := os.WriteFile(broken, []byte("{"), 0600); err != nil {
		t.Fatal(err)
	}
	e.queue.processExternalQueue()
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("future task lost during replay: %v", err)
	}
	if _, err := os.Stat(broken); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("malformed record kept: %v", err)
	}
	if len(e.GetActiveJobs()) != 0 {
		t.Fatal("future job ran early")
	}
}

func TestQueueFallbackFailureDoesNotCountUnrecordedJob(t *testing.T) {
	e := jobTestEngine(t)
	e.storage = localQueueUnavailable{e.storage}
	if err := os.WriteFile(e.config.QueueDir, nil, 0600); err != nil {
		t.Fatal(err)
	}
	event := &types.Event{ID: "deferred"}
	if err := e.jobManager.queueJob(event, 123); err == nil || !strings.Contains(err.Error(), "failed to enqueue job") {
		t.Fatalf("spool failure = %v", err)
	}
	if e.GetEventQueues()[event.ID] != 0 {
		t.Fatal("an unrecorded job was counted")
	}
}

func TestInternalQueueHandlesMissingAndImplicitScheduleTimes(t *testing.T) {
	e := jobTestEngine(t)
	event := installTestPlugin(t, e, "printf '%s\\n' '{\"complete\":1}'\n")
	for _, data := range []map[string]any{{}, {"event_id": "missing-event"}} {
		e.queue.EnqueueInternal(&types.QueueTask{Action: "launch_job", Data: data})
	}
	e.queue.processInternalQueue()
	if len(e.GetActiveJobs()) != 0 {
		t.Fatal("invalid queue record started a job")
	}
	before := time.Now().Unix()
	e.queue.EnqueueInternal(&types.QueueTask{Action: "launch_job", Data: map[string]any{"event_id": event.ID}})
	e.queue.processInternalQueue()
	if job := waitForChainReaction(t, e, event.ID); job.Now < before || job.Now > time.Now().Unix() {
		t.Fatalf("implicit scheduling time = %d", job.Now)
	}
}

func soleExternalQueueFile(t *testing.T, e *Engine) string {
	t.Helper()
	paths, err := filepath.Glob(filepath.Join(e.config.QueueDir, "*.json"))
	if err != nil || len(paths) != 1 {
		t.Fatalf("external queue files = %v, %v", paths, err)
	}
	return paths[0]
}
