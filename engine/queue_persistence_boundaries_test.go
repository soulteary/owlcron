package engine

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	gws "github.com/gorilla/websocket"
	"github.com/soulteary/owlcron/types"
)

func TestExternalQueueRetainsUnreadableDirectoryAndRecoversValidTask(t *testing.T) {
	e := jobTestEngine(t)
	event := installTestPlugin(t, e, "printf '%s\\n' '{\"complete\":1,\"description\":\"recovered command\"}'\n")
	if err := e.queue.EnqueueExternal(&types.QueueTask{Action: "launch_job", Data: map[string]any{"event_id": event.ID, "timestamp": 321}}); err != nil {
		t.Fatal(err)
	}
	file := soleExternalQueueFile(t, e)
	unreadable := filepath.Join(e.config.QueueDir, "unreadable.json")
	if err := os.Mkdir(unreadable, 0700); err != nil {
		t.Fatal(err)
	}
	e.queue.processExternalQueue()
	if got := waitForChainReaction(t, e, event.ID); got.Now != 321 || got.Description != "recovered command" || got.Code != 0 {
		t.Fatalf("unreadable file blocked an independent task: %+v", got)
	}
	if _, err := os.Stat(file); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("processed task was not removed: %v", err)
	}
	if info, err := os.Stat(unreadable); err != nil || !info.IsDir() {
		t.Fatalf("queue replay changed an unreadable path: %v, %v", info, err)
	}
}

func TestQueueShutdownRetainsUnwrittenTaskForNextFlush(t *testing.T) {
	e := jobTestEngine(t)
	q := e.queue
	writeLocalLog(t, e.config.QueueDir, "temporarily occupied")
	q.EnqueueInternal(&types.QueueTask{Action: "launch_job", When: float64(time.Now().Add(time.Hour).Unix()), Data: map[string]any{"event_id": "later"}})
	q.Shutdown()
	if len(q.internalQueue) != 1 {
		t.Fatal("failed flush lost its pending task")
	}
	if err := os.Remove(e.config.QueueDir); err != nil {
		t.Fatal(err)
	}
	q.Shutdown()
	if len(q.internalQueue) != 0 {
		t.Fatal("retry did not release the persisted entry")
	}
	path := soleExternalQueueFile(t, e)
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var entry types.QueueTask
	if err := json.Unmarshal(raw, &entry); err != nil || entry.Action != "launch_job" || entry.Data["event_id"] != "later" {
		t.Fatalf("recovered spool task = %+v, %v", entry, err)
	}
}

func TestExternalQueueDoesNotPersistUnencodableTask(t *testing.T) {
	e := jobTestEngine(t)
	task := &types.QueueTask{Action: "launch_job", Data: map[string]any{"event_id": make(chan bool)}}
	err := e.queue.EnqueueExternal(task)
	if err == nil || !strings.Contains(err.Error(), "unsupported type") {
		t.Fatalf("invalid queue payload returned %v", err)
	}
	files, err := os.ReadDir(e.config.QueueDir)
	if err != nil || len(files) != 0 {
		t.Fatalf("invalid queue payload produced files: %v, %v", files, err)
	}
}

func TestQueueStartupIsIdempotentAndReplaysAnExternalTaskOnce(t *testing.T) {
	e := jobTestEngine(t)
	event := installTestPlugin(t, e, "printf '%s\\n' '{\"complete\":1,\"description\":\"queued once\"}'\n")
	q := e.queue
	if err := q.EnqueueExternal(&types.QueueTask{Action: "launch_job", Data: map[string]any{"event_id": event.ID, "timestamp": 123}}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(q.Shutdown)
	if err := q.Startup(); err != nil {
		t.Fatal(err)
	}
	ticker := q.internalTicker
	if err := q.Startup(); err != nil || q.internalTicker != ticker {
		t.Fatalf("duplicate startup replaced queue processing: %v", err)
	}
	job := waitForChainReaction(t, e, event.ID)
	rows, err := readStoredHistory(t.Context(), e.storage, event.ID)
	if err != nil || len(rows) != 1 || rows[0].ID != job.ID || job.Now != 123 {
		t.Fatalf("queue replay duplicated the admitted job: %+v, %v", rows, err)
	}
}

func TestQueuedSocketEventDeliversOnlyCompleteEnvelope(t *testing.T) {
	e := newSchedulingTestEngine(t, "socket-queue")
	mux := http.NewServeMux()
	e.comm.RegisterRoutes(mux)
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	url := "ws" + strings.TrimPrefix(server.URL, "http") + "/ws"
	socket, _, err := gws.DefaultDialer.DialContext(t.Context(), url, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = socket.Close() })
	authenticateBrowserSocket(t, e, socket, types.Privileges{"admin": true})
	for _, data := range []map[string]any{
		{"event": 123, "data": "invalid event type"},
		{"event": "partial"},
		{"event": "complete_fixture", "data": map[string]string{"data": "queued payload"}},
	} {
		e.queue.EnqueueInternal(&types.QueueTask{Action: "masterSocketEmit", Data: data})
		e.queue.processInternalQueue()
	}
	received := readSocketFixture(t, socket, "complete_fixture")
	if string(received.Data.Log) != `"queued payload"` {
		t.Fatalf("queued socket event lost payload: %s", received.Data.Log)
	}
}

func TestLegacyQueueHeadDoesNotCreateEntryAfterConcurrentRemoval(t *testing.T) {
	e := jobTestEngine(t)
	const key = "global/event_queue/legacy"
	head := map[string]any{"event_id": "legacy", "timestamp": 123}
	if err := e.storage.ListPush(t.Context(), key, head); err != nil {
		t.Fatal(err)
	}
	items, err := e.storage.ListGet(t.Context(), key, 0, 1)
	if err != nil || len(items) != 1 {
		t.Fatalf("legacy head unavailable: %v, %v", items, err)
	}
	if err := e.storage.ListDelete(t.Context(), key, false); err != nil {
		t.Fatal(err)
	}
	if _, _, err := e.scheduler.ensureHeadQueueToken(key, items[0]); err == nil || !strings.Contains(err.Error(), "queue head disappeared") {
		t.Fatalf("legacy head replay returned %v", err)
	}
	items, err = e.storage.ListGet(t.Context(), key, 0, 1)
	if err != nil || len(items) != 0 {
		t.Fatalf("legacy head replay recreated removed work: %v, %v", items, err)
	}
}

func TestPreparedQueueReservationWriteFailureDoesNotStartAnyJobs(t *testing.T) {
	e := jobTestEngine(t)
	admission := stagePreparedQueueFixture(t, e, "")
	backend := &queueFailureStorage{Storage: e.storage}
	e.storage = backend
	backend.fail("active_jobs")
	if ids, exists, err := e.jobManager.resumeQueueAdmission(admission.Token); len(ids) != len(admission.Jobs) || !exists || err == nil || !strings.Contains(err.Error(), "injected queue storage failure") {
		t.Fatalf("failed reservation = %v, %t, %v", ids, exists, err)
	}
	if len(e.GetActiveJobs()) != 0 || len(e.GetDeadJobs()) != 0 {
		t.Fatal("partial durable reservation started execution")
	}
	active, err := backend.ListGet(t.Context(), "active_jobs", 0, 0)
	if err != nil || len(active) != 0 {
		t.Fatalf("failed batch wrote reservations: %+v, %v", active, err)
	}
	persisted, err := e.jobManager.loadQueueAdmission(admission.Token)
	if err != nil || persisted == nil || len(persisted.Jobs) != len(admission.Jobs) {
		t.Fatalf("failed reservation lost its prepared batch: %+v, %v", persisted, err)
	}
}
