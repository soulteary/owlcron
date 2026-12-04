package engine

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	gorillaWS "github.com/gorilla/websocket"
	"github.com/soulteary/owlcron/types"
	ws "github.com/soulteary/owlcron/websocket"
	"go.uber.org/zap"
)

func TestBrowserSocketSubscriptionAndDisconnect(t *testing.T) {
	e, handler, conn := browserSocketFixture(t)
	writeSocketFixture(t, conn, "ping", nil)
	readSocketFixture(t, conn, "pong")
	writeSocketFixture(t, conn, "subscribe", map[string]any{"channels": []string{"job_update"}})
	readSocketFixture(t, conn, "error")
	authenticateBrowserSocket(t, e, conn, types.Privileges{"admin": true})

	writeSocketFixture(t, conn, "subscribe", map[string]any{"channels": "job_update"})
	readSocketFixture(t, conn, "error")
	writeSocketFixture(t, conn, "subscribe", map[string]any{"channels": []string{"job_update", "event_update"}})
	readSocketFixture(t, conn, "subscribed")
	handler.BroadcastJobUpdate(&types.Job{ID: "test-run"})
	broadcast := readSocketFixture(t, conn, "broadcast")
	if broadcast.Channel != "job_update" || broadcast.Data.Job == nil || broadcast.Data.Job.ID != "test-run" {
		t.Fatalf("job broadcast = %+v", broadcast)
	}
	writeSocketFixture(t, conn, "unsubscribe", map[string]any{"channels": []string{"job_update"}})
	readSocketFixture(t, conn, "unsubscribed")
	assertSocketChannels(t, handler, []string{"event_update"})

	writeSocketFixture(t, conn, "unsubscribe", "all")
	readSocketFixture(t, conn, "unsubscribed")
	assertSocketChannels(t, handler, nil)
	writeSocketFixture(t, conn, "subscribe", map[string]any{"channels": []string{"event_update"}})
	readSocketFixture(t, conn, "subscribed")
	if err := conn.Close(); err != nil {
		t.Fatal(err)
	}
	waitForCondition(t, 5*time.Second, func() bool {
		handler.mu.RLock()
		defer handler.mu.RUnlock()
		return len(handler.channels) == 0
	})
}

func TestBrowserSocketStreamsLogChunksAndCompletion(t *testing.T) {
	e, handler, conn := browserSocketFixture(t)
	authenticateBrowserSocket(t, e, conn, types.Privileges{"cat_limit": true, "cat_allowed": true})

	const chunk = 64 * 1024
	logContent := strings.Repeat("log\n", chunk/2) + "last line\n"
	name := filepath.Join(t.TempDir(), "job.log")
	if err := os.WriteFile(name, []byte(logContent), 0600); err != nil {
		t.Fatal(err)
	}
	job := &types.Job{ID: "allowed-job", Category: "allowed", LogFile: name}
	e.mu.Lock()
	e.activeJobs[job.ID] = job
	e.activeJobs["private-job"] = &types.Job{ID: "private-job", Category: "private", LogFile: name}
	e.mu.Unlock()

	for _, data := range []any{map[string]string{}, map[string]string{"job_id": "private-job"}, map[string]string{"job_id": "missing-job"}} {
		writeSocketFixture(t, conn, "watch_job_log", data)
		readSocketFixture(t, conn, "error")
	}
	writeSocketFixture(t, conn, "watch_job_log", map[string]string{"job_id": job.ID})
	readSocketFixture(t, conn, "watching_log")
	first := readSocketFixture(t, conn, "log_data")
	assertSocketLogChunk(t, first, job.ID, logContent[:chunk], chunk)

	e.mu.Lock()
	delete(e.activeJobs, job.ID)
	e.deadJobs[job.ID] = &types.Job{ID: job.ID, Category: job.Category, Complete: true}
	e.mu.Unlock()
	assertSocketLogChunk(t, readSocketFixture(t, conn, "log_data"), job.ID, logContent[chunk:2*chunk], 2*chunk)
	assertSocketLogChunk(t, readSocketFixture(t, conn, "log_data"), job.ID, logContent[2*chunk:], len(logContent))
	if done := readSocketFixture(t, conn, "log_complete"); done.Data.JobID != job.ID {
		t.Fatalf("completion = %+v", done.Data)
	}
	waitForCondition(t, 5*time.Second, func() bool {
		handler.mu.RLock()
		defer handler.mu.RUnlock()
		return len(handler.logWatchers) == 0
	})
}

func TestBrowserSocketReplacesAndRemovesLogWatch(t *testing.T) {
	e, handler, conn := browserSocketFixture(t)
	authenticateBrowserSocket(t, e, conn, types.Privileges{"admin": true})
	file := filepath.Join(t.TempDir(), "empty.log")
	if err := os.WriteFile(file, nil, 0600); err != nil {
		t.Fatal(err)
	}
	job := &types.Job{ID: "job", LogFile: file}
	e.mu.Lock()
	e.activeJobs[job.ID] = job
	e.mu.Unlock()

	data := map[string]string{"job_id": job.ID}
	writeSocketFixture(t, conn, "watch_job_log", data)
	readSocketFixture(t, conn, "watching_log")
	first := lookupSocketWatcher(t, handler, job.ID)
	writeSocketFixture(t, conn, "watch_job_log", data)
	readSocketFixture(t, conn, "watching_log")
	second := lookupSocketWatcher(t, handler, job.ID)
	if first == second {
		t.Fatal("a repeated watch kept the old watcher")
	}
	assertSocketWatcherStopped(t, first)

	writeSocketFixture(t, conn, "unwatch_job_log", data)
	writeSocketFixture(t, conn, "ping", nil)
	readSocketFixture(t, conn, "pong")
	assertSocketWatcherStopped(t, second)
	handler.mu.RLock()
	defer handler.mu.RUnlock()
	if len(handler.logWatchers) != 0 {
		t.Fatal("unwatch left a registered watcher")
	}
}

func TestReadLogChunkPreservesOffsetAtEndAndWhenFileIsMissing(t *testing.T) {
	h := NewWebSocketHandler(nil, zap.NewNop())
	name := filepath.Join(t.TempDir(), "log")
	if got, position := h.readLogChunk(name, 5); len(got) != 0 || position != 5 {
		t.Fatalf("missing file = %q at %d", got, position)
	}
	if err := os.WriteFile(name, []byte("first\nlast\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if got, position := h.readLogChunk(name, 6); !bytes.Equal(got, []byte("last\n")) || position != 11 {
		t.Fatalf("second line = %q at %d", got, position)
	}
	if got, position := h.readLogChunk(name, 11); len(got) != 0 || position != 11 {
		t.Fatalf("end of file = %q at %d", got, position)
	}
}

func browserSocketFixture(t *testing.T) (*Engine, *WebSocketHandler, *gorillaWS.Conn) {
	t.Helper()
	e := securityEngine(t)
	t.Cleanup(e.cancel)
	handler := NewWebSocketHandler(e, zap.NewNop())
	wsServer := ws.NewServer(handler, zap.NewNop())
	server := httptest.NewServer(http.HandlerFunc(wsServer.HandleWebSocket))
	t.Cleanup(server.Close)
	t.Cleanup(wsServer.Shutdown)
	conn, _, err := gorillaWS.DefaultDialer.DialContext(t.Context(), "ws"+strings.TrimPrefix(server.URL, "http"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return e, handler, conn
}

func authenticateBrowserSocket(t *testing.T, e *Engine, conn *gorillaWS.Conn, p types.Privileges) {
	t.Helper()
	key := &types.APIKey{ID: "local-test", Title: "Fixture key", Key: "test-only-browser-socket", Enabled: true, Privileges: p}
	if err := e.SaveAPIKeyToStorage(key); err != nil {
		t.Fatal(err)
	}
	writeSocketFixture(t, conn, "auth", map[string]string{"api_key": key.Key})
	if result := readSocketFixture(t, conn, "auth_success"); !result.Data.Authenticated {
		t.Fatal("valid fixture key was rejected")
	}
	readSocketFixture(t, conn, "status")
	readSocketFixture(t, conn, "update")
}

func writeSocketFixture(t *testing.T, conn *gorillaWS.Conn, kind string, data any) {
	t.Helper()
	if err := conn.WriteJSON(map[string]any{"type": kind, "data": data}); err != nil {
		t.Fatalf("write %s: %v", kind, err)
	}
}

type socketFixtureReply struct {
	Type    string `json:"type"`
	Channel string `json:"channel"`
	Data    struct {
		Authenticated bool            `json:"authenticated"`
		Job           *types.Job      `json:"job"`
		JobID         string          `json:"job_id"`
		Log           json.RawMessage `json:"data"`
		Offset        int             `json:"offset"`
	} `json:"data"`
}

func readSocketFixture(t *testing.T, conn *gorillaWS.Conn, want string) socketFixtureReply {
	t.Helper()
	if err := conn.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	var got socketFixtureReply
	if err := conn.ReadJSON(&got); err != nil {
		t.Fatalf("read %s: %v", want, err)
	}
	if got.Type != want {
		t.Fatalf("response type = %q, want %q", got.Type, want)
	}
	return got
}

func assertSocketLogChunk(t *testing.T, got socketFixtureReply, jobID, want string, offset int) {
	t.Helper()
	var data string
	if err := json.Unmarshal(got.Data.Log, &data); err != nil {
		t.Fatalf("decode log payload: %v", err)
	}
	if got.Data.JobID != jobID || got.Data.Offset != offset || data != want {
		t.Fatalf("log chunk for %q has %d bytes at offset %d, want %q with %d bytes at %d", got.Data.JobID, len(data), got.Data.Offset, jobID, len(want), offset)
	}
}

func assertSocketChannels(t *testing.T, h *WebSocketHandler, want []string) {
	t.Helper()
	h.mu.RLock()
	defer h.mu.RUnlock()
	var channels []string
	for name := range h.channels {
		channels = append(channels, name)
	}
	slices.Sort(channels)
	if !slices.Equal(channels, want) {
		t.Fatalf("channels = %v, want %v", channels, want)
	}
}

func lookupSocketWatcher(t *testing.T, h *WebSocketHandler, jobID string) *logWatcher {
	t.Helper()
	h.mu.RLock()
	defer h.mu.RUnlock()
	for _, w := range h.logWatchers[jobID] {
		return w
	}
	t.Fatal("log watcher missing")
	return nil
}

func assertSocketWatcherStopped(t *testing.T, watcher *logWatcher) {
	t.Helper()
	select {
	case <-watcher.cancel:
	default:
		t.Fatal("log watcher was not canceled")
	}
}
