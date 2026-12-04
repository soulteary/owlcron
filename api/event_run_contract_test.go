package api

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/soulteary/owlcron/engine"
	"github.com/soulteary/owlcron/types"
)

func TestRunEventQueuesEffectiveSettingsWithoutSavingOverrides(t *testing.T) {
	e, handler, event := queueEventRequestFixture(t)
	session := addSecurityUser(t, e, "queue-admin", types.Privileges{"admin": true})
	response := securityRequest(t, handler, "/api/app/run_event", `{"id":"sample","target":"maintenance","now":123,"timeout":29,"cwd":"/var/tmp","params":{"message":"overridden"}}`, session)
	assertQueuedRun(t, response)

	pending := readQueuedRuns(t, e, event.ID)
	if len(pending) != 1 {
		t.Fatalf("queued jobs = %d", len(pending))
	}
	assertManualRunOverrides(t, pending[0])
	original, ok := e.GetScheduler().GetEvent(event.ID)
	if !ok || original.Target != "local" || original.Timeout != 10 || original.Params["message"] != "scheduled" || original.CWD != "" {
		t.Fatalf("scheduled definition changed: %+v", original)
	}

	response = securityRequest(t, handler, "/api/app/run_event", `{"id":"sample"}`, session)
	if response["code"] == float64(0) || !strings.Contains(response["description"].(string), "queue is full") {
		t.Fatalf("over-capacity response = %+v", response)
	}
	if pending := readQueuedRuns(t, e, event.ID); len(pending) != 1 {
		t.Fatalf("over-capacity request added another job: %+v", pending)
	}
}

func TestRunEventRecordsAPIKeySourceAndRejectsInvalidChanges(t *testing.T) {
	e, handler, event := queueEventRequestFixture(t)
	key := &types.APIKey{ID: "local-queue-key", Key: "queue-fixture-key", Title: "Queue Fixture", Enabled: true, Privileges: types.Privileges{"run_events": true}}
	if err := e.SaveAPIKeyToStorage(key); err != nil {
		t.Fatal(err)
	}
	for _, body := range []string{
		`{"id":"nonexistent","api_key":"queue-fixture-key"}`,
		`{"id":"sample","timeout":"tomorrow","api_key":"queue-fixture-key"}`,
		`{"id":"sample","timeout":-1,"api_key":"queue-fixture-key"}`,
		`{"id":"sample","plugin":"missing","api_key":"queue-fixture-key"}`,
	} {
		if response := securityRequest(t, handler, "/api/app/run_event", body, ""); response["code"] == float64(0) {
			t.Fatalf("invalid run accepted: %s, %+v", body, response)
		}
	}
	if rows := readQueuedRuns(t, e, event.ID); len(rows) != 0 {
		t.Fatalf("invalid run created %d queued jobs", len(rows))
	}
	response := securityRequest(t, handler, "/api/app/run_event", `{"id":"sample","api_key":"queue-fixture-key","params":{"level":"full"}}`, "")
	assertQueuedRun(t, response)
	rows := readQueuedRuns(t, e, event.ID)
	if len(rows) != 1 || rows[0].Event.Source != "API Key (Queue Fixture)" || rows[0].Event.Params["level"] != "full" {
		t.Fatalf("queued API key run = %+v", rows)
	}
}

func queueEventRequestFixture(t *testing.T) (*engine.Engine, http.Handler, *types.Event) {
	t.Helper()
	e, handler := securityServer(t)
	// A disabled plugin keeps these requests in the queue without spawning a job.
	plugin := &types.Plugin{ID: "queued", Title: "Queued plugin", Params: []*types.PluginParam{{ID: "message", Type: "text"}, {ID: "level", Type: "text"}}}
	if err := e.GetJobManager().SavePluginToStorage(plugin); err != nil {
		t.Fatal(err)
	}
	event := &types.Event{ID: "sample", Title: "Sample event", Plugin: plugin.ID, Target: "local", Enabled: true, Queue: true, QueueMax: 1, Timeout: 10, Params: map[string]any{"message": "scheduled", "level": "brief"}}
	if err := e.GetScheduler().AddEvent(event); err != nil {
		t.Fatal(err)
	}
	return e, handler, event
}

type fixtureQueuedRun struct {
	Timestamp int64       `json:"timestamp"`
	Event     types.Event `json:"event"`
}

func readQueuedRuns(t *testing.T, e *engine.Engine, eventID string) []fixtureQueuedRun {
	t.Helper()
	items, err := e.GetStorage().ListGet(t.Context(), "global/event_queue/"+eventID, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(items)
	if err != nil {
		t.Fatal(err)
	}
	var rows []fixtureQueuedRun
	if err := json.Unmarshal(data, &rows); err != nil {
		t.Fatal(err)
	}
	return rows
}

func assertQueuedRun(t *testing.T, response map[string]any) {
	t.Helper()
	ids, ok := response["ids"].([]any)
	if response["code"] != float64(0) || !ok || len(ids) != 0 {
		t.Fatalf("queued run = %+v, want success with no job id yet", response)
	}
}

func assertManualRunOverrides(t *testing.T, queued fixtureQueuedRun) {
	t.Helper()
	if queued.Timestamp != 123 || queued.Event.Target != "maintenance" || queued.Event.Timeout != 29 || queued.Event.CWD != "/var/tmp" {
		t.Fatalf("queued options = %+v", queued)
	}
	if queued.Event.Params["message"] != "overridden" || queued.Event.Params["level"] != "brief" || queued.Event.Source != "Manual (queue-admin)" {
		t.Fatalf("queued parameters = %v, source = %q", queued.Event.Params, queued.Event.Source)
	}
}
