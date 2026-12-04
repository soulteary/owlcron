package engine

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/soulteary/owlcron/storage"
	"github.com/soulteary/owlcron/types"
)

func TestQueueReplayRejectsDamagedOrConflictingAdmissions(t *testing.T) {
	e := jobTestEngine(t)
	m := e.jobManager
	if ids, found, err := m.resumeQueueAdmission("unseen"); err != nil || found || ids != nil {
		t.Fatalf("absent admission = %v, %t, %v", ids, found, err)
	}
	tests := []struct {
		name, token, record, want string
	}{
		{"invalid token", "two words", "", "invalid queue admission token"},
		{"invalid JSON", "stored", "{", "unexpected end"},
		{"wrong token", "stored", `{"token":"different","event_id":"scheduled","jobs":[{}]}`, "invalid queue admission record"},
		{"wrong event", "stored", `{"token":"stored","event_id":"scheduled","timestamp":100,"jobs":[{"id":"one","event":"other","now":100}]}`, "invalid queue admission job snapshot"},
		{"duplicate jobs", "stored", `{"token":"stored","event_id":"scheduled","timestamp":100,"jobs":[{"id":"one","event":"scheduled","now":100},{"id":"one","event":"scheduled","now":100}]}`, "invalid queue admission job snapshot"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.record != "" {
				if err := e.storage.Put(t.Context(), "queue_admissions:stored", []byte(tt.record)); err != nil {
					t.Fatal(err)
				}
			}
			ids, found, err := m.resumeQueueAdmission(tt.token)
			if found || ids != nil || err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("damaged admission = %v, %t, %v", ids, found, err)
			}
			if len(e.GetActiveJobs()) != 0 {
				t.Fatal("invalid admission reserved jobs")
			}
		})
	}
}

func TestPreparedQueueAdmissionEnforcesLimitsAfterRestart(t *testing.T) {
	tests := []struct {
		name, want string
	}{
		{"disabled event", "queued event no longer enabled"},
		{"event", "queued admission exceeds event concurrency limit"},
		{"global", "queued admission exceeds global concurrency limit"},
		{"disabled category", "queued category is disabled"},
		{"category", "queued admission exceeds category concurrency limit"},
		{"leadership", "leadership lost"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := jobTestEngine(t)
			admission := stagePreparedQueueFixture(t, e, tt.name)
			ids, found, err := e.jobManager.resumeQueueAdmission(admission.Token)
			if !found || len(ids) != 2 || ids[0] != "fixture-first" || ids[1] != "fixture-second" || err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("prepared admission = %v, %t, %v", ids, found, err)
			}
			active, err := e.storage.ListGet(t.Context(), "active_jobs", 0, 0)
			if err != nil || len(active) != 0 || len(e.GetActiveJobs()) != 0 {
				t.Fatalf("rejected batch reserved work: %v, %v", active, err)
			}
			stored, err := e.jobManager.loadQueueAdmission(admission.Token)
			if err != nil || stored == nil || len(stored.Jobs) != 2 {
				t.Fatalf("rejected batch lost durable admission: %v, %v", stored, err)
			}
		})
	}
}

func stagePreparedQueueFixture(t *testing.T, e *Engine, mode string) queueAdmission {
	t.Helper()
	event := installTestPlugin(t, e, "printf '%s\\n' '{\"complete\":1}'")
	event.MaxChildren = 0
	switch mode {
	case "disabled event":
		event.Enabled = false
	case "event", "global", "category":
		configureMultiplexLimit(t, e, event, mode)
	case "disabled category":
		event.Category = "unavailable"
	case "leadership":
		e.multi.Master = false
	}
	if err := e.scheduler.AddEvent(event); err != nil {
		t.Fatal(err)
	}
	admission := queueAdmission{
		Token: "fixture-batch", EventID: event.ID, Timestamp: 100,
		Jobs: []*types.Job{
			{ID: "fixture-first", Event: event.ID, Target: "local", Category: event.Category, Now: 100},
			{ID: "fixture-second", Event: event.ID, Target: "local", Category: event.Category, Now: 100},
		},
	}
	if err := e.jobManager.stageQueueAdmission(admission.Token, admission.Jobs); err != nil {
		t.Fatal(err)
	}
	return admission
}

func TestQueueAdmissionRetainsOriginalSnapshotsAndChecksHeadOwnership(t *testing.T) {
	e := jobTestEngine(t)
	m := e.jobManager
	admission := stagePreparedQueueFixture(t, e, "event")
	const storageKey = "queue_admissions:fixture-batch"
	before, err := e.storage.Get(t.Context(), storageKey)
	if err != nil {
		t.Fatal(err)
	}
	admission.Jobs[0].Hostname = "different"
	if err := m.stageQueueAdmission(admission.Token, admission.Jobs); err == nil || !strings.Contains(err.Error(), "already exists") {
		t.Fatalf("second preparation: %v", err)
	}
	after, err := e.storage.Get(t.Context(), storageKey)
	if err != nil || string(after) != string(before) {
		t.Fatalf("duplicate preparation changed snapshot: %s, %v", after, err)
	}

	queue := "global/event_queue/" + admission.EventID
	oldHead := map[string]any{"timestamp": 100}
	currentHead := map[string]any{"queue_token": "current", "timestamp": 200}
	if err := e.storage.ListPush(t.Context(), queue, currentHead); err != nil {
		t.Fatal(err)
	}
	if _, _, err := e.scheduler.ensureHeadQueueToken(queue, oldHead); err == nil || !strings.Contains(err.Error(), "head changed") {
		t.Fatalf("older snapshot retokenized the queue: %v", err)
	}
	if err := e.scheduler.removeAdmittedQueueHead(queue, "stale"); err == nil || !strings.Contains(err.Error(), "head changed") {
		t.Fatalf("stale admission removed another head: %v", err)
	}
	items, err := e.storage.ListGet(t.Context(), queue, 0, 0)
	raw, marshalErr := json.Marshal(items)
	if err != nil || marshalErr != nil || len(items) != 1 || string(raw) != `[{"queue_token":"current","timestamp":200}]` {
		t.Fatalf("queue was modified: %s, %v, %v", raw, err, marshalErr)
	}
}

func TestQueueAdmissionRequiresAtomicStorage(t *testing.T) {
	e := jobTestEngine(t)
	m := e.jobManager
	if err := m.stageQueueAdmission("no-jobs", nil); err == nil || !strings.Contains(err.Error(), "no jobs") {
		t.Fatalf("empty admission: %v", err)
	}
	e.storage = struct{ storage.Storage }{e.storage}
	if err := m.stageQueueAdmission("requires-cas", []*types.Job{{ID: "first", Event: "registered"}}); !errors.Is(err, storage.ErrUnsupported) {
		t.Fatalf("non-atomic storage accepted admission: %v", err)
	}
}
