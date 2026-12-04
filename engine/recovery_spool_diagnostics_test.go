package engine

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/soulteary/owlcron/storage"
	"github.com/soulteary/owlcron/types"
)

func TestCompletionReplayReportsCorruptEntriesAndStillRestoresValidJobs(t *testing.T) {
	e := jobTestEngine(t)
	const id = "fixture-restored"
	m := e.jobManager
	if err := m.writeCompletionSpool(&types.Job{ID: id, Event: "scheduled", Hostname: e.Hostname(), Description: "retained result", Complete: true, TimeEnd: 5}); err != nil {
		t.Fatal(err)
	}
	damaged := map[string]string{
		"damaged-json":      "{",
		"unfinished-record": `{"id":"unfinished-record","complete":false}`,
		"mismatched-record": `{"id":"unexpected-job","complete":true}`,
	}
	for id, payload := range damaged {
		if err := os.WriteFile(m.legacyCompletionSpoolPath(id), []byte(payload), 0600); err != nil {
			t.Fatal(err)
		}
	}
	err := m.RetryPendingCompletions()
	if err == nil {
		t.Fatal("corrupt completion files were not reported")
	}
	for id, payload := range damaged {
		path := m.legacyCompletionSpoolPath(id)
		contents, readErr := os.ReadFile(path)
		if !strings.Contains(err.Error(), id) || readErr != nil || string(contents) != payload {
			t.Fatalf("failed recovery did not preserve %q for diagnosis: %v, %v", id, err, readErr)
		}
	}
	restored, ok := e.GetDeadJob(id)
	if !ok || !restored.Complete || restored.StorageError != "" || restored.Description != "retained result" {
		t.Fatalf("valid completion was not restored: %+v", restored)
	}
	if _, err := os.Stat(m.legacyCompletionSpoolPath(id)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("successful recovery left its local spool file: %v", err)
	}
	if _, err := e.storage.Get(t.Context(), "jobs:unexpected-job"); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("mismatched spool file produced a job: %v", err)
	}
}

func TestNotificationSpoolRetainsWorkDuringBackendOutage(t *testing.T) {
	e := jobTestEngine(t)
	remote := e.notifications
	delivery := func(context.Context, *Notification) error { return nil }
	offline, err := NewNotificationQueue(notificationOutage{e.storage}, NotificationQueueConfig{}, delivery)
	if err != nil {
		t.Fatal(err)
	}
	e.notifications = offline
	if err := e.enqueueNotification(t.Context(), "retained-work", "email", map[string]string{"body": "durable output"}); err != nil {
		t.Fatal(err)
	}
	path := singleNotificationSpoolPath(t, e)
	if err := e.replayNotificationSpool(t.Context()); err == nil || !strings.Contains(err.Error(), "backend unavailable") {
		t.Fatalf("outage during replay returned %v", err)
	}
	var retained notificationSpool
	raw, err := os.ReadFile(path)
	if err != nil || json.Unmarshal(raw, &retained) != nil || retained.ID != "retained-work" ||
		string(retained.Payload) != `{"body":"durable output"}` {
		t.Fatalf("failed replay lost pending record: %v", err)
	}
	e.notifications = remote
	if err := e.replayNotificationSpool(t.Context()); err != nil {
		t.Fatal(err)
	}
	persisted, err := remote.Get(t.Context(), "retained-work")
	if err != nil || persisted.State != "pending" || string(persisted.Payload) != string(retained.Payload) {
		t.Fatalf("notification was not durably admitted after recovery: %v", err)
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("successful replay retained original file: %v", err)
	}
}

func singleNotificationSpoolPath(t *testing.T, e *Engine) string {
	t.Helper()
	paths, err := filepath.Glob(filepath.Join(e.config.QueueDir, "notifications", "*.json"))
	if err != nil || len(paths) != 1 {
		t.Fatalf("notification spool files: %q, %v", paths, err)
	}
	return paths[0]
}
