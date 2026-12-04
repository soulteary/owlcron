package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestAccountEmailDeliveryRecordsOnlyRedactedTransportOutcome(t *testing.T) {
	for _, tt := range []struct {
		name, refusal, state string
		accepted             bool
	}{
		{"accepted", "QUIT", "sent", true},
		{"recipient rejected", "RCPT", "pending", false},
		{"server unavailable", "GREETING", "pending", false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			e, user := accountActionTestEngine(t)
			mail, accepted := replyTestSMTP(t, tt.refusal)
			mail.engine = e
			mail.config.From = "sender@example.test"
			e.jobManager.mailManager = mail
			if err := e.IssueEmailVerification(t.Context(), user.ID, "new@example.test"); err != nil {
				t.Fatal(err)
			}
			rows, err := e.ListNotifications(t.Context(), "pending", 1)
			if err != nil || len(rows) != 1 {
				t.Fatalf("expected one account email, got %d, %v", len(rows), err)
			}
			if err := e.notifications.RunOnce(t.Context()); err != nil {
				t.Fatal(err)
			}
			result, err := e.notifications.Get(t.Context(), rows[0].ID)
			if err != nil || result.State != tt.state || result.Attempts != 1 || <-accepted != tt.accepted {
				t.Fatalf("account notification delivery = %v, %v", result, err)
			}
			if tt.accepted {
				if len(result.Payload) != 0 || result.LastError != "" {
					t.Fatal("delivered account email retained its payload or an error")
				}
			} else if result.LastError != "account email delivery failed" {
				t.Fatalf("transport error exposed SMTP details: %q", result.LastError)
			}
		})
	}
}

func TestNotificationDeliveryRejectsUnreadablePayloadsBeforeCallingTransport(t *testing.T) {
	e := jobTestEngine(t)
	for _, kind := range []string{"email", "webhook", "account_email", "unsupported"} {
		n := &Notification{ID: "invalid", Kind: kind, Payload: json.RawMessage("{")}
		err := e.deliverNotification(t.Context(), n)
		var permanent *NotificationDeliveryError
		if !errors.As(err, &permanent) || !permanent.Permanent {
			t.Fatalf("invalid %q payload returned retryable result: %v", kind, err)
		}
	}
}

func TestNotificationLocalOutboxProcessesBoundedBatches(t *testing.T) {
	e := jobTestEngine(t)
	directory := filepath.Join(e.config.QueueDir, "notifications")
	if err := os.MkdirAll(directory, 0700); err != nil {
		t.Fatal(err)
	}
	for i := range 101 {
		id := fmt.Sprintf("notice-%03d", i)
		entry := fmt.Sprintf(`{"id":%q,"kind":"email","payload":{"body":"durable"}}`, id)
		writeLocalLog(t, filepath.Join(directory, id+".json"), entry)
	}
	for _, want := range []int{100, 101} {
		if err := e.replayNotificationSpool(t.Context()); err != nil {
			t.Fatal(err)
		}
		files, err := os.ReadDir(directory)
		if err != nil || len(files) != 101-want {
			t.Fatalf("after %d records, remaining outbox files = %d, %v", want, len(files), err)
		}
		rows, err := e.ListNotifications(t.Context(), "pending", 101)
		if err != nil || len(rows) != want {
			t.Fatalf("replay admitted %d records, want %d: %v", len(rows), want, err)
		}
	}
}

func TestNotificationSpoolReportsFileConflictWhenSharedQueueIsUnavailable(t *testing.T) {
	e := jobTestEngine(t)
	if err := os.MkdirAll(e.config.QueueDir, 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(e.config.QueueDir, "notifications")
	writeLocalLog(t, path, "existing managed file")
	offline, err := NewNotificationQueue(notificationOutage{e.storage}, NotificationQueueConfig{}, func(context.Context, *Notification) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	e.notifications = offline
	err = e.enqueueNotification(t.Context(), "cannot-store", "email", map[string]string{"body": "fixture"})
	if err == nil || !strings.Contains(err.Error(), path) {
		t.Fatalf("unavailable durable outbox returned %v", err)
	}
	if err := e.replayNotificationSpool(t.Context()); err == nil {
		t.Fatal("outbox file conflict was ignored")
	}
	if data, err := os.ReadFile(path); err != nil || string(data) != "existing managed file" {
		t.Fatalf("fallback overwrote an existing file: %q, %v", data, err)
	}
}

func TestManualNotificationRetryPreservesOriginalPendingNotification(t *testing.T) {
	e := jobTestEngine(t)
	const id = "manual-retry-boundary"
	ctx := t.Context()
	if err := e.enqueueNotification(ctx, id, "email", map[string]string{"body": "immutable content"}); err != nil {
		t.Fatal(err)
	}
	if err := e.RetryNotification(ctx, id); err == nil || !strings.Contains(err.Error(), "only dead notifications") {
		t.Fatalf("retry admitted a pending notification again: %v", err)
	}
	pending, err := e.notifications.Get(ctx, id)
	if err != nil || pending.State != "pending" || pending.Attempts != 0 || string(pending.Payload) != `{"body":"immutable content"}` {
		t.Fatalf("rejected retry changed the queued item: %v, %v", pending, err)
	}
	if err := e.storage.Put(ctx, notificationKey(id), []byte("{")); err != nil {
		t.Fatal(err)
	}
	if err := e.RetryNotification(ctx, id); err == nil {
		t.Fatal("retry silently rewrote a corrupt notification")
	}
	if got, err := e.storage.Get(ctx, notificationKey(id)); err != nil || string(got) != "{" {
		t.Fatalf("rejected retry changed the underlying record: %q, %v", got, err)
	}
}

func TestNotificationAdmissionRejectsUnsupportedAndOversizedPayloads(t *testing.T) {
	e := jobTestEngine(t)
	for _, tt := range []struct {
		name string
		data any
		want string
	}{
		{"unknown encoding", make(chan bool), "unsupported type"},
		{"oversized content", strings.Repeat("x", 256<<10), "exceeds 256 KiB"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if err := e.enqueueNotification(t.Context(), tt.name, "email", tt.data); err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("admission error = %v, want %q", err, tt.want)
			}
		})
	}
	if got, err := e.ListNotifications(t.Context(), "", 5); err != nil || len(got) != 0 {
		t.Fatalf("invalid payloads entered the notification queue: %v, %v", got, err)
	}
}
