package engine

import (
	"encoding/json"
	"net/mail"
	"strings"
	"testing"
	"time"

	"github.com/soulteary/owlcron/storage"
	"github.com/soulteary/owlcron/types"
)

func TestEventErrorNoticesUseIndependentRecipientEnvelopes(t *testing.T) {
	e := jobTestEngine(t)
	e.config.BaseAppURL = "https://owlcron.example.test/service"
	m := e.jobManager.mailManager
	event := &types.Event{ID: "nightly", Title: "Nightly exports"}
	if err := m.SendEventErrorEmail(event, "backend is unavailable", ""); err != nil {
		t.Fatal(err)
	}
	if got, err := e.ListNotifications(t.Context(), "pending", 10); err != nil || len(got) != 0 {
		t.Fatalf("missing recipients queued work: %d, %v", len(got), err)
	}
	if err := m.SendEventErrorEmail(event, "backend is unavailable", "one@example.test, two@example.test, one@example.test"); err != nil {
		t.Fatal(err)
	}
	rows, err := e.ListNotifications(t.Context(), "pending", 10)
	if err != nil || len(rows) != 2 {
		t.Fatalf("expected two recipient deliveries, got %d, %v", len(rows), err)
	}
	recipients := map[string]bool{}
	messageIDs := map[string]bool{}
	for _, row := range rows {
		payload := decodeEventNotice(t, row)
		address, err := mail.ParseAddress(payload.To[0])
		if err != nil {
			t.Fatal(err)
		}
		recipients[address.Address] = true
		messageIDs[payload.MessageID] = true
	}
	if !recipients["one@example.test"] || !recipients["two@example.test"] || len(messageIDs) != 2 {
		t.Fatalf("recipient envelopes shared delivery identity: %v, %v", recipients, messageIDs)
	}
}

func decodeEventNotice(t *testing.T, row Notification) EmailPayload {
	t.Helper()
	var payload EmailPayload
	if err := json.Unmarshal(row.Payload, &payload); err != nil {
		t.Fatal(err)
	}
	if row.Kind != "email" || len(payload.To) != 1 || payload.Subject != "Event Error" || payload.MessageID == "" {
		t.Fatalf("invalid queued event notification: %+v", payload)
	}
	for _, part := range []string{"Nightly exports", "backend is unavailable", "https://owlcron.example.test/service/#Schedule?sub=edit_event&id=nightly"} {
		if !strings.Contains(payload.Body, part) {
			t.Fatalf("missing %q in event notice body", part)
		}
	}
	return payload
}

func TestNotificationAdmissionReportsInvalidRecipientsAndUnavailableQueue(t *testing.T) {
	e := jobTestEngine(t)
	m := e.jobManager.mailManager
	event := &types.Event{ID: "nightly", Title: "Nightly exports"}
	if err := m.SendEventErrorEmail(event, "job failed", "not-an-address"); err == nil || !strings.Contains(err.Error(), "invalid email address") {
		t.Fatalf("invalid recipient returned %v", err)
	}
	e.notifications = nil
	err := m.SendEventErrorEmail(event, "job failed", "first@example.test, second@example.test")
	if err == nil || strings.Count(err.Error(), "notification queue unavailable") != 2 {
		t.Fatalf("unavailable admission returned %v", err)
	}
}

func TestSMTPQuotaRejectsCorruptOrNonAtomicMetadata(t *testing.T) {
	e := jobTestEngine(t)
	m := e.jobManager.mailManager
	m.config.MaxPerDay = 1
	ctx := t.Context()
	today := time.Date(2026, time.December, 5, 0, 0, 0, 0, time.UTC)
	const key = "notification_email_daily_quota"
	if err := e.storage.Put(ctx, key, []byte("{")); err != nil {
		t.Fatal(err)
	}
	if err := m.reserveDailyAttempt(ctx, today); err == nil {
		t.Fatal("corrupt quota reopened the attempt budget")
	}
	if got, err := e.storage.Get(ctx, key); err != nil || string(got) != "{" {
		t.Fatalf("bad quota was overwritten: %q, %v", got, err)
	}
	e.storage = struct{ storage.Storage }{e.storage}
	if err := m.reserveDailyAttempt(ctx, today); err == nil || !strings.Contains(err.Error(), "requires atomic storage") {
		t.Fatalf("non-atomic storage accepted attempt reservation: %v", err)
	}
	m.engine = nil
	if err := m.reserveDailyAttempt(ctx, today); err == nil || !strings.Contains(err.Error(), "quota storage unavailable") {
		t.Fatalf("missing quota backend accepted attempt reservation: %v", err)
	}
}
