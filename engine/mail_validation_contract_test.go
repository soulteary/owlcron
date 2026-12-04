package engine

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestEmailPreparationRejectsInvalidSendersAndRenderingFailures(t *testing.T) {
	tests := []struct {
		name, from, template, want string
	}{
		{"unqualified sender", "invalid", "body", "invalid email address"},
		{"multiple senders", "one@example.test, two@example.test", "body", "sender must be one address"},
		{"invalid template", "sender@example.test", "{{.Value", "unclosed action"},
		{"template evaluation fails", "sender@example.test", "{{.Value.Field}}", "can't evaluate field"},
		{"rendered body too large", "sender@example.test", "{{.Value}}", "body exceeds 1 MiB"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mm := &MailManager{config: &MailConfig{From: tt.from}}
			got, err := mm.prepareEmail("recipient@example.test", "Fixture", tt.template, map[string]any{"Value": strings.Repeat("a", (1<<20)+1)})
			if err == nil || !strings.Contains(err.Error(), tt.want) || got.From != "" || len(got.To) != 0 || got.Body != "" {
				t.Fatalf("invalid prepared message has sender %q, %d recipients and %d body bytes, error %v", got.From, len(got.To), len(got.Body), err)
			}
		})
	}
}

func TestEmailDeliveryRevalidatesPersistedEnvelopeAndSettings(t *testing.T) {
	for _, tt := range []struct {
		name, want string
		edit       func(*MailConfig, *EmailPayload)
	}{
		{"invalid sender", "invalid email address", func(_ *MailConfig, p *EmailPayload) { p.From = "invalid" }},
		{"ambiguous sender", "sender must be one address", func(_ *MailConfig, p *EmailPayload) { p.From = "one@example.test, two@example.test" }},
		{"invalid recipient", "invalid email address", func(_ *MailConfig, p *EmailPayload) { p.To = []string{"invalid"} }},
		{"invalid message identifier", "email header contains a newline", func(_ *MailConfig, p *EmailPayload) { p.MessageID = "message\ncontinuation" }},
		{"unsupported TLS mode", "invalid SMTP TLS mode", func(c *MailConfig, _ *EmailPayload) { c.TLSMode = "unsupported" }},
		{"partial credentials", "must both be configured", func(c *MailConfig, _ *EmailPayload) { c.Username = "fixture" }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			manager := &MailManager{config: &MailConfig{SMTPHostname: "127.0.0.1"}}
			payload := replyTestEmail()
			tt.edit(manager.config, &payload)
			err := manager.deliverEmail(t.Context(), payload)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("unsafe persisted delivery returned %v, want %q", err, tt.want)
			}
		})
	}
}

func TestEmailDeliveryRefusesUnavailableTrustStoreOrCanceledDial(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "missing.pem")
	invalid := filepath.Join(t.TempDir(), "invalid.pem")
	if err := os.WriteFile(invalid, []byte("invalid local fixture"), 0600); err != nil {
		t.Fatal(err)
	}
	for _, tt := range []struct{ file, want string }{{missing, "read SMTP CA"}, {invalid, "CA file contains no certificates"}} {
		manager := &MailManager{config: &MailConfig{SMTPHostname: "127.0.0.1", TLSCAFile: tt.file}}
		if err := manager.deliverEmail(t.Context(), replyTestEmail()); err == nil || !strings.Contains(err.Error(), tt.want) {
			t.Fatalf("bad trust store returned %v, want %q", err, tt.want)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	manager := &MailManager{config: &MailConfig{SMTPHostname: "127.0.0.1", SMTPPort: 25}}
	err := manager.deliverEmail(ctx, replyTestEmail())
	if !errors.Is(err, context.Canceled) || !strings.Contains(err.Error(), "SMTP connect") {
		t.Fatalf("canceled delivery returned %v", err)
	}
}
