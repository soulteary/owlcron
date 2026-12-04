package storage

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"testing/iotest"
)

func TestLegacyS3RangeDistinguishesNoDataAndUnsupportedEnvelopes(t *testing.T) {
	tests := []struct {
		name, envelope string
		want           error
		message        string
	}{
		{"empty historical log", `{"data":null,"revision":"fixture"}`, nil, ""},
		{"deleted log", `{"data":null,"deleted":true,"revision":"fixture"}`, ErrNotFound, ""},
		{"expired nonempty log", `{"data":"YWJj","expires":1,"revision":"fixture"}`, ErrNotFound, ""},
		{"unsupported field order", `{"revision":"fixture","data":"YWJj"}`, ErrUnsupported, ""},
		{"nonnormalized long envelope", `{"revision":"fixture","data":"` + strings.Repeat("YQAA", 1100) + `"}`, ErrUnsupported, ""},
		{"missing closing quote", `{"data":"` + strings.Repeat("a", 20), ErrUnsupported, ""},
		{"invalid metadata", `{"data":"YWJj","expires":"old"}`, nil, "legacy log metadata"},
		{"invalid base64 length", `{"data":"YWJ","revision":"fixture"}`, nil, "invalid legacy base64 length"},
		{"invalid base64 payload", `{"data":"????","revision":"fixture"}`, nil, "illegal base64 data"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store := legacyEnvelopeStorage(t, tt.envelope, nil)
			got, total, err := store.GetRange(t.Context(), "job_logs:fixture", 0, 16)
			switch {
			case tt.message != "":
				if err == nil || !strings.Contains(err.Error(), tt.message) {
					t.Fatalf("GetRange error = %v, want %q", err, tt.message)
				}
			case !errors.Is(err, tt.want):
				t.Fatalf("GetRange error = %v, want %v", err, tt.want)
			}
			if len(got) != 0 || total != 0 {
				t.Fatalf("unavailable range reported %q and total %d", got, total)
			}
		})
	}
}

func TestLegacyS3RangeDoesNotReturnPayloadAfterTransportError(t *testing.T) {
	readErr := errors.New("fixture body read interrupted")
	const envelope = `{"data":"YWJj","revision":"fixture"}`
	for _, target := range []string{"metadata", "payload"} {
		t.Run(target, func(t *testing.T) {
			store := legacyEnvelopeStorage(t, envelope, func(r *http.Response) {
				full := fmt.Sprintf("bytes=0-%d", len(envelope)-1)
				if (target == "metadata") == (r.Request.Header.Get("Range") == full) {
					r.Body = io.NopCloser(iotest.ErrReader(readErr))
				}
			})
			got, total, err := store.GetRange(t.Context(), "job_logs:fixture", 0, 1)
			if !errors.Is(err, readErr) || len(got) != 0 || total != 0 {
				t.Fatalf("interrupted %s yielded %q, %d, %v", target, got, total, err)
			}
		})
	}
}
