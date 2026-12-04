package blob

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestS3RejectsInventoryOutsideItsRequestedRange(t *testing.T) {
	for _, tc := range []struct {
		name string
		rows string
	}{
		{"different prefix", inventoryFixtureEntry("data/unrelated/file", 5)},
		{"descending keys", inventoryFixtureEntry("data/jobs/z", 5) + inventoryFixtureEntry("data/jobs/a", 5)},
		{"negative size", inventoryFixtureEntry("data/jobs/file", -1)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s3, _ := newTestS3(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Query().Get("prefix") != "data/jobs/" {
					t.Errorf("inventory request = %s", r.URL)
				}
				w.Header().Set("Content-Type", "application/xml")
				_, _ = io.WriteString(w, "<ListBucketResult><Name>bucket</Name><IsTruncated>false</IsTruncated>"+tc.rows+"</ListBucketResult>")
			}))
			if page, err := s3.Scan(t.Context(), "jobs/", "", 5); !errors.Is(err, ErrIntegrity) || len(page.Objects) != 0 {
				t.Fatalf("inventory = %+v, %v, want an integrity error", page, err)
			}
		})
	}
}

func inventoryFixtureEntry(key string, size int) string {
	return fmt.Sprintf("<Contents><Key>%s</Key><LastModified>2026-01-01T00:00:00Z</LastModified><ETag>opaque</ETag><Size>%d</Size></Contents>", key, size)
}

func TestS3RejectsOversizedObjectMetadataForGetAndHead(t *testing.T) {
	s3, _ := newTestS3(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("ETag", `"test"`)
		w.Header().Set("Content-Length", strconv.FormatInt(MaxObjectSize+1, 10))
		w.Header().Set("Last-Modified", time.Now().UTC().Format(http.TimeFormat))
	}))
	if reader, err := s3.Open(t.Context(), "log"); !errors.Is(err, ErrIntegrity) {
		if reader != nil {
			_ = reader.Close()
		}
		t.Fatalf("read oversized object = %v", err)
	}
	if _, err := s3.Stat(t.Context(), "log"); !errors.Is(err, ErrIntegrity) {
		t.Fatalf("stat oversized object = %v", err)
	}
}

func TestS3DoesNotSendRequestsForUnusableKeysOrContexts(t *testing.T) {
	s3, _ := newTestS3(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("unexpected request for unusable input: %s %s", r.Method, r.URL)
		w.WriteHeader(http.StatusBadRequest)
	}))
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	for _, tc := range []struct {
		ctx  context.Context
		key  string
		want error
	}{
		{ctx, "valid", context.Canceled},
		{t.Context(), "", ErrInvalidConfig},
	} {
		assertLocalS3OperationErrors(t, s3, tc.ctx, tc.key, tc.want)
	}
	for _, cursor := range []string{"bad cursor", strings.Repeat("A", 4097)} {
		if _, err := s3.Scan(t.Context(), "jobs/", cursor, 5); !errors.Is(err, ErrInvalidCursor) {
			t.Fatalf("invalid cursor length %d: %v", len(cursor), err)
		}
	}
}

func assertLocalS3OperationErrors(t *testing.T, s3 *S3, ctx context.Context, key string, want error) {
	t.Helper()
	reader, err := s3.Open(ctx, key)
	if reader != nil {
		_ = reader.Close()
	}
	if !errors.Is(err, want) {
		t.Fatalf("open error = %v, want %v", err, want)
	}
	if _, err := s3.Stat(ctx, key); !errors.Is(err, want) {
		t.Fatalf("stat error = %v, want %v", err, want)
	}
	if err := s3.Delete(ctx, key); !errors.Is(err, want) {
		t.Fatalf("delete error = %v, want %v", err, want)
	}
}
