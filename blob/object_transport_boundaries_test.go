package blob

import (
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestS3InventoryEnforcesResponseBodyBudget(t *testing.T) {
	s3, _ := newTestS3(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/xml")
		_, _ = io.WriteString(w, "<ListBucketResult>")
		block := strings.Repeat(" ", 64<<10)
		for range 129 {
			if _, err := io.WriteString(w, block); err != nil {
				return
			}
		}
		_, _ = io.WriteString(w, inventoryFixtureEntry("data/jobs/after-budget", 5)+"</ListBucketResult>")
	}))
	page, err := s3.Scan(t.Context(), "jobs/", "", 5)
	if !errors.Is(err, ErrIntegrity) || len(page.Objects) != 0 || page.NextCursor != "" {
		t.Fatalf("oversized inventory returned %+v, %v", page, err)
	}
}

func TestS3InventoryRejectsInvalidKeysAndPrefixes(t *testing.T) {
	s3, _ := newTestS3(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("prefix") != "data/jobs/" {
			t.Errorf("unexpected inventory request: %s", r.URL)
		}
		w.Header().Set("Content-Type", "application/xml")
		_, _ = io.WriteString(w, "<ListBucketResult>"+inventoryFixtureEntry("data/jobs//invalid", 5)+"</ListBucketResult>")
	}))
	if _, err := s3.Scan(t.Context(), "jobs//", "", 3); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("invalid inventory prefix returned %v", err)
	}
	page, err := s3.Scan(t.Context(), "jobs/", "", 3)
	if !errors.Is(err, ErrIntegrity) || len(page.Objects) != 0 {
		t.Fatalf("invalid inventory key returned %+v, %v", page, err)
	}
}

func TestS3HeadAndDeleteDistinguishMissingObjectFromStorageFailure(t *testing.T) {
	s3, _ := newTestS3(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/xml")
		if strings.HasSuffix(r.URL.Path, "/absent") {
			w.WriteHeader(http.StatusNotFound)
			_, _ = io.WriteString(w, "<Error><Code>NoSuchKey</Code></Error>")
			return
		}
		w.WriteHeader(http.StatusForbidden)
		_, _ = io.WriteString(w, "<Error><Code>AccessDenied</Code></Error>")
	}))
	if _, err := s3.Stat(t.Context(), "absent"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing head error = %v", err)
	}
	if err := s3.Delete(t.Context(), "absent"); err != nil {
		t.Fatalf("idempotent deletion returned %v", err)
	}
	if _, err := s3.Stat(t.Context(), "unavailable"); !errors.Is(err, ErrPermission) {
		t.Fatalf("unavailable head returned %v", err)
	}
	if err := s3.Delete(t.Context(), "unavailable"); !errors.Is(err, ErrPermission) {
		t.Fatalf("deletion hid backend permission failure: %v", err)
	}
}

func TestFilesystemWillNotReplaceADirectoryAtObjectKey(t *testing.T) {
	dir := t.TempDir()
	fs, err := NewFilesystem(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = fs.Close() })
	existing := filepath.Join(dir, "already-present")
	if err := os.Mkdir(existing, 0700); err != nil {
		t.Fatal(err)
	}
	marker := filepath.Join(existing, "saved")
	if err := os.WriteFile(marker, []byte("retained"), 0600); err != nil {
		t.Fatal(err)
	}
	key := filepath.Base(existing)
	if err := fs.Put(t.Context(), writeSpec(key, []byte("new")), strings.NewReader("new")); !errors.Is(err, ErrIntegrity) {
		t.Fatalf("file publication replaced an existing directory: %v", err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 1 || entries[0].Name() != key || !entries[0].IsDir() {
		t.Fatalf("rejected upload left an unpublished file: %v, %v", entries, err)
	}
	if value, err := os.ReadFile(marker); err != nil || string(value) != "retained" {
		t.Fatalf("rejected upload changed existing data: %q, %v", value, err)
	}
}
