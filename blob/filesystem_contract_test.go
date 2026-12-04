package blob

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

func TestFilesystemInventoryEvictsOnlyItsOldestCursor(t *testing.T) {
	fs := newTestFilesystem(t)
	for _, key := range []string{"jobs/one", "jobs/two"} {
		content := []byte(key)
		if err := fs.Put(t.Context(), writeSpec(key, content), bytes.NewReader(content)); err != nil {
			t.Fatal(err)
		}
	}
	var pages []Page
	firstScan := time.Now().Add(-time.Minute)
	for index := 0; index <= maxFilesystemScans; index++ {
		page, err := fs.Scan(t.Context(), "jobs/", "", 1)
		if err != nil || len(page.Objects) != 1 || page.NextCursor == "" {
			t.Fatalf("page %d = %+v, %v", index, page, err)
		}
		pages = append(pages, page)
		fs.scans[page.NextCursor].touched = firstScan.Add(time.Duration(index) * time.Second)
	}
	if _, err := fs.Scan(t.Context(), "jobs/", pages[0].NextCursor, 1); !errors.Is(err, ErrInvalidCursor) {
		t.Fatalf("oldest cursor is still usable: %v", err)
	}
	for _, first := range pages[1:] {
		next, err := fs.Scan(t.Context(), "jobs/", first.NextCursor, 1)
		if err != nil || len(next.Objects) != 1 || next.Objects[0].Key == first.Objects[0].Key {
			t.Fatalf("resuming a newer cursor = %+v after %+v (%v)", next, first, err)
		}
	}
}

func TestFilesystemCanceledReadsAndDeletesPreserveTheStoredBlob(t *testing.T) {
	fs := newTestFilesystem(t)
	data := []byte("saved log")
	spec := writeSpec("jobs/kept", data)
	if err := fs.Put(t.Context(), spec, bytes.NewReader(data)); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	reader, err := fs.Open(ctx, spec.Key)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	cancel()
	if n, err := reader.Read(make([]byte, len(data))); n != 0 || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled read = %d, %v", n, err)
	}
	if err := fs.Delete(ctx, spec.Key); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled delete = %v", err)
	}
	if _, err := fs.Scan(ctx, "jobs/", "", 1); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled scan = %v", err)
	}
	info, err := fs.Stat(t.Context(), spec.Key)
	if err != nil || info.Size != int64(len(data)) {
		t.Fatalf("canceled operation changed file: %+v (%v)", info, err)
	}
}

func TestFilesystemInventoryTreatsMissingPrefixAsEmpty(t *testing.T) {
	fs := newTestFilesystem(t)
	page, err := fs.Scan(t.Context(), "missing/", "", 1)
	if err != nil || len(page.Objects) != 0 || page.NextCursor != "" {
		t.Fatalf("missing prefix = %+v, %v", page, err)
	}
	overdepth := strings.Repeat("folder/", maxKeyDepth+1)
	if _, err := fs.Scan(t.Context(), overdepth, "", 1); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("over-depth prefix error = %v", err)
	}
}
