package storage

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func TestLegacyFilesystemInventoryIncludesListRecordsButOmitsWorkingFiles(t *testing.T) {
	ctx := t.Context()
	store := newTransactionFixture(t)
	for key, content := range map[string]string{
		"jobs":               `[{"id":"one"}]`,
		".scratch/gone.json": `{"transient":true}`,
		"workspace.txt":      "unrelated file",
	} {
		filename := key
		if key == "jobs" {
			filename += ".list"
		}
		path := filepath.Join(store.baseDir, filename)
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(content), 0600); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.Put(ctx, "jobs:one", []byte("{}")); err != nil {
		t.Fatal(err)
	}
	keys, err := store.ListKeys(ctx)
	if err != nil || !reflect.DeepEqual(keys, []string{"jobs", "jobs:one"}) {
		t.Fatalf("unexpected inventory: %v, %v", keys, err)
	}
	archive, err := Export(ctx, store)
	if err != nil || len(archive.Records) != 2 || string(archive.Records["jobs"].Data) != `[{"id":"one"}]` {
		t.Fatalf("archive omitted its legacy list or included working files: %+v, %v", archive, err)
	}
}

func TestFilesystemSplitInventoryReportsUnreachableAndDeepDirectories(t *testing.T) {
	stop := func(string) error {
		t.Fatal("directory failure cannot publish records")
		return nil
	}
	t.Run("canceled before enumeration", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if err := walkBackupKeys(ctx, newTransactionFixture(t), stop); !errors.Is(err, context.Canceled) {
			t.Fatalf("expected inventory cancellation: %v", err)
		}
	})
	t.Run("metadata volume no longer present", func(t *testing.T) {
		store := newTransactionFixture(t)
		if err := os.RemoveAll(store.baseDir); err != nil {
			t.Fatal(err)
		}
		if err := walkBackupKeys(t.Context(), store, stop); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("missing metadata root reported an empty backup: %v", err)
		}
	})
	t.Run("depth beyond format limit", func(t *testing.T) {
		store := newTransactionFixture(t)
		path := filepath.Join(store.baseDir, strings.Repeat("nested/", 70))
		if err := os.MkdirAll(path, 0700); err != nil {
			t.Fatal(err)
		}
		if err := walkBackupKeys(t.Context(), store, stop); err == nil || !strings.Contains(err.Error(), "metadata directory nesting exceeds limit") {
			t.Fatalf("nested metadata exceeded the format bound: %v", err)
		}
	})
}

func TestFilesystemLegacyRangeRefusesCorruptOrOversizedExpiryRecord(t *testing.T) {
	ctx := t.Context()
	for _, tc := range []struct{ metadata, want string }{
		{"not a timestamp", "invalid expiry metadata"},
		{strings.Repeat("0", 129), "expiry metadata too large"},
	} {
		t.Run(tc.want, func(t *testing.T) {
			store := newTransactionFixture(t)
			const key = "job_logs:entry"
			if err := store.PutStream(ctx, key, []byte("archived bytes")); err != nil {
				t.Fatal(err)
			}
			if err := store.Put(ctx, "_expire/"+key, []byte(tc.metadata)); err != nil {
				t.Fatal(err)
			}
			got, total, err := store.GetRange(ctx, key, 0, 100)
			if len(got) != 0 || total != 0 || err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("corrupt expiry produced readable log: %q, %d, %v", got, total, err)
			}
		})
	}
}
