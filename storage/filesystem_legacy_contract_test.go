package storage

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestFilesystemDefaultRootAndExistingNonDirectory(t *testing.T) {
	root := t.TempDir()
	t.Chdir(root)
	store, err := NewFilesystemStorage(&StorageConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.PutStream(t.Context(), "logs/fixture", []byte("persisted")); err != nil {
		t.Fatal(err)
	}
	if data, err := os.ReadFile(filepath.Join(root, "data", "logs", "fixture.json")); err != nil || string(data) != "persisted" {
		t.Fatalf("default metadata root wrote %q, %v", data, err)
	}
	if data, err := store.GetStream(t.Context(), "logs/fixture"); err != nil || string(data) != "persisted" {
		t.Fatalf("stream reopen got %q, %v", data, err)
	}
	other := filepath.Join(root, "already-a-file")
	if err := os.WriteFile(other, []byte("unchanged"), 0600); err != nil {
		t.Fatal(err)
	}
	if got, err := NewFilesystemStorage(&StorageConfig{BaseDir: other}); err == nil || got != nil {
		t.Fatalf("regular file opened as filesystem storage: %v, %v", got, err)
	}
	if got, err := os.ReadFile(other); err != nil || string(got) != "unchanged" {
		t.Fatalf("failed backend initialization modified the file: %v", err)
	}
}

func TestFilesystemLegacyListFileRemainsCanonicalThroughUpdates(t *testing.T) {
	store := newTransactionFixture(t)
	ctx := t.Context()
	const key = "queue/work"
	file := filepath.Join(store.baseDir, "queue", "work.list")
	if err := os.MkdirAll(filepath.Dir(file), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(file, []byte(`["first","second"]`), 0600); err != nil {
		t.Fatal(err)
	}
	if keys, err := store.ListKeysPrefix(ctx, "queue/"); err != nil || !slices.Equal(keys, []string{key}) {
		t.Fatalf("legacy list not identified: %v, %v", keys, err)
	}
	if err := store.ListUnshift(ctx, key, "inserted"); err != nil {
		t.Fatal(err)
	}
	if got, err := store.ListPop(ctx, key); err != nil || got != "second" {
		t.Fatalf("pop from legacy list = %v, %v", got, err)
	}
	page, err := store.ListGet(ctx, key, -3, 1)
	if err != nil || !slices.Equal(page, []any{"inserted"}) {
		t.Fatalf("first legacy page = %v, %v", page, err)
	}
	page, err = store.ListGet(ctx, key, 12, 1)
	if err != nil || len(page) != 0 {
		t.Fatalf("page after legacy list end = %v, %v", page, err)
	}
	if data, err := os.ReadFile(file); err != nil || string(data) != `["inserted","first"]` {
		t.Fatalf("storage did not keep the legacy list file current: %q, %v", data, err)
	}
	if _, err := os.Stat(filepath.Join(store.baseDir, "queue", "work.json")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("updates duplicated the legacy list: %v", err)
	}
}

func TestFilesystemCorruptExpiryStopsReadsAndListUpdates(t *testing.T) {
	store := newTransactionFixture(t)
	ctx := t.Context()
	const key = "events:affected"
	const record = `["saved"]`
	if err := store.Put(ctx, key, []byte(record)); err != nil {
		t.Fatal(err)
	}
	if err := store.Put(ctx, "_expire/"+key, []byte("unreadable expiry")); err != nil {
		t.Fatal(err)
	}
	for _, check := range []func(context.Context) error{
		func(ctx context.Context) error { _, err := store.Get(ctx, key); return err },
		func(ctx context.Context) error { _, err := store.ListGetInfo(ctx, key); return err },
		func(ctx context.Context) error { _, err := store.ListPop(ctx, key); return err },
		func(ctx context.Context) error { _, err := store.ListKeysPrefix(ctx, "events:"); return err },
	} {
		if err := check(ctx); err == nil || !strings.Contains(err.Error(), "invalid expiry metadata") {
			t.Fatalf("operation treated damaged expiry as absent: %v", err)
		}
	}
	if data, err := os.ReadFile(filepath.Join(store.baseDir, key+".json")); err != nil || string(data) != record {
		t.Fatalf("failed operation changed existing metadata: %q, %v", data, err)
	}
}
