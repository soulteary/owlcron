package engine

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/soulteary/owlcron/storage"
	"github.com/soulteary/owlcron/types"
)

func TestCategoryCatalogLoadsCanonicalRecordsAndSkipsStaleIndexEntries(t *testing.T) {
	e := jobTestEngine(t)
	ctx := t.Context()
	entry := &types.Category{ID: "archive", Title: "Old title", Enabled: true}
	if err := e.SaveCategoryToStorage(entry); err != nil {
		t.Fatal(err)
	}
	if err := e.storage.Put(ctx, "categories:archive", []byte(`{"id":"archive","title":"Current title","enabled":false}`)); err != nil {
		t.Fatal(err)
	}
	if err := e.storage.ListPush(ctx, "categories", &types.Category{ID: "removed", Title: "Removed"}); err != nil {
		t.Fatal(err)
	}
	items, err := e.LoadCategoriesFromStorage()
	if err != nil || len(items) != 1 || items["archive"] == nil {
		t.Fatalf("categories = %+v, %v", items, err)
	}
	if cat := items["archive"]; cat.Title != "Current title" || cat.Enabled.Bool() {
		t.Fatalf("loaded stale category: %+v", cat)
	}
	if err := e.storage.Put(ctx, "categories:archive", []byte("{")); err != nil {
		t.Fatal(err)
	}
	if _, err := e.LoadCategoriesFromStorage(); err == nil {
		t.Fatal("catalog silently accepted malformed canonical category")
	}
}

func TestGroupCatalogLoadsCanonicalRecordsAndSkipsStaleIndexEntries(t *testing.T) {
	e := jobTestEngine(t)
	ctx := t.Context()
	if err := e.SaveServerGroupToStorage(&types.ServerGroup{ID: "workers", Regexp: "^old"}); err != nil {
		t.Fatal(err)
	}
	if err := e.storage.Put(ctx, "server_groups:workers", []byte(`{"id":"workers","regexp":"^current"}`)); err != nil {
		t.Fatal(err)
	}
	if err := e.storage.ListPush(ctx, "server_groups", &types.ServerGroup{ID: "removed"}); err != nil {
		t.Fatal(err)
	}
	groups, err := e.LoadServerGroupsFromStorage()
	if err != nil || len(groups) != 1 || groups["workers"] == nil {
		t.Fatalf("groups = %+v, %v", groups, err)
	}
	if groups["workers"].Regexp != "^current" {
		t.Fatalf("loaded stale group: %+v", groups["workers"])
	}
	if err := e.storage.Put(ctx, "server_groups:workers", []byte("{")); err != nil {
		t.Fatal(err)
	}
	if _, err := e.LoadServerGroupsFromStorage(); err == nil {
		t.Fatal("catalog silently accepted malformed canonical server group")
	}
}

func TestPluginCatalogDeleteRemovesOnlyTheRequestedRecordAndIndex(t *testing.T) {
	e := jobTestEngine(t)
	jm := e.GetJobManager()
	for _, id := range []string{"removed", "retained"} {
		if err := jm.SavePluginToStorage(&types.Plugin{ID: id, Title: id, Enabled: true}); err != nil {
			t.Fatal(err)
		}
	}
	if err := jm.DeletePluginFromStorage("removed"); err != nil {
		t.Fatal(err)
	}
	if _, err := jm.GetPluginFromStorage("removed"); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("removed plugin remained readable: %v", err)
	}
	retained, err := jm.GetPluginFromStorage("retained")
	if err != nil || retained.Title != "retained" {
		t.Fatalf("remaining plugin = %+v, %v", retained, err)
	}
	records, err := e.storage.ListGet(t.Context(), "plugins", 0, 0)
	if err != nil || len(records) != 1 || storageItemID(records[0]) != "retained" {
		t.Fatalf("plugin index = %+v, %v", records, err)
	}
}

type catalogBackendFailure struct {
	storage.Storage
	recordKey string
	listKey   string
	err       error
}

func (s catalogBackendFailure) Get(ctx context.Context, key string) ([]byte, error) {
	if key == s.recordKey {
		return nil, s.err
	}
	return s.Storage.Get(ctx, key)
}

func (s catalogBackendFailure) Put(ctx context.Context, key string, value []byte) error {
	if key == s.recordKey {
		return s.err
	}
	return s.Storage.Put(ctx, key, value)
}

func (s catalogBackendFailure) Delete(ctx context.Context, key string) error {
	if key == s.recordKey {
		return s.err
	}
	return s.Storage.Delete(ctx, key)
}

func (s catalogBackendFailure) ListGet(ctx context.Context, key string, offset, limit int) ([]interface{}, error) {
	if key == s.listKey {
		return nil, s.err
	}
	return s.Storage.ListGet(ctx, key, offset, limit)
}

func (s catalogBackendFailure) Update(ctx context.Context, key string, update func([]byte) ([]byte, error)) error {
	if key == s.listKey {
		return s.err
	}
	return s.Storage.(storage.AtomicStorage).Update(ctx, key, update)
}

func TestCatalogOperationsPropagateReadWriteAndIndexFailures(t *testing.T) {
	e := jobTestEngine(t)
	base := e.storage
	failed := errors.New("catalog store offline")
	group := &types.ServerGroup{ID: "workers", Title: "Workers"}
	category := &types.Category{ID: "archive", Title: "Archive"}
	if err := e.SaveCategoryToStorage(category); err != nil {
		t.Fatal(err)
	}
	if err := e.SaveServerGroupToStorage(group); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, key string
		root      bool
		run       func() error
	}{
		{"load categories", "categories", false, func() error { _, err := e.LoadCategoriesFromStorage(); return err }},
		{"load category record", "categories:archive", true, func() error { _, err := e.LoadCategoriesFromStorage(); return err }},
		{"save category record", "categories:archive", true, func() error { return e.SaveCategoryToStorage(category) }},
		{"save category index", "categories", false, func() error { return e.SaveCategoryToStorage(category) }},
		{"load groups", "server_groups", false, func() error { _, err := e.LoadServerGroupsFromStorage(); return err }},
		{"load group record", "server_groups:workers", true, func() error { _, err := e.LoadServerGroupsFromStorage(); return err }},
		{"save group record", "server_groups:workers", true, func() error { return e.SaveServerGroupToStorage(group) }},
		{"save group index", "server_groups", false, func() error { return e.SaveServerGroupToStorage(group) }},
		{"delete plugin record", "plugins:subject", true, func() error { return e.jobManager.DeletePluginFromStorage("subject") }},
		{"delete plugin index", "plugins", false, func() error { return e.jobManager.DeletePluginFromStorage("subject") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := catalogBackendFailure{Storage: base, err: failed}
			if tc.root {
				store.recordKey = tc.key
			} else {
				store.listKey = tc.key
			}
			e.storage = store
			t.Cleanup(func() { e.storage = base })
			if err := tc.run(); !errors.Is(err, failed) {
				t.Fatalf("%s error = %v", tc.name, err)
			}
		})
	}
}

func TestCatalogStorageValidationRejectsMalformedLists(t *testing.T) {
	e := jobTestEngine(t)
	for _, name := range []string{"categories", "server_groups"} {
		if err := e.storage.Put(t.Context(), name, []byte(`["unexpected list entry"]`)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := e.LoadCategoriesFromStorage(); err == nil || !strings.Contains(err.Error(), "unmarshal") {
		t.Fatalf("invalid categories = %v", err)
	}
	if _, err := e.LoadServerGroupsFromStorage(); err == nil || !strings.Contains(err.Error(), "unmarshal") {
		t.Fatalf("invalid groups = %v", err)
	}
}
