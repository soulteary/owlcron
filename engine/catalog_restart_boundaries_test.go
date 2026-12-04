package engine

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/soulteary/owlcron/storage"
	"github.com/soulteary/owlcron/types"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

func TestPluginCatalogLoadReportsMalformedEntriesWithoutLosingValidPlugins(t *testing.T) {
	e := jobTestEngine(t)
	jm := e.GetJobManager()
	core, logs := observer.New(zap.DebugLevel)
	jm.logger = zap.New(core)
	plugin := &types.Plugin{ID: "metrics", Title: "Metrics", Enabled: true}
	if err := jm.SavePluginToStorage(plugin); err != nil {
		t.Fatal(err)
	}
	if err := e.storage.ListPush(t.Context(), "plugins", "invalid legacy entry"); err != nil {
		t.Fatal(err)
	}
	if err := jm.LoadPluginsFromStorage(); err != nil {
		t.Fatal(err)
	}
	warnings := logs.FilterMessage("Failed to unmarshal plugin").All()
	loaded := logs.FilterMessage("Loaded plugin from storage").All()
	if len(warnings) != 1 || len(loaded) != 1 || loaded[0].ContextMap()["plugin_id"] != plugin.ID {
		t.Fatalf("plugin catalog load reported %v warnings, %v loaded entries", warnings, loaded)
	}
	stored, err := jm.GetPluginFromStorage(plugin.ID)
	if err != nil || stored.Title != plugin.Title || !stored.Enabled.Bool() {
		t.Fatalf("catalog check changed valid plugin: %+v, %v", stored, err)
	}
	base := e.storage
	e.storage = catalogBackendFailure{Storage: base, listKey: "plugins", err: storage.ErrUnsupported}
	if err := jm.LoadPluginsFromStorage(); !errors.Is(err, storage.ErrUnsupported) {
		t.Fatalf("plugin inventory failure was hidden: %v", err)
	}
}

func TestPluginCatalogFailedCanonicalWriteRetainsExistingRecord(t *testing.T) {
	e := jobTestEngine(t)
	jm := e.GetJobManager()
	base := e.storage
	original := &types.Plugin{ID: "metrics", Title: "Original"}
	if err := jm.SavePluginToStorage(original); err != nil {
		t.Fatal(err)
	}
	e.storage = catalogBackendFailure{Storage: base, recordKey: "plugins:metrics", err: storage.ErrUnsupported}
	if err := jm.SavePluginToStorage(&types.Plugin{ID: original.ID, Title: "Changed"}); !errors.Is(err, storage.ErrUnsupported) {
		t.Fatalf("failed canonical write reported %v", err)
	}
	e.storage = base
	got, err := jm.GetPluginFromStorage(original.ID)
	if err != nil || got.Title != original.Title {
		t.Fatalf("failed update replaced original plugin: %+v, %v", got, err)
	}
}

func TestPluginCatalogIndexWriteCanRetryWithoutDuplicatingAnEntry(t *testing.T) {
	e := jobTestEngine(t)
	jm := e.GetJobManager()
	ctx := t.Context()
	base := e.storage
	original := &types.Plugin{ID: "metrics", Title: "Original"}
	if err := jm.SavePluginToStorage(original); err != nil {
		t.Fatal(err)
	}
	e.storage = catalogBackendFailure{Storage: base, listKey: "plugins", err: storage.ErrUnsupported}
	candidate := &types.Plugin{ID: "reporting", Title: "Reporting"}
	if err := jm.SavePluginToStorage(candidate); !errors.Is(err, storage.ErrUnsupported) {
		t.Fatalf("failed inventory write reported %v", err)
	}
	items, err := base.ListGet(ctx, "plugins", 0, 0)
	if err != nil || len(items) != 1 || storageItemID(items[0]) != original.ID {
		t.Fatalf("failed inventory write altered plugin list: %+v, %v", items, err)
	}
	e.storage = base
	if err := jm.SavePluginToStorage(candidate); err != nil {
		t.Fatal(err)
	}
	items, err = base.ListGet(ctx, "plugins", 0, 0)
	if err != nil || len(items) != 2 || storageItemID(items[1]) != candidate.ID {
		t.Fatalf("plugin write retry did not add one index entry: %+v, %v", items, err)
	}
	if err := base.Put(ctx, "plugins:reporting", []byte(`{"id":true}`)); err != nil {
		t.Fatal(err)
	}
	if got, err := jm.GetPluginFromStorage(candidate.ID); err == nil || got != nil {
		t.Fatalf("malformed canonical plugin was returned: %+v, %v", got, err)
	}
}

type disappearingEventInventory struct {
	*storage.FilesystemStorage
}

func (s disappearingEventInventory) ListKeysPrefix(ctx context.Context, prefix string) ([]string, error) {
	keys, err := s.FilesystemStorage.ListKeysPrefix(ctx, prefix)
	if err != nil {
		return nil, err
	}
	return append(keys, "unrelated:record", "events:deleted"), nil
}

func TestEventCatalogIndexRepairSkipsNonEventAndDisappearingRecords(t *testing.T) {
	e := jobTestEngine(t)
	ctx := t.Context()
	base := e.storage.(*storage.FilesystemStorage)
	e.storage = disappearingEventInventory{base}
	if err := base.Put(ctx, "unrelated:record", []byte(`{"id":"unrelated"}`)); err != nil {
		t.Fatal(err)
	}
	if err := base.Put(ctx, "events:recoverable", []byte(`{"id":"recoverable","title":"Recoverable"}`)); err != nil {
		t.Fatal(err)
	}
	if err := e.scheduler.LoadEventsFromStorage(); err != nil {
		t.Fatal(err)
	}
	events, err := base.ListGet(ctx, "events", 0, 0)
	if err != nil || len(events) != 1 || storageItemID(events[0]) != "recoverable" {
		t.Fatalf("repaired event index contains the wrong records: %+v, %v", events, err)
	}
	if event, ok := e.scheduler.GetEvent("recoverable"); !ok || event.Title != "Recoverable" {
		t.Fatalf("repaired event was not published: %+v, %t", event, ok)
	}
	if _, err := base.Get(ctx, "events:deleted"); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("event repair resurrected a missing record: %v", err)
	}
}

func TestEventCatalogPersistenceErrorsPreserveReadableCanonicalData(t *testing.T) {
	e := jobTestEngine(t)
	event := &types.Event{ID: "retained", Title: "Retained"}
	if err := e.scheduler.CreateEvent(event); err != nil {
		t.Fatal(err)
	}
	base := e.storage
	for _, tc := range []struct {
		name   string
		record string
		run    func() error
	}{
		{"save", "events:retained", func() error { return e.scheduler.SaveEventToStorage(&types.Event{ID: event.ID, Title: "Changed"}) }},
		{"delete", "events:retained", func() error { return e.scheduler.DeleteEventFromStorage(event.ID) }},
		{"create", "events:blocked", func() error { return e.scheduler.CreateEvent(&types.Event{ID: "blocked"}) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e.storage = catalogBackendFailure{Storage: base, recordKey: tc.record, err: storage.ErrUnsupported}
			t.Cleanup(func() { e.storage = base })
			if err := tc.run(); !errors.Is(err, storage.ErrUnsupported) {
				t.Fatalf("catalog failure got %v", err)
			}
			if raw, err := base.Get(t.Context(), "events:"+event.ID); err != nil || !strings.Contains(string(raw), "Retained") {
				t.Fatalf("catalog failure removed or changed original event: %q, %v", raw, err)
			}
			if _, err := base.Get(t.Context(), "events:blocked"); !errors.Is(err, storage.ErrNotFound) {
				t.Fatalf("failed create left canonical event behind: %v", err)
			}
		})
	}
}
