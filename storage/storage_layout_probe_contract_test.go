package storage

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/soulteary/owlcron/blob"
)

type layoutProbeFaultStore struct {
	blob.Store
	stage string
	err   error
}

func (s layoutProbeFaultStore) Put(ctx context.Context, w blob.Write, r io.Reader) error {
	if s.stage == "put" {
		return s.err
	}
	return s.Store.Put(ctx, w, r)
}

func (s layoutProbeFaultStore) Stat(ctx context.Context, key string) (blob.Info, error) {
	if s.stage == "stat" {
		return blob.Info{}, s.err
	}
	info, err := s.Store.Stat(ctx, key)
	if s.stage == "length" {
		info.Size++
	}
	return info, err
}

func (s layoutProbeFaultStore) Open(ctx context.Context, key string) (io.ReadCloser, error) {
	if s.stage == "open" {
		return nil, s.err
	}
	if s.stage == "content" {
		return io.NopCloser(strings.NewReader("wrong content")), nil
	}
	if s.stage == "read" || s.stage == "close" {
		return layoutProbeFaultReader{s.stage, s.err}, nil
	}
	return s.Store.Open(ctx, key)
}

func (s layoutProbeFaultStore) Delete(ctx context.Context, key string) error {
	if s.stage == "delete" {
		return s.err
	}
	return s.Store.Delete(ctx, key)
}

type layoutProbeFaultReader struct {
	stage string
	err   error
}

func (r layoutProbeFaultReader) Read([]byte) (int, error) {
	if r.stage == "read" {
		return 0, r.err
	}
	return 0, io.EOF
}

func (r layoutProbeFaultReader) Close() error {
	if r.stage == "close" {
		return r.err
	}
	return nil
}

func TestStorageLayoutLeavesFailedProbesResumable(t *testing.T) {
	fault := errors.New("probe operation failed")
	for _, stage := range []string{"put", "stat", "length", "open", "read", "close", "content", "delete"} {
		t.Run(stage, func(t *testing.T) {
			ctx := t.Context()
			meta, registry, _ := layoutFixture(t)
			store := registry.stores["logs"]
			registry.stores["logs"] = layoutProbeFaultStore{store, stage, fault}
			want := fault
			if stage == "length" || stage == "content" {
				want = blob.ErrIntegrity
			}
			pending, err := InitializeStorageLayout(ctx, meta, registry, "ready")
			if !errors.Is(err, want) || !strings.Contains(err.Error(), "probe blob store logs") {
				t.Fatalf("probe error: %v, want %v", err, want)
			}
			stored, err := LoadStorageLayout(ctx, meta)
			if err != nil || stored.Phase != "initializing" || stored.TargetPhase != "ready" || stored.NamespaceID != pending.NamespaceID {
				t.Fatalf("failed probe published an unusable layout: %+v, %v", stored, err)
			}
			registry.stores["logs"] = store
			ready, err := InitializeStorageLayout(ctx, meta, registry, "ready")
			if err != nil || ready.Phase != "ready" || ready.NamespaceID != pending.NamespaceID {
				t.Fatalf("retry changed the reserved namespace or failed: %+v, %v", ready, err)
			}
		})
	}
}

func TestStorageLayoutConfirmsBindingWithAllProbeStores(t *testing.T) {
	ctx := t.Context()
	meta, registry, _ := layoutFixture(t)
	layout, err := InitializeStorageLayout(ctx, meta, registry, "ready")
	if err != nil {
		t.Fatal(err)
	}
	store := registry.stores["logs"]
	key, _ := registry.marker(layout.NamespaceID, "logs")
	if err := store.Delete(ctx, key); err != nil {
		t.Fatal(err)
	}
	if _, err := ValidateStorageLayout(ctx, meta, registry); !errors.Is(err, blob.ErrNotFound) {
		t.Fatalf("ready layout without its binding marker: %v", err)
	}
	for _, statuses := range [][2]string{{"restoring", "migrating"}, {"bad", "ready"}} {
		if err := SetStorageLayoutPhase(ctx, meta, layout.NamespaceID, statuses[0], statuses[1]); err == nil {
			t.Fatalf("accepted phase transition from %s to %s", statuses[0], statuses[1])
		}
	}
}

type layoutMarkerFaultStore struct {
	blob.Store
	reader io.ReadCloser
	err    error
}

func (s layoutMarkerFaultStore) Open(ctx context.Context, key string) (io.ReadCloser, error) {
	if strings.HasSuffix(key, "/binding") {
		return s.reader, s.err
	}
	return s.Store.Open(ctx, key)
}

func TestStorageLayoutValidatesExistingMarkerBeforeRetryingPublication(t *testing.T) {
	ctx := t.Context()
	meta, registry, _ := layoutFixture(t)
	target := &migrationRecoveryTarget{FilesystemStorage: meta.(*FilesystemStorage), switchMode: "before commit"}
	pending, err := InitializeStorageLayout(ctx, target, registry, "ready")
	if !errors.Is(err, errMigrationBackend) || pending.Phase != "initializing" {
		t.Fatalf("initialization did not stop after persisting its marker: %+v, %v", pending, err)
	}
	target.switchMode = ""
	store := registry.stores["logs"]
	defer func() { registry.stores["logs"] = store }()
	fault := errors.New("binding marker unavailable")
	for _, tc := range []struct {
		name    string
		reader  io.ReadCloser
		openErr error
		want    error
	}{
		{"open", nil, fault, fault},
		{"read", layoutProbeFaultReader{"read", fault}, nil, fault},
		{"close", layoutProbeFaultReader{"close", fault}, nil, fault},
		{"wrong marker", io.NopCloser(strings.NewReader("other binding")), nil, blob.ErrIntegrity},
	} {
		t.Run(tc.name, func(t *testing.T) {
			registry.stores["logs"] = layoutMarkerFaultStore{store, tc.reader, tc.openErr}
			layout, err := InitializeStorageLayout(ctx, target, registry, "ready")
			if !errors.Is(err, tc.want) || layout.NamespaceID != pending.NamespaceID {
				t.Fatalf("accepted an unreadable or conflicting binding: %+v, %v", layout, err)
			}
		})
	}
	registry.stores["logs"] = store
	ready, err := InitializeStorageLayout(ctx, target, registry, "ready")
	if err != nil || ready.Phase != "ready" || ready.NamespaceID != pending.NamespaceID {
		t.Fatalf("retry did not reuse marker and namespace: %+v, %v", ready, err)
	}
	if err := SetStorageLayoutPhase(ctx, target, ready.NamespaceID, "initializing", "ready"); err != nil {
		t.Fatalf("repeated phase publication was not idempotent: %v", err)
	}
}

func TestStorageLayoutRejectsMalformedRecordsWithoutReplacingThem(t *testing.T) {
	ctx := t.Context()
	meta, registry, _ := layoutFixture(t)
	ready, err := InitializeStorageLayout(ctx, meta, registry, "ready")
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(ready)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name   string
		record string
		want   string
	}{
		{"empty", "", "invalid storage layout size"},
		{"incomplete", "{", "decode storage layout"},
		{"trailing data", string(raw) + "{}", "trailing data"},
		{"invalid phase", strings.Replace(string(raw), `"phase":"ready"`, `"phase":"other"`, 1), "invalid storage layout phase"},
		{"malformed binding", strings.Replace(string(raw), ready.Bindings["logs"], "invalid", 1), "invalid storage layout binding"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := meta.Put(ctx, StorageLayoutKey, []byte(tc.record)); err != nil {
				t.Fatal(err)
			}
			_, err := InitializeStorageLayout(ctx, meta, registry, "ready")
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("incorrectly recovered malformed metadata: %v", err)
			}
			data, err := meta.Get(ctx, StorageLayoutKey)
			if err != nil || string(data) != tc.record {
				t.Fatalf("malformed layout was replaced: %s, %v", data, err)
			}
		})
	}
}
