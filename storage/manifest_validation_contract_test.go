package storage

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

func TestJobLogRootRejectsInconsistentPendingReservations(t *testing.T) {
	meta := newTransactionFixture(t)
	memory := newV2MemoryBlob()
	repo := v2Repository(t, meta, memory)
	id := "pending-shape"
	v2Append(t, repo, id, 0, []byte("prefix"), false)
	memory.failPut = memory.puts + 1
	if _, err := repo.Append(t.Context(), id, 6, []byte("tail"), false, 1024); !errors.Is(err, errV2Fault) {
		t.Fatalf("pending fixture did not fail during upload: %v", err)
	}
	raw, err := meta.Get(t.Context(), JobLogManifestKey(id))
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		edit func(*JobLogV2Root)
		want string
	}{
		{"final with pending", func(r *JobLogV2Root) { r.Final = true }, "invalid pending upload"},
		{"deleted with references", func(r *JobLogV2Root) { r.Deleted = true }, "invalid deleted root"},
		{"missing committed index", func(r *JobLogV2Root) { r.Pages = nil }, "incomplete root index"},
		{"missing pending chunk", func(r *JobLogV2Root) { r.Pending.Chunks = nil }, "invalid pending chunks"},
		{"wrong chunk position", func(r *JobLogV2Root) { r.Pending.Chunks[0].Index++ }, "invalid chunk position"},
		{"wrong chunk length", func(r *JobLogV2Root) { r.Pending.Chunks[0].Object.Size++ }, "invalid pending chunk allocation"},
		{"missing pending page", func(r *JobLogV2Root) { r.Pending.Pages = nil }, "invalid pending pages"},
		{"wrong pending page position", func(r *JobLogV2Root) { r.Pending.Pages[0].Index++ }, "invalid page position"},
		{"bad object reference", func(r *JobLogV2Root) { r.Pending.Pages[0].Object.ID = "" }, "invalid"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root, err := DecodeJobLogV2Root(raw)
			if err != nil {
				t.Fatal(err)
			}
			tc.edit(root)
			encoded, err := json.Marshal(root)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := DecodeJobLogV2Root(encoded); !errors.Is(err, ErrJobLogIntegrity) || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("invalid root error = %v, want %q", err, tc.want)
			}
		})
	}
}

func TestJobLogRebindingPreservesFinalizedContentMetadata(t *testing.T) {
	meta := newTransactionFixture(t)
	repo := v2Repository(t, meta, newV2MemoryBlob())
	id := "sealed"
	v2Append(t, repo, id, 0, []byte("captured log"), true)
	raw, err := meta.Get(t.Context(), JobLogManifestKey(id))
	if err != nil {
		t.Fatal(err)
	}
	update, err := RebindJobLogV2Root(raw, "othernamespace", "replacement")
	if err != nil {
		t.Fatal(err)
	}
	root, err := DecodeJobLogV2Root(update)
	if err != nil || root.Namespace != "othernamespace" || root.StoreID != "replacement" || !root.Final || root.Offset != 12 || len(root.Pages) != 1 {
		t.Fatalf("rebound manifest = %+v, %v", root, err)
	}
	got, err := meta.Get(t.Context(), JobLogManifestKey(id))
	if err != nil || string(got) != string(raw) {
		t.Fatalf("rebinding changed original metadata: %v", err)
	}
}

func TestFilesystemPrefixListingFiltersExpiredAndUnrelatedMetadata(t *testing.T) {
	store := newTransactionFixture(t)
	ctx := t.Context()
	for _, key := range []string{"group/a", "group/b", "other/a"} {
		if err := store.Put(ctx, key, []byte("{}")); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.Expire(ctx, "group/b", 1); err != nil {
		t.Fatal(err)
	}
	keys, err := store.ListKeysPrefix(ctx, "group/")
	if err != nil || len(keys) != 1 || keys[0] != "group/a" {
		t.Fatalf("scoped keys = %+v, %v", keys, err)
	}
}
