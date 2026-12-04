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

func TestJobLogReadRevalidatesAuthoritativeRootAfterOpeningPage(t *testing.T) {
	const id = "reading"
	for _, tc := range []struct {
		name       string
		removePage bool
		edit       func(context.Context, *FilesystemStorage, *JobLogRepository) error
		want       error
		detail     string
	}{
		{"deleted while reading", false, func(ctx context.Context, _ *FilesystemStorage, r *JobLogRepository) error {
			return r.Delete(ctx, id)
		}, ErrJobLogDeleted, ""},
		{"root disappears after successful read", false, func(ctx context.Context, m *FilesystemStorage, _ *JobLogRepository) error {
			return m.Delete(ctx, JobLogManifestKey(id))
		}, ErrJobLogIntegrity, "committed root disappeared"},
		{"root disappears after failed read", true, func(ctx context.Context, m *FilesystemStorage, _ *JobLogRepository) error {
			return m.Delete(ctx, JobLogManifestKey(id))
		}, ErrJobLogIntegrity, "committed root disappeared"},
		{"root format regresses during failed read", true, func(ctx context.Context, m *FilesystemStorage, _ *JobLogRepository) error {
			return m.Put(ctx, JobLogManifestKey(id), []byte(`{"format":1,"offset":0,"final":true}`))
		}, ErrJobLogIntegrity, ""},
		{"root format regresses during successful read", false, func(ctx context.Context, m *FilesystemStorage, _ *JobLogRepository) error {
			return m.Put(ctx, JobLogManifestKey(id), []byte(`{"format":1,"offset":0,"final":true}`))
		}, ErrJobLogIntegrity, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			meta := newTransactionFixture(t)
			memory := newV2MemoryBlob()
			repo := v2Repository(t, meta, memory)
			v2Append(t, repo, id, 0, []byte("original log"), true)
			root := v2Root(t, meta, id)
			page := logObjectKey(root.Namespace, id, root.Incarnation, root.Pages[0].ID)
			opened := false
			memory.beforeOpen = func(key string) {
				if key != page || opened {
					return
				}
				opened = true
				if err := tc.edit(ctx, meta, repo); err != nil {
					t.Fatal(err)
				}
				if tc.removePage {
					if err := memory.Delete(ctx, page); err != nil {
						t.Fatal(err)
					}
				}
			}
			got, _, err := repo.Read(ctx, id, 0, 100)
			if !opened || !errors.Is(err, tc.want) || !strings.Contains(err.Error(), tc.detail) || len(got) > 0 {
				t.Fatalf("read exposed bytes from a root that changed: %q, %v", got, err)
			}
		})
	}
}

type readInterruptedLogObject struct {
	blob.Store
	wantKey string
}

func (s readInterruptedLogObject) Open(ctx context.Context, key string) (io.ReadCloser, error) {
	if s.wantKey == key {
		return nil, errSplitArchiveIO
	}
	return s.Store.Open(ctx, key)
}

func TestJobLogReadPropagatesBlobOutageAndSupportsCommittedEnd(t *testing.T) {
	ctx := t.Context()
	memory := newV2MemoryBlob()
	meta := newTransactionFixture(t)
	repo := v2Repository(t, meta, memory)
	v2Append(t, repo, "range", 0, []byte("tokens"), true)
	data, m, err := repo.Read(ctx, "range", 6, 10)
	if err != nil || len(data) != 0 || m.Offset != 6 {
		t.Fatalf("end of committed range: %q, %+v, %v", data, m, err)
	}
	if _, _, err := repo.Read(ctx, "range", -1, 10); err == nil || !strings.Contains(err.Error(), "invalid job log range") {
		t.Fatalf("negative offset accepted: %v", err)
	}
	root := v2Root(t, meta, "range")
	key := logObjectKey(root.Namespace, "range", root.Incarnation, root.Pages[0].ID)
	repo.stores["logs"] = readInterruptedLogObject{memory, key}
	if got, _, err := repo.Read(ctx, "range", 0, 100); !errors.Is(err, errSplitArchiveIO) || len(got) != 0 {
		t.Fatalf("blob outage was reported as successful read: %q, %v", got, err)
	}
}

func TestJobLogAppendCannotRebuildMissingOrUnreadableCommittedTail(t *testing.T) {
	ctx := t.Context()
	for _, stage := range []string{"page missing", "chunk missing", "chunk unavailable"} {
		t.Run(stage, func(t *testing.T) {
			meta := newTransactionFixture(t)
			memory := newV2MemoryBlob()
			repo := v2Repository(t, meta, memory)
			const id = "partial-tail"
			v2Append(t, repo, id, 0, []byte("before"), false)
			root := v2Root(t, meta, id)
			page, _, err := repo.readPage(ctx, id, root, 0)
			if err != nil {
				t.Fatal(err)
			}
			objectID := page.Chunks[0].ID
			if stage == "page missing" {
				objectID = root.Pages[0].ID
			}
			key := logObjectKey(root.Namespace, id, root.Incarnation, objectID)
			want := ErrJobLogIntegrity
			if stage == "chunk unavailable" {
				repo.stores["logs"] = readInterruptedLogObject{memory, key}
				want = errSplitArchiveIO
			} else if err := memory.Delete(ctx, key); err != nil {
				t.Fatal(err)
			}
			puts := memory.puts
			_, err = repo.Append(ctx, id, 6, []byte("after"), true, 100)
			if !errors.Is(err, want) || memory.puts != puts {
				t.Fatalf("append continued after losing its tail: %v, puts=%d", err, memory.puts-puts)
			}
			current := v2Root(t, meta, id)
			if current.IssuedSeq != root.IssuedSeq || current.Final || current.Offset != root.Offset {
				t.Fatalf("failed append advanced root: %+v", current)
			}
		})
	}
}

func TestJobLogRepositoryRejectsIncompatibleNamespaceAndStoreBindings(t *testing.T) {
	ctx := t.Context()
	meta := newTransactionFixture(t)
	memory := newV2MemoryBlob()
	repo := v2Repository(t, meta, memory)
	v2Append(t, repo, "binding", 0, []byte("original bytes"), true)
	original := v2Root(t, meta, "binding")
	for _, tc := range []struct {
		name string
		edit func(*JobLogV2Root)
	}{
		{"wrong namespace", func(root *JobLogV2Root) { root.Namespace = "othernamespace" }},
		{"unknown store", func(root *JobLogV2Root) { root.StoreID = "backup" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := *original
			tc.edit(&root)
			data, err := json.Marshal(&root)
			if err != nil {
				t.Fatal(err)
			}
			if err := meta.Put(ctx, JobLogManifestKey("binding"), data); err != nil {
				t.Fatal(err)
			}
			if _, err := repo.Info(ctx, "binding"); !errors.Is(err, ErrJobLogIntegrity) {
				t.Fatalf("mismatched log metadata accepted: %v", err)
			}
		})
	}
}
