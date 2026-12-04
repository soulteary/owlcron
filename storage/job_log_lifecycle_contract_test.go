package storage

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/soulteary/owlcron/blob"
)

func TestJobLogRepositoryPreservesLegacyDefaultAndExistingManifestFormat(t *testing.T) {
	ctx := t.Context()
	meta := newTransactionFixture(t)
	legacy, err := NewJobLogRepository(meta, nil, JobLogRepositoryOptions{})
	if err != nil {
		t.Fatal(err)
	}
	initial := v2Append(t, legacy, "legacy-log", 0, []byte("one"), false)
	repo := v2Repository(t, meta, newV2MemoryBlob())
	m := v2Append(t, repo, "legacy-log", 3, []byte("two"), true)
	data, manifest, err := repo.Read(ctx, "legacy-log", 0, 6)
	if err != nil || initial.Format != 0 || m.Format != initial.Format || manifest.Format != initial.Format || !manifest.Final || string(data) != "onetwo" {
		t.Fatalf("v2 writer changed legacy manifest: %+v, %q, %v", manifest, data, err)
	}
	if _, err := repo.Collect(ctx, "legacy-log", "", 10); !errors.Is(err, ErrJobLogFormat) {
		t.Fatalf("collector treated v1 as a blob-backed log: %v", err)
	}
	if err := repo.VisitCommittedObjects(ctx, "legacy-log", func(JobLogObject, []byte) error {
		t.Fatal("legacy logs do not expose blob objects")
		return nil
	}); !errors.Is(err, ErrJobLogFormat) {
		t.Fatalf("legacy object visitor error: %v", err)
	}
}

func TestJobLogRepositoryRejectsInvalidOptionsAndReadOnlyWrites(t *testing.T) {
	meta := newTransactionFixture(t)
	readOnly := struct{ Storage }{meta}
	stores := map[string]blob.Store{"logs": newV2MemoryBlob()}
	for _, opts := range []JobLogRepositoryOptions{
		{WriteFormat: 5},
		{PendingTimeout: -time.Second},
		{GCGracePeriod: -time.Second},
		{WriteFormat: 2, Namespace: "test", WriteStore: "logs"},
	} {
		if repo, err := NewJobLogRepository(readOnly, stores, opts); err == nil || repo != nil {
			t.Fatalf("invalid repository options accepted: %+v", opts)
		}
	}
	if _, err := NewJobLogRepository(nil, nil, JobLogRepositoryOptions{}); err == nil {
		t.Fatal("repository accepted nil metadata")
	}
	repo, err := NewJobLogRepository(readOnly, nil, JobLogRepositoryOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repo.Append(t.Context(), "any-log", 0, []byte("test"), true, 20); !errors.Is(err, ErrUnsupported) {
		t.Fatalf("read-only append error: %v", err)
	}
}

func TestJobLogSealReplayRecoversLostReplyWithoutReuploading(t *testing.T) {
	ctx := t.Context()
	meta := &v2FaultMetadata{FilesystemStorage: newTransactionFixture(t)}
	memory := newV2MemoryBlob()
	repo := v2Repository(t, meta, memory)
	const id = "seal-replay"
	v2Append(t, repo, id, 0, []byte("end"), false)
	puts := memory.puts
	meta.loseAt = meta.updates + 1
	final, err := repo.Append(ctx, id, 0, []byte("end"), true, 100)
	if err != nil || !final.Final || final.Offset != 3 || memory.puts != puts {
		t.Fatalf("final replay failed or uploaded committed data again: %+v, %v", final, err)
	}
	if _, err := repo.Append(ctx, id, 3, []byte("extra"), false, 100); !errors.Is(err, ErrConflict) {
		t.Fatalf("final log accepted additional bytes: %v", err)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := repo.Append(cancelled, id, 3, nil, true, 100); !errors.Is(err, context.Canceled) {
		t.Fatalf("append ignored cancellation: %v", err)
	}
}

func TestJobLogDeleteAndRevocationRecoverLostReplies(t *testing.T) {
	ctx := t.Context()
	meta := &v2FaultMetadata{FilesystemStorage: newTransactionFixture(t)}
	memory := newV2MemoryBlob()
	repo := v2Repository(t, meta, memory)
	v2Append(t, repo, "delete-after-commit", 0, []byte("data"), true)
	meta.loseAt = meta.updates + 1
	if err := repo.Delete(ctx, "delete-after-commit"); err != nil {
		t.Fatalf("lost delete reply hid committed tombstone: %v", err)
	}
	if err := repo.Delete(ctx, "delete-after-commit"); err != nil {
		t.Fatalf("repeated delete was not idempotent: %v", err)
	}

	const id = "pending-log"
	memory.failPut = memory.puts + 1
	if _, err := repo.Append(ctx, id, 0, []byte("failed"), false, 100); !errors.Is(err, errV2Fault) {
		t.Fatalf("expected upload failure with pending reservation: %v", err)
	}
	if _, err := repo.Append(ctx, id, 0, nil, true, 100); !errors.Is(err, ErrJobLogPending) {
		t.Fatalf("unfinished upload accepted a seal: %v", err)
	}
	pending := v2Root(t, meta, id).Pending
	repo.now = func() time.Time { return time.Unix(0, pending.Deadline+1) }
	meta.loseAt = meta.updates + 1
	if revoked, err := repo.RevokeExpiredPending(ctx, id); err != nil || !revoked {
		t.Fatalf("lost revoke reply hid committed revocation: %t, %v", revoked, err)
	}
	finished := v2Append(t, repo, id, 0, []byte("retried"), true)
	if !finished.Final || finished.Offset != 7 {
		t.Fatalf("retry did not begin from committed offset: %+v", finished)
	}
}
