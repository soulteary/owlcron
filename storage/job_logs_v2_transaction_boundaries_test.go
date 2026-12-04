package storage

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/soulteary/owlcron/blob"
)

func TestJobLogV2FailedSealKeepsTheLogOpenForRetry(t *testing.T) {
	ctx := t.Context()
	meta := &v2FaultMetadata{FilesystemStorage: historyStore(t)}
	repo := v2Repository(t, meta, newV2MemoryBlob())
	initial := v2Append(t, repo, "seal", 0, []byte("line"), false)
	meta.failAt = meta.updates + 1
	if _, err := repo.Append(ctx, "seal", initial.Offset, nil, true, JobLogAbsoluteMax); !errors.Is(err, errV2Fault) {
		t.Fatalf("failed seal reported %v", err)
	}
	if root := v2Root(t, meta, "seal"); root.Final || root.Offset != initial.Offset {
		t.Fatalf("failed seal changed committed log: %+v", root)
	}
	meta.loseAt = meta.updates + 1
	sealed, err := repo.Append(ctx, "seal", 0, []byte("line"), true, JobLogAbsoluteMax)
	if err != nil || !sealed.Final || sealed.Offset != initial.Offset {
		t.Fatalf("replay did not recover successful seal after a lost acknowledgment: %+v, %v", sealed, err)
	}
	if _, err := repo.Append(ctx, "seal", initial.Offset, []byte("tail"), false, JobLogAbsoluteMax); !errors.Is(err, ErrConflict) {
		t.Fatalf("sealed log allowed appended data: %v", err)
	}
}

func TestJobLogV2FailedDeleteKeepsDataAndRetriesAfterLostAcknowledgment(t *testing.T) {
	ctx := t.Context()
	meta := &v2FaultMetadata{FilesystemStorage: historyStore(t)}
	repo := v2Repository(t, meta, newV2MemoryBlob())
	v2Append(t, repo, "deletion", 0, []byte("line"), false)
	meta.failAt = meta.updates + 1
	if err := repo.Delete(ctx, "deletion"); !errors.Is(err, errV2Fault) {
		t.Fatalf("failed deletion reported %v", err)
	}
	if root := v2Root(t, meta, "deletion"); root.Deleted || root.Offset != 4 || len(root.Pages) != 1 {
		t.Fatalf("failed deletion altered log root: %+v", root)
	}
	meta.loseAt = meta.updates + 1
	if err := repo.Delete(ctx, "deletion"); err != nil {
		t.Fatalf("recovery could not confirm committed tombstone: %v", err)
	}
	if err := repo.Delete(ctx, "deletion"); err != nil {
		t.Fatalf("repeated deletion failed: %v", err)
	}
	root := v2Root(t, meta, "deletion")
	if !root.Deleted || !root.Final || len(root.Pages) != 0 {
		t.Fatalf("deletion retry left a live log: %+v", root)
	}
}

func TestJobLogV2ExpiredReservationSurvivesFailedRevokeAndAllowsRetry(t *testing.T) {
	ctx := t.Context()
	meta := &v2FaultMetadata{FilesystemStorage: historyStore(t)}
	objects := newV2MemoryBlob()
	repo := v2Repository(t, meta, objects)
	clock := time.Now()
	repo.now = func() time.Time { return clock }
	objects.failPut = 1
	if _, err := repo.Append(ctx, "reserved", 0, []byte("line"), false, JobLogAbsoluteMax); !errors.Is(err, errV2Fault) {
		t.Fatalf("initial upload did not stop after reservation: %v", err)
	}
	before := v2Root(t, meta, "reserved")
	clock = clock.Add(repo.opts.PendingTimeout + time.Second)
	meta.failAt = meta.updates + 1
	if revoked, err := repo.RevokeExpiredPending(ctx, "reserved"); revoked || !errors.Is(err, errV2Fault) {
		t.Fatalf("failed revoke reported %v, %v", revoked, err)
	}
	after := v2Root(t, meta, "reserved")
	if after.Pending == nil || after.Pending.AttemptID != before.Pending.AttemptID || after.Offset != 0 {
		t.Fatalf("failed revoke discarded live upload metadata: %+v", after)
	}
	meta.loseAt = meta.updates + 1
	if revoked, err := repo.RevokeExpiredPending(ctx, "reserved"); !revoked || err != nil {
		t.Fatalf("revoke did not recover a lost acknowledgment: %v, %v", revoked, err)
	}
	manifest := v2Append(t, repo, "reserved", 0, []byte("recovery"), true)
	after = v2Root(t, meta, "reserved")
	if !manifest.Final || manifest.Offset != 8 || after.IssuedSeq <= before.IssuedSeq || after.Pending != nil {
		t.Fatalf("new reservation did not commit after revoke: %+v", after)
	}
}

type logInventoryBoundary struct {
	*v2MemoryBlob
	scan   func(context.Context, string, string, int) (blob.Page, error)
	remove func(context.Context, string) error
}

func (b logInventoryBoundary) Scan(ctx context.Context, prefix, cursor string, limit int) (blob.Page, error) {
	return b.scan(ctx, prefix, cursor, limit)
}

func (b logInventoryBoundary) Delete(ctx context.Context, key string) error {
	return b.remove(ctx, key)
}

func TestJobLogV2CollectionRejectsFailedAndOversizedInventoryPages(t *testing.T) {
	ctx := t.Context()
	for _, tt := range []struct {
		name string
		page blob.Page
		err  error
		want error
	}{
		{"unavailable", blob.Page{}, errV2Fault, errV2Fault},
		{"oversized", blob.Page{Objects: make([]blob.Info, 2), NextCursor: "next"}, nil, ErrJobLogIntegrity},
	} {
		t.Run(tt.name, func(t *testing.T) {
			b := newV2MemoryBlob()
			repo := v2Repository(t, historyStore(t), b)
			repo.stores["logs"] = logInventoryBoundary{
				v2MemoryBlob: b,
				scan: func(context.Context, string, string, int) (blob.Page, error) {
					return tt.page, tt.err
				},
				remove: func(context.Context, string) error {
					t.Error("collector attempted deletion from an untrusted page")
					return errV2Fault
				},
			}
			result, err := repo.CollectStore(ctx, "logs", "previous", 1)
			if !errors.Is(err, tt.want) || result.NextCursor != "previous" || result.Scanned != 0 || result.Deleted != 0 {
				t.Fatalf("invalid inventory page changed progress: %+v, %v", result, err)
			}
		})
	}
}

func TestJobLogV2CollectionContinuesPastDeletionFailure(t *testing.T) {
	ctx := t.Context()
	b := newV2MemoryBlob()
	repo := v2Repository(t, historyStore(t), b)
	v2Append(t, repo, "expired", 0, []byte("line"), false)
	if err := repo.Delete(ctx, "expired"); err != nil {
		t.Fatal(err)
	}
	failed := ""
	repo.stores["logs"] = logInventoryBoundary{
		v2MemoryBlob: b,
		scan:         b.Scan,
		remove: func(ctx context.Context, key string) error {
			if failed == "" {
				failed = key
				return errV2Fault
			}
			return b.Delete(ctx, key)
		},
	}
	result, err := repo.CollectStore(ctx, "logs", "", 7)
	if !errors.Is(err, errV2Fault) || result.Scanned != 2 || result.Deleted != 1 || result.Errors != 1 {
		t.Fatalf("partial sweep reported %+v, %v", result, err)
	}
	if _, err := b.Stat(ctx, failed); err != nil {
		t.Fatalf("unconfirmed deletion removed the object: %v", err)
	}
	repo.stores["logs"] = b
	result, err = repo.CollectStore(ctx, "logs", "", 7)
	if err != nil || result.Scanned != 1 || result.Deleted != 1 || result.Errors != 0 {
		t.Fatalf("collection did not reclaim retained object: %+v, %v", result, err)
	}
}

func TestJobLogV2CommittedObjectVisitDetectsMutationAndStopsOnVisitorError(t *testing.T) {
	ctx := t.Context()
	repo := v2Repository(t, historyStore(t), newV2MemoryBlob())
	v2Append(t, repo, "visited", 0, []byte("first"), false)
	calls := 0
	err := repo.VisitCommittedObjects(ctx, "visited", func(JobLogObject, []byte) error {
		calls++
		return errV2Fault
	})
	if !errors.Is(err, errV2Fault) || calls != 1 {
		t.Fatalf("visitor failure got %d calls and error %v", calls, err)
	}
	calls = 0
	err = repo.VisitCommittedObjects(ctx, "visited", func(JobLogObject, []byte) error {
		calls++
		if calls == 1 {
			manifest := v2Append(t, repo, "visited", 5, []byte("-second"), true)
			if manifest.Offset != 12 || !manifest.Final {
				t.Fatalf("concurrent append produced %+v", manifest)
			}
		}
		return nil
	})
	if !errors.Is(err, ErrConflict) || calls != 2 {
		t.Fatalf("visit did not invalidate stale root: %d calls, %v", calls, err)
	}
}
