package storage

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/soulteary/owlcron/blob"
)

var errLogInventory = errors.New("blob inventory operation failed")

type collectionInventory struct {
	blob.Store
	page blob.Page
	err  error
}

func (s collectionInventory) Scan(context.Context, string, string, int) (blob.Page, error) {
	return s.page, s.err
}

func TestJobLogCollectionPreservesCursorOnInventoryFailure(t *testing.T) {
	ctx := t.Context()
	meta := newTransactionFixture(t)
	memory := newV2MemoryBlob()
	cursor := "last-acknowledged-cursor"
	for _, tc := range []struct {
		name string
		s    blob.Store
		want error
	}{
		{"no inventory support", struct{ blob.Store }{memory}, ErrUnsupported},
		{"inventory unavailable", collectionInventory{Store: memory, err: errLogInventory}, errLogInventory},
		{"oversized result", collectionInventory{Store: memory, page: blob.Page{Objects: make([]blob.Info, 2), NextCursor: "never acknowledged"}}, ErrJobLogIntegrity},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := v2Repository(t, meta, memory)
			r.stores["logs"] = tc.s
			result, err := r.CollectStore(ctx, "logs", cursor, 1)
			if !errors.Is(err, tc.want) || result.NextCursor != cursor || result.Scanned != 0 || result.Deleted != 0 {
				t.Fatalf("failed inventory advanced collection: %+v, %v", result, err)
			}
		})
	}
}

type logDeleteErrorStore struct {
	*v2MemoryBlob
	disableDelete bool
}

func (s *logDeleteErrorStore) Delete(ctx context.Context, key string) error {
	if s.disableDelete {
		return errLogInventory
	}
	return s.v2MemoryBlob.Delete(ctx, key)
}

func TestJobLogCollectionReportsFailedDeletesAndAllowsRetry(t *testing.T) {
	ctx := t.Context()
	meta := newTransactionFixture(t)
	memory := newV2MemoryBlob()
	repo := v2Repository(t, meta, memory)
	const id = "retired-tail"
	v2Append(t, repo, id, 0, []byte("foo"), false)
	v2Append(t, repo, id, 3, []byte("bar"), true)

	fault := &logDeleteErrorStore{memory, true}
	repo.stores["logs"] = fault
	result, err := repo.Collect(ctx, id, "", 20)
	if !errors.Is(err, errLogInventory) || result.Errors != 2 || result.Deleted != 0 {
		t.Fatalf("failed retired objects were counted as deleted: %+v, %v", result, err)
	}
	fault.disableDelete = false
	result, err = repo.Collect(ctx, id, "", 20)
	if err != nil || result.Errors != 0 || result.Deleted != 2 || result.Bytes <= 0 {
		t.Fatalf("retry could not collect the retired objects: %+v, %v", result, err)
	}
	b, m, err := repo.Read(ctx, id, 0, 6)
	if err != nil || string(b) != "foobar" || !m.Final {
		t.Fatalf("collection damaged committed log: %q, %+v, %v", b, m, err)
	}
}

func TestJobLogCollectionRefusesToDeleteMisplacedObjects(t *testing.T) {
	ctx := t.Context()
	meta := newTransactionFixture(t)
	memory := newV2MemoryBlob()
	repo := v2Repository(t, meta, memory)
	const id = "owned-log"
	v2Append(t, repo, id, 0, []byte("log"), true)
	root := v2Root(t, meta, id)
	key := logObjectKey(root.Namespace, id, root.Incarnation, root.Pages[0].ID)
	info, err := memory.Stat(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	repo.stores["other"] = collectionInventory{
		Store: memory,
		page:  blob.Page{Objects: []blob.Info{info}, NextCursor: "next"},
	}
	result, err := repo.CollectStore(ctx, "other", "", 10)
	if !errors.Is(err, ErrJobLogIntegrity) || !strings.Contains(err.Error(), "store differs") || result.Errors != 1 || result.Deleted != 0 || result.NextCursor != "next" {
		t.Fatalf("misplaced object was not safely skipped: %+v, %v", result, err)
	}
	if _, err := memory.Stat(ctx, key); err != nil {
		t.Fatalf("object deleted from its actual owner store: %v", err)
	}
}

func TestJobLogObjectVisitReportsReaderErrorAndConcurrentChange(t *testing.T) {
	ctx := t.Context()
	meta := newTransactionFixture(t)
	memory := newV2MemoryBlob()
	r := v2Repository(t, meta, memory)
	const id = "active-log"
	v2Append(t, r, id, 0, []byte("start"), false)
	if err := r.VisitCommittedObjects(ctx, id, nil); err == nil || !strings.Contains(err.Error(), "object visitor is required") {
		t.Fatalf("nil visitor accepted: %v", err)
	}
	visits := 0
	err := r.VisitCommittedObjects(ctx, id, func(object JobLogObject, data []byte) error {
		visits++
		if int64(len(data)) != object.Size {
			t.Fatalf("visitor received %d bytes for object of size %d", len(data), object.Size)
		}
		if visits == 2 {
			return errLogInventory
		}
		return nil
	})
	if !errors.Is(err, errLogInventory) || visits != 2 {
		t.Fatalf("visitor did not stop at failing data object: visits=%d, %v", visits, err)
	}
	changed := false
	err = r.VisitCommittedObjects(ctx, id, func(JobLogObject, []byte) error {
		if !changed {
			v2Append(t, r, id, 5, []byte(" end"), true)
			changed = true
		}
		return nil
	})
	if !errors.Is(err, ErrConflict) {
		t.Fatalf("old object set accepted after the root advanced: %v", err)
	}
}
