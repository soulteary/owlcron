package storage

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/couchbase/gocb/v2"
)

var errCouchbaseInventory = errors.New("Couchbase inventory unavailable")

type couchbaseFixtureScan struct {
	keys   []string
	err    error
	closed bool
	next   func()
}

func (s *couchbaseFixtureScan) nextKey() (string, bool) {
	if len(s.keys) == 0 {
		return "", false
	}
	key := s.keys[0]
	s.keys = s.keys[1:]
	if s.next != nil {
		s.next()
	}
	return key, true
}

func (s *couchbaseFixtureScan) Err() error { return s.err }

func (s *couchbaseFixtureScan) Close() error {
	s.closed = true
	return nil
}

func couchbaseInventoryFixture(t *testing.T) (*CouchbaseStorage, *remoteMemoryKV) {
	t.Helper()
	kv := &remoteMemoryKV{records: map[string]remoteMemoryRecord{}}
	store := &CouchbaseStorage{prefix: "tenant:", remoteStorage: &remoteStorage{kv: kv}}
	for _, key := range []string{"events:zulu", "events:alpha"} {
		if err := store.Put(t.Context(), key, []byte("{}")); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.Delete(t.Context(), "events:retired"); err != nil {
		t.Fatal(err)
	}
	return store, kv
}

func TestCouchbaseInventoryFiltersStaleKeysAndKeepsItsMutationBarrier(t *testing.T) {
	ctx := t.Context()
	store, _ := couchbaseInventoryFixture(t)
	store.rememberMutation(couchbaseScanToken(t, 0, 1, 9))
	for _, prefix := range []string{"", "events:"} {
		t.Run(prefix, func(t *testing.T) {
			scan := &couchbaseFixtureScan{keys: []string{"tenant:events:zulu", "tenant:events:retired", "tenant:events:alpha", "tenant:events:missing"}}
			if prefix != "" {
				scan.keys = append(scan.keys, "unrelated:events:private")
			}
			store.openKeyScan = func(serverPrefix string, opts *gocb.ScanOptions) (couchbaseKeyScan, error) {
				if serverPrefix != "tenant:"+prefix || opts.Context != ctx || !opts.IDsOnly || opts.ConsistentWith == nil {
					t.Errorf("unexpected inventory request prefix %q, options %+v", serverPrefix, opts)
				}
				return scan, nil
			}
			read := store.ListKeys
			if prefix != "" {
				read = func(ctx context.Context) ([]string, error) { return store.ListKeysPrefix(ctx, prefix) }
			}
			keys, err := read(ctx)
			if err != nil || !reflect.DeepEqual(keys, []string{"events:alpha", "events:zulu"}) || !scan.closed {
				t.Fatalf("inventory returned %v, closed=%t, %v", keys, scan.closed, err)
			}
		})
	}
}

func TestCouchbaseInventoryNeverReturnsPartialKeysAfterAReadFailure(t *testing.T) {
	ctx := t.Context()
	for _, tt := range []struct {
		name                       string
		narrow, open, revalidation bool
	}{
		{"full open", false, true, false},
		{"full revalidation", false, false, true},
		{"full iterator", false, false, false},
		{"prefix open", true, true, false},
		{"prefix revalidation", true, false, true},
		{"prefix iterator", true, false, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			store, kv := couchbaseInventoryFixture(t)
			scan := &couchbaseFixtureScan{keys: []string{"tenant:events:alpha", "tenant:events:zulu"}}
			store.openKeyScan = func(string, *gocb.ScanOptions) (couchbaseKeyScan, error) {
				switch {
				case tt.open:
					return nil, errCouchbaseInventory
				case tt.revalidation:
					kv.readErr = errCouchbaseInventory
				default:
					scan.err = errCouchbaseInventory
				}
				return scan, nil
			}
			read := store.ListKeys
			if tt.narrow {
				read = func(ctx context.Context) ([]string, error) { return store.ListKeysPrefix(ctx, "events:") }
			}
			keys, err := read(ctx)
			if !errors.Is(err, errCouchbaseInventory) || keys != nil || scan.closed == tt.open {
				t.Fatalf("failed inventory returned %v, closed=%t, %v", keys, scan.closed, err)
			}
		})
	}
}

func TestCouchbaseArchiveInventoryStreamsKeysAndClosesOnFailure(t *testing.T) {
	for _, tt := range []struct {
		name string
		want error
	}{
		{"open failure", errCouchbaseInventory},
		{"visit failure", errCouchbaseInventory},
		{"iterator failure", errCouchbaseInventory},
		{"cancelled", context.Canceled},
		{"success", nil},
	} {
		t.Run(tt.name, func(t *testing.T) {
			assertCouchbaseArchiveWalk(t, tt.name, tt.want)
		})
	}
}

func assertCouchbaseArchiveWalk(t *testing.T, mode string, want error) {
	t.Helper()
	store, kv := couchbaseInventoryFixture(t)
	kv.readErr = errors.New("inventory must not fetch object contents")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	scan := &couchbaseFixtureScan{keys: []string{"unrelated:private", "tenant:events:alpha"}}
	switch mode {
	case "iterator failure":
		scan.err = errCouchbaseInventory
	case "cancelled":
		scan.next = cancel
	}
	store.openKeyScan = func(prefix string, opts *gocb.ScanOptions) (couchbaseKeyScan, error) {
		if prefix != "tenant:" || opts.Context != ctx || !opts.IDsOnly {
			t.Errorf("open archive inventory with prefix %q and options %+v", prefix, opts)
		}
		if mode == "open failure" {
			return nil, errCouchbaseInventory
		}
		return scan, nil
	}
	visited := []string{}
	err := walkBackupKeys(ctx, store, func(key string) error {
		visited = append(visited, key)
		if mode == "visit failure" {
			return errCouchbaseInventory
		}
		return nil
	})
	if !errors.Is(err, want) || scan.closed == (mode == "open failure") {
		t.Fatalf("archive scan returned %v, closed=%t", err, scan.closed)
	}
	if mode == "open failure" || mode == "cancelled" {
		if len(visited) != 0 {
			t.Fatalf("failed inventory visited %v", visited)
		}
	} else if !reflect.DeepEqual(visited, []string{"events:alpha"}) {
		t.Fatalf("archive inventory visited %v", visited)
	}
}

type couchbaseFixtureCollection struct {
	couchbaseCollection
	get     func(string, *gocb.GetOptions) (*gocb.GetResult, error)
	insert  func(string, any, *gocb.InsertOptions) (*gocb.MutationResult, error)
	replace func(string, any, *gocb.ReplaceOptions) (*gocb.MutationResult, error)
}

func (c couchbaseFixtureCollection) Get(key string, options *gocb.GetOptions) (*gocb.GetResult, error) {
	return c.get(key, options)
}

func (c couchbaseFixtureCollection) Insert(key string, value any, options *gocb.InsertOptions) (*gocb.MutationResult, error) {
	return c.insert(key, value, options)
}

func (c couchbaseFixtureCollection) Replace(key string, value any, options *gocb.ReplaceOptions) (*gocb.MutationResult, error) {
	return c.replace(key, value, options)
}

func TestCouchbaseMetadataReadDistinguishesMissingAndFailedOperations(t *testing.T) {
	ctx := t.Context()
	for _, tt := range []struct{ backend, want error }{
		{gocb.ErrDocumentNotFound, ErrNotFound},
		{errCouchbaseInventory, errCouchbaseInventory},
	} {
		c := CouchbaseStorage{prefix: "tenant:", collection: couchbaseFixtureCollection{
			get: func(key string, opts *gocb.GetOptions) (*gocb.GetResult, error) {
				if key != "tenant:event" || opts.Context != ctx || opts.Transcoder == nil {
					t.Errorf("unexpected metadata read: %s, %+v", key, opts)
				}
				return nil, tt.backend
			},
		}}
		data, version, err := c.read(ctx, "event")
		if data != nil || version != "" || !errors.Is(err, tt.want) {
			t.Fatalf("failed Couchbase read returned data, version %q, error %v", version, err)
		}
	}
}

func TestCouchbaseMetadataCompareAndSwapPreservesServerConditions(t *testing.T) {
	ctx := t.Context()
	const durability = gocb.DurabilityLevelMajority
	for _, tt := range []struct {
		version       string
		backend, want error
	}{
		{"", gocb.ErrDocumentExists, ErrConflict},
		{"27", gocb.ErrCasMismatch, ErrConflict},
		{"27", gocb.ErrDocumentNotFound, ErrConflict},
		{"27", errCouchbaseInventory, errCouchbaseInventory},
		{"27", nil, nil},
	} {
		table := couchbaseFixtureCollection{
			insert: func(key string, data any, o *gocb.InsertOptions) (*gocb.MutationResult, error) {
				assertCouchbaseMutation(t, ctx, key, data, o.Context, o.DurabilityLevel, o.Transcoder)
				if tt.version != "" {
					t.Errorf("unexpected CAS insert: %s, %+v", key, o)
				}
				return &gocb.MutationResult{}, tt.backend
			},
			replace: func(key string, data any, o *gocb.ReplaceOptions) (*gocb.MutationResult, error) {
				assertCouchbaseMutation(t, ctx, key, data, o.Context, o.DurabilityLevel, o.Transcoder)
				if tt.version == "" || o.Cas != 27 {
					t.Errorf("unexpected CAS replace: %s, %+v", key, o)
				}
				return &gocb.MutationResult{}, tt.backend
			},
		}
		c := CouchbaseStorage{prefix: "tenant:", collection: table, durability: durability}
		if err := c.compareAndSwap(ctx, "event", []byte("fixture"), tt.version); !errors.Is(err, tt.want) {
			t.Fatalf("backend %v produced CAS error %v, want %v", tt.backend, err, tt.want)
		}
	}
	c := CouchbaseStorage{collection: couchbaseFixtureCollection{}}
	if err := c.compareAndSwap(ctx, "event", []byte("fixture"), "invalid-cas"); err == nil {
		t.Fatal("invalid replacement version reached Couchbase")
	}
}

func assertCouchbaseMutation(t *testing.T, wantCtx context.Context, key string, data any, ctx context.Context, durability gocb.DurabilityLevel, transcoder gocb.Transcoder) {
	t.Helper()
	if key != "tenant:event" || !reflect.DeepEqual(data, []byte("fixture")) {
		t.Errorf("unexpected Couchbase mutation key %q or data %v", key, data)
	}
	if ctx != wantCtx || durability != gocb.DurabilityLevelMajority || transcoder == nil {
		t.Errorf("unexpected Couchbase mutation options context=%v durability=%v transcoder=%v", ctx, durability, transcoder)
	}
}
