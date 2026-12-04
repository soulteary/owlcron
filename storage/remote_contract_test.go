package storage

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strconv"
	"testing"
	"time"
)

type remoteMemoryRecord struct {
	data    []byte
	version string
}

type remoteMemoryKV struct {
	records     map[string]remoteMemoryRecord
	sequence    int
	beforeWrite func(key string)
	readErr     error
}

func (kv *remoteMemoryKV) read(_ context.Context, key string) ([]byte, string, error) {
	if kv.readErr != nil {
		return nil, "", kv.readErr
	}
	record, exists := kv.records[key]
	if !exists {
		return nil, "", ErrNotFound
	}
	return bytes.Clone(record.data), record.version, nil
}

func (kv *remoteMemoryKV) compareAndSwap(_ context.Context, key string, data []byte, version string) error {
	if hook := kv.beforeWrite; hook != nil {
		kv.beforeWrite = nil
		hook(key)
	}
	if kv.records[key].version != version {
		return ErrConflict
	}
	kv.store(key, data)
	return nil
}

func (kv *remoteMemoryKV) store(key string, data []byte) {
	kv.sequence++
	kv.records[key] = remoteMemoryRecord{data: bytes.Clone(data), version: strconv.Itoa(kv.sequence)}
}

func TestRemoteStorageRetriesAgainstTheLatestList(t *testing.T) {
	kv := &remoteMemoryKV{records: map[string]remoteMemoryRecord{}}
	store := &remoteStorage{kv: kv}
	ctx := t.Context()
	if err := store.ListPush(ctx, "queue", "first"); err != nil {
		t.Fatal(err)
	}
	kv.beforeWrite = func(key string) {
		data, err := json.Marshal(remoteDocument{Data: []byte(`["first","concurrent"]`), Revision: "independent-write"})
		if err != nil {
			t.Fatal(err)
		}
		kv.store(key, data)
	}
	if err := store.ListPush(ctx, "queue", "last"); err != nil {
		t.Fatal(err)
	}
	if err := store.ListUnshift(ctx, "queue", "head"); err != nil {
		t.Fatal(err)
	}
	info, err := store.ListGetInfo(ctx, "queue")
	if err != nil || info.Length != 4 || !slices.Equal(info.Items, []any{"head", "first", "concurrent", "last"}) {
		t.Fatalf("list after conflict = %+v, %v", info, err)
	}
	slice, err := store.ListGet(ctx, "queue", 1, 2)
	if err != nil || !slices.Equal(slice, []any{"first", "concurrent"}) {
		t.Fatalf("page after conflict = %v, %v", slice, err)
	}
}

func TestRemoteStorageListRemovalKeepsRemainingItems(t *testing.T) {
	store := &remoteStorage{kv: &remoteMemoryKV{records: map[string]remoteMemoryRecord{}}}
	ctx := t.Context()
	if err := store.Put(ctx, "queue", []byte(`["first","middle","last"]`)); err != nil {
		t.Fatal(err)
	}
	if got, err := store.ListShift(ctx, "queue"); err != nil || got != "first" {
		t.Fatalf("shift = %v, %v", got, err)
	}
	if got, err := store.ListPop(ctx, "queue"); err != nil || got != "last" {
		t.Fatalf("pop = %v, %v", got, err)
	}
	if got, err := store.ListGet(ctx, "queue", 0, 0); err != nil || !slices.Equal(got, []any{"middle"}) {
		t.Fatalf("remaining items = %v, %v", got, err)
	}
	if err := store.ListDelete(ctx, "queue", true); err != nil {
		t.Fatal(err)
	}
	if got, err := store.Exists(ctx, "queue"); err != nil || got {
		t.Fatalf("deleted list exists = %v, %v", got, err)
	}
	if got, err := store.ListPop(ctx, "queue"); err != nil || got != nil {
		t.Fatalf("pop from absent list = %v, %v", got, err)
	}
}

func TestRemoteStorageExpiryAndUpdateCallbacks(t *testing.T) {
	store := &remoteStorage{kv: &remoteMemoryKV{records: map[string]remoteMemoryRecord{}}}
	ctx := t.Context()
	key := "event"
	if err := store.Expire(ctx, key, time.Now().Add(time.Hour).Unix()); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expiry of absent record = %v", err)
	}
	if err := store.PutStream(ctx, key, []byte("old")); err != nil {
		t.Fatal(err)
	}
	if err := store.Expire(ctx, key, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := store.GetStream(ctx, key); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expired stream error = %v", err)
	}
	if err := store.Update(ctx, key, func(data []byte) ([]byte, error) {
		if data != nil {
			t.Fatalf("update saw expired bytes %q", data)
		}
		return []byte("new"), nil
	}); err != nil {
		t.Fatal(err)
	}
	stop := errors.New("reject rewrite")
	if err := store.Update(ctx, key, func(data []byte) ([]byte, error) {
		data[0] = 'X'
		return data, stop
	}); !errors.Is(err, stop) {
		t.Fatalf("update error = %v", err)
	}
	if got, err := store.Get(ctx, key); err != nil || string(got) != "new" {
		t.Fatalf("record after rejection = %q, %v", got, err)
	}
}

func TestRemoteStorageDistinguishesBadEnvelopesAndBackendFailures(t *testing.T) {
	kv := &remoteMemoryKV{records: map[string]remoteMemoryRecord{}}
	store := &remoteStorage{kv: kv}
	ctx := t.Context()
	kv.store("bad", []byte("{"))
	if _, err := store.Get(ctx, "bad"); err == nil || errors.Is(err, ErrNotFound) {
		t.Fatalf("bad envelope error = %v", err)
	}
	offline := errors.New("metadata store offline")
	kv.readErr = offline
	if _, err := store.Get(ctx, "absent"); !errors.Is(err, offline) {
		t.Fatalf("get while offline = %v", err)
	}
	if _, err := store.ListGet(ctx, "items", 0, 0); !errors.Is(err, offline) {
		t.Fatalf("list while offline = %v", err)
	}
	if err := store.Put(ctx, "absent", []byte("data")); !errors.Is(err, offline) {
		t.Fatalf("put while offline = %v", err)
	}
}

func TestRemoteStorageHonorsCancellationWhileWaitingToRetry(t *testing.T) {
	kv := &remoteMemoryKV{records: map[string]remoteMemoryRecord{}}
	store := &remoteStorage{kv: kv}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	kv.beforeWrite = func(key string) {
		kv.store(key, []byte(`{"data":"d2lubmVy","revision":"concurrent"}`))
		cancel()
	}
	err := store.Put(ctx, "key", []byte("loser"))
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled conflict = %v", err)
	}
	if got, err := store.Get(t.Context(), "key"); err != nil || string(got) != "winner" {
		t.Fatalf("cancel changed the concurrent value to %q (%v)", got, err)
	}
}
