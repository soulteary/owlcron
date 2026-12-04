package storage

import (
	"bytes"
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

func TestLegacyJobLogDoesNotReportDamagedChunksAsEndOfFile(t *testing.T) {
	cases := []struct {
		name  string
		chunk jobLogChunk
		raw   []byte
		want  string
	}{
		{name: "short chunk", chunk: jobLogChunk{Data: []byte("x")}, want: "incomplete committed job log"},
		{name: "oversized chunk", chunk: jobLogChunk{Data: bytes.Repeat([]byte("x"), JobLogChunkSize+1)}, want: "oversized log chunk"},
		{name: "deleted chunk", chunk: jobLogChunk{Deleted: true}, want: "job log deleted"},
		{name: "invalid JSON", raw: []byte("{"), want: "unexpected end"},
	}
	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			store := newTransactionFixture(t)
			const id = "retained"
			if _, err := JobLogAppend(t.Context(), store, id, 0, []byte("original"), true, 100); err != nil {
				t.Fatal(err)
			}
			key := jobLogPrefix(id) + strings.Repeat("0", 20)
			data := tt.raw
			if data == nil {
				data = encodeLegacyChunk(t, tt.chunk)
			}
			if err := store.Put(t.Context(), key, data); err != nil {
				t.Fatal(err)
			}
			read, state, err := JobLogRead(t.Context(), store, id, 0, 25)
			if len(read) != 0 || err == nil || !strings.Contains(err.Error(), tt.want) || state.Offset != 8 || !state.Final {
				t.Fatalf("damaged log result = %q, %+v, %v", read, state, err)
			}
			if actual, err := store.Get(t.Context(), key); err != nil || !bytes.Equal(actual, data) {
				t.Fatalf("rejected read modified its input: %v", err)
			}
		})
	}
}

func encodeLegacyChunk(t *testing.T, chunk jobLogChunk) []byte {
	t.Helper()
	data, err := json.Marshal(chunk)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func TestLegacyPendingAppendCannotBeSealedWithoutItsReservedBytes(t *testing.T) {
	store := &logFaultStore{FilesystemStorage: historyStore(t), failManifest: true}
	ctx := t.Context()
	const id = "pending"
	const data = "recoverable"
	if _, err := JobLogAppend(ctx, store, id, 0, []byte(data), false, 100); err == nil {
		t.Fatal("fixture did not leave an uncommitted append")
	}
	if _, err := JobLogAppend(ctx, store, id, 0, nil, true, 100); !errors.Is(err, ErrConflict) {
		t.Fatalf("pending append was prematurely sealed: %v", err)
	}
	if _, err := JobLogAppend(ctx, store, id, 0, []byte("different"), true, 100); !errors.Is(err, ErrConflict) {
		t.Fatalf("different input replaced pending append: %v", err)
	}
	if state, err := JobLogInfo(ctx, store, id); err != nil || state.Final || state.Offset != 0 || state.PendingEnd != int64(len(data)) {
		t.Fatalf("failed replay changed reservation: %+v, %v", state, err)
	}
	if _, err := JobLogAppend(ctx, store, id, 0, []byte(data), true, 100); err != nil {
		t.Fatal(err)
	}
	read, state, err := JobLogRead(ctx, store, id, 0, 100)
	if err != nil || string(read) != data || !state.Final || state.PendingEnd != 0 {
		t.Fatalf("same append did not recover: %q, %+v, %v", read, state, err)
	}
}

func TestLegacyJobLogRequiresBoundedReadAndAtomicAppendCapabilities(t *testing.T) {
	core := newTransactionFixture(t)
	view := struct{ Storage }{core}
	ctx := t.Context()
	if _, _, err := JobLogRead(ctx, view, "unmanifested", 0, 100); !errors.Is(err, ErrUnsupported) {
		t.Fatalf("legacy read on a backend without bounded ranges: %v", err)
	}
	if _, _, err := JobLogRead(ctx, core, "unmanifested", -1, 100); err == nil || !strings.Contains(err.Error(), "invalid job log range") {
		t.Fatalf("out-of-bounds unmanifested read: %v", err)
	}
	if _, err := JobLogAppend(ctx, view, "unmanifested", 0, []byte("bytes"), true, 100); !errors.Is(err, ErrUnsupported) {
		t.Fatalf("append on a backend without atomic updates: %v", err)
	}
	if _, err := JobLogInfo(ctx, core, "unmanifested"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("rejected operations created an entry: %v", err)
	}
}
