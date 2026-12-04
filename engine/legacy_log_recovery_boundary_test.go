package engine

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/soulteary/owlcron/storage"
)

func TestLegacyInlineLogCannotResolvePendingAppendWithShorterSnapshot(t *testing.T) {
	e := jobTestEngine(t)
	ctx := t.Context()
	base := e.storage
	fault := &queueFailureStorage{Storage: base}
	e.storage = fault

	const id = "pending-inline"
	const prefix = "first line\n"
	const suffix = "second line\n"
	if _, err := e.jobLogAppend(ctx, id, 0, []byte(prefix), false, 100); err != nil {
		t.Fatal(err)
	}
	fault.fail("job_log_chunks/")
	if _, err := e.jobLogAppend(ctx, id, int64(len(prefix)), []byte(suffix), false, 100); err == nil {
		t.Fatal("fixture did not leave a pending chunk")
	}
	fault.fail("")
	if err := e.writeJobLog(ctx, id, []byte(prefix+"part")); !errors.Is(err, storage.ErrConflict) {
		t.Fatalf("short snapshot advanced reservation: %v", err)
	}
	info, err := e.jobLogInfo(ctx, id)
	if err != nil || info.Offset != int64(len(prefix)) || info.PendingEnd != int64(len(prefix+suffix)) || info.Final {
		t.Fatalf("failed replay modified committed log: %+v, %v", info, err)
	}
	if err := e.writeJobLog(ctx, id, []byte(prefix+suffix)); err != nil {
		t.Fatal(err)
	}
	got, total, err := e.ReadJobLogRange(ctx, id, 0, 100)
	if err != nil || string(got) != prefix+suffix || total != int64(len(prefix+suffix)) {
		t.Fatalf("exact snapshot did not recover pending log: %q, %d, %v", got, total, err)
	}
}

var errInlineChunkUnavailable = errors.New("committed log chunk unavailable")

type unreadableInlineChunkStore struct {
	*queueFailureStorage
}

func (s unreadableInlineChunkStore) Get(ctx context.Context, key string) ([]byte, error) {
	if strings.HasPrefix(key, "job_log_chunks/") {
		return nil, errInlineChunkUnavailable
	}
	return s.Storage.Get(ctx, key)
}

func TestLegacyInlineLogDoesNotReplaceUnreadableOrOversizedContent(t *testing.T) {
	e := jobTestEngine(t)
	ctx := t.Context()
	e.config.JobLogHardMaxSize = 64
	const id = "retained-inline"
	const prefix = "committed"
	if _, err := e.jobLogAppend(ctx, id, 0, []byte(prefix), false, 64); err != nil {
		t.Fatal(err)
	}
	meta := e.storage
	e.storage = unreadableInlineChunkStore{&queueFailureStorage{Storage: meta}}
	if err := e.writeJobLog(ctx, id, []byte(prefix+"-append")); !errors.Is(err, errInlineChunkUnavailable) {
		t.Fatalf("unreadable prefix returned %v", err)
	}
	e.storage = meta
	if err := e.writeJobLog(ctx, id, []byte(strings.Repeat("x", 65))); !errors.Is(err, storage.ErrJobLogLimit) {
		t.Fatalf("oversized snapshot returned %v", err)
	}
	got, total, err := e.ReadJobLogRange(ctx, id, 0, 100)
	if err != nil || string(got) != prefix || total != int64(len(prefix)) {
		t.Fatalf("rejected writes modified existing log: %q, %d, %v", got, total, err)
	}
}
