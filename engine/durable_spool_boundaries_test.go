package engine

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/soulteary/owlcron/blob"
	"github.com/soulteary/owlcron/storage"
	"github.com/soulteary/owlcron/types"
	"go.uber.org/zap"
)

func TestRecoverySpoolRejectsSpecialFilesAndResumesAfterRemoval(t *testing.T) {
	root := t.TempDir()
	budget := newNodeSpoolBudget(100, 60, []string{root})
	fifo := filepath.Join(root, "fifo")
	if err := syscall.Mkfifo(fifo, 0600); err != nil {
		t.Fatal(err)
	}
	assertRejected := func(err error) {
		t.Helper()
		if err == nil || !strings.Contains(err.Error(), "nonregular recovery spool entry") {
			t.Fatalf("unsafe inventory got %v", err)
		}
	}
	assertRejected(budget.admit())
	assertRejected(budget.refresh(t.Context()))
	if err := os.Remove(fifo); err != nil {
		t.Fatal(err)
	}
	if err := budget.refresh(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := budget.admit(); err != nil {
		t.Fatalf("removed special file still blocked admission: %v", err)
	}
}

type shortSpoolDestination struct{}

func (shortSpoolDestination) Write(p []byte) (int, error) { return len(p) - 1, nil }

func TestRecoverySpoolReportsShortWritesAndTracksAcceptedBytes(t *testing.T) {
	budget := newNodeSpoolBudget(100, 60, []string{t.TempDir()})
	writer := &spoolLogWriter{budget: budget, dest: shortSpoolDestination{}}
	if n, err := writer.Write([]byte("test")); n != 3 || !errors.Is(err, io.ErrShortWrite) {
		t.Fatalf("partial write returned %d, %v", n, err)
	}
	if used, _, blocked := budget.snapshot(); used != 3 || blocked {
		t.Fatalf("partial write retained %d bytes, blocked=%t", used, blocked)
	}
}

func TestRecoverySpoolReplacementNeverOverwritesDirectoriesOrLeavesTemporaryFiles(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(dir, "existing")
	if err := os.Mkdir(target, 0700); err != nil {
		t.Fatal(err)
	}
	e := jobTestEngine(t)
	e.spoolBudget = newNodeSpoolBudget(100, 60, []string{dir})
	if err := e.writeSpoolFile(target, []byte("data"), ".recovery-*"); err == nil || !strings.Contains(err.Error(), "nonregular recovery record") {
		t.Fatalf("invalid recovery target returned %v", err)
	}
	if err := replaceSpoolFile(target, []byte("data"), ".recovery-*"); err == nil {
		t.Fatal("atomic replacement accepted a directory")
	}
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 1 || !entries[0].IsDir() {
		t.Fatalf("failed replacement left temporary files: %v, %v", entries, err)
	}
	blocked := filepath.Join(dir, "not-a-parent")
	if err := os.WriteFile(blocked, []byte("keep"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := replaceSpoolFile(filepath.Join(blocked, "entry"), []byte("data"), ".recovery-*"); err == nil {
		t.Fatal("atomic replacement accepted a file as its parent")
	}
	if raw, err := os.ReadFile(blocked); err != nil || string(raw) != "keep" {
		t.Fatalf("atomic replacement changed an unrelated file: %q, %v", raw, err)
	}
}

func TestSplitLogCollectionResetsInvalidCursorAndSkipsAnOverlappingPass(t *testing.T) {
	e := splitTestEngine(t)
	store := e.blobStores.WriteStoreID()
	e.config.JobLogStorage.GCBatchSize = 1
	e.blobGCCursors[store] = "expired cursor"
	e.blobGCMu.Lock()
	err := e.collectLogObjects(t.Context())
	e.blobGCMu.Unlock()
	if err != nil || e.blobGCCursors[store] != "expired cursor" {
		t.Fatalf("overlapping collector modified the cursor: %q, %v", e.blobGCCursors[store], err)
	}
	if err := e.collectLogObjects(t.Context()); !errors.Is(err, blob.ErrInvalidCursor) || e.blobGCCursors[store] != "" {
		t.Fatalf("invalid inventory cursor got %q, %v", e.blobGCCursors[store], err)
	}
	if err := e.collectLogObjects(t.Context()); err != nil {
		t.Fatalf("collector could not restart safely: %v", err)
	}
}

type rejectedBlobDelete struct {
	blob.Store
}

var errBlobDelete = errors.New("object deletion unavailable")

func (rejectedBlobDelete) Delete(context.Context, string) error { return errBlobDelete }

func TestSplitLogDeletionCountsStorageErrorsOnlyOnce(t *testing.T) {
	e := splitTestEngine(t)
	store, err := e.blobStores.Store(e.blobStores.WriteStoreID())
	if err != nil {
		t.Fatal(err)
	}
	observed := &observedBlobStore{Store: rejectedBlobDelete{store}, stats: &e.splitStats}
	before := e.MetricsSnapshot().BlobErrorTotal
	if err := observed.Delete(t.Context(), "retired"); !errors.Is(err, errBlobDelete) {
		t.Fatalf("object deletion hid the backend error: %v", err)
	}
	if got := e.MetricsSnapshot().BlobErrorTotal; got != before+1 {
		t.Fatalf("failed delete changed error counter from %d to %d", before, got)
	}
}

func TestSplitStorageRetainsTheLegacyRootWhenBlobConfigurationIsInvalid(t *testing.T) {
	cfg := splitTestConfig(t)
	initializeSplitTestConfig(t, cfg)
	broken := *cfg
	broken.BlobStorage = &types.BlobStorageConfig{WriteStore: "unknown", Stores: cfg.BlobStorage.Stores}
	if _, err := NewEngine(&broken, zap.NewNop()); err == nil {
		t.Fatal("invalid write-store mapping was accepted")
	}
	meta, err := storage.OpenConfiguredMetadata(cfg)
	if err != nil {
		t.Fatal(err)
	}
	layout, err := storage.LoadStorageLayout(t.Context(), meta)
	if err != nil || layout.Phase != "ready" {
		t.Fatalf("failed startup changed the original root: %+v, %v", layout, err)
	}
}
