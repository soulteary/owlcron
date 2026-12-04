package storage

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"strings"
	"testing"

	"github.com/soulteary/owlcron/blob"
)

var errSplitArchiveIO = errors.New("split archive I/O unavailable")

type splitRestoreBlobFault struct {
	blob.Store
	stage string
}

func (s splitRestoreBlobFault) Put(ctx context.Context, spec blob.Write, reader io.Reader) error {
	if strings.Contains(spec.Key, "/logs/") {
		if s.stage == "before upload" {
			return errSplitArchiveIO
		}
		if err := s.Store.Put(ctx, spec, reader); err != nil {
			return err
		}
		return errSplitArchiveIO
	}
	return s.Store.Put(ctx, spec, reader)
}

func (s splitRestoreBlobFault) Open(ctx context.Context, key string) (io.ReadCloser, error) {
	if s.stage == "unverified upload" && strings.Contains(key, "/logs/") {
		return io.NopCloser(strings.NewReader("bytes differ from archive")), nil
	}
	return s.Store.Open(ctx, key)
}

func TestSplitRestoreReconcilesOnlyVerifiableBlobWriteFailures(t *testing.T) {
	source := newSplitBackupFixture(t, true)
	payload := []byte("content saved in the archive")
	appendSplitTestLog(t, source, "sample", payload)
	archive := exportSplitFixture(t, source)
	for _, mode := range []string{"before upload", "unverified upload", "lost reply"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			target := newSplitBackupFixture(t, false)
			store := target.registry.stores["logs"]
			target.registry.stores["logs"] = splitRestoreBlobFault{store, mode}
			defer func() { target.registry.stores["logs"] = store }()
			stage := t.TempDir()
			result, err := ImportSplitFrom(ctx, target.meta, target.registry, bytes.NewReader(archive), SplitBackupOptions{Offline: true, TempDir: stage})
			if files, readErr := os.ReadDir(stage); readErr != nil || len(files) != 0 {
				t.Fatalf("restore left staged files after returning: %v, %v", files, readErr)
			}
			if mode == "lost reply" {
				if err != nil || result.Objects == 0 {
					t.Fatalf("committed bytes were not reconciled: %+v, %v", result, err)
				}
				assertRestoredSample(t, target, payload)
				return
			}
			if !errors.Is(err, errSplitArchiveIO) {
				t.Fatalf("unverified write advanced restore: %+v, %v", result, err)
			}
			if layout, err := LoadStorageLayout(ctx, target.meta); err != nil || layout.Phase != "restoring" {
				t.Fatalf("failed restore became ready: %+v, %v", layout, err)
			}
		})
	}
}

func assertRestoredSample(t *testing.T, target *splitBackupFixture, want []byte) {
	t.Helper()
	ctx := t.Context()
	layout, err := ValidateStorageLayout(ctx, target.meta, target.registry)
	if err != nil {
		t.Fatal(err)
	}
	r, err := NewJobLogRepository(target.meta, target.registry.Stores(), JobLogRepositoryOptions{Namespace: layout.NamespaceID, WriteStore: "logs", WriteFormat: 2})
	if err != nil {
		t.Fatal(err)
	}
	data, m, err := r.Read(ctx, "sample", 0, len(want))
	if err != nil || !m.Final || !bytes.Equal(data, want) {
		t.Fatalf("restored sample = %q, %+v, %v", data, m, err)
	}
}

func TestSplitRestoreHandlesFinalPublicationAcknowledgement(t *testing.T) {
	source := newSplitBackupFixture(t, true)
	appendSplitTestLog(t, source, "sample", []byte("ready log"))
	archive := exportSplitFixture(t, source)
	for _, tc := range []struct {
		mode  string
		phase string
		want  error
	}{
		{"before commit", "restoring", errMigrationBackend},
		{"lost reply", "ready", nil},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			ctx := t.Context()
			f := newSplitBackupFixture(t, false)
			store := &migrationRecoveryTarget{FilesystemStorage: f.meta, switchMode: tc.mode}
			res, err := ImportSplitFrom(ctx, store, f.registry, bytes.NewReader(archive), SplitBackupOptions{Offline: true})
			if !errors.Is(err, tc.want) || res.Objects == 0 {
				t.Fatalf("restore publication: %+v, %v, expect %v", res, err, tc.want)
			}
			layout, err := LoadStorageLayout(ctx, f.meta)
			if err != nil || layout.Phase != tc.phase {
				t.Fatalf("unexpected persisted phase: %+v, %v", layout, err)
			}
		})
	}
}

type splitArchiveFailingWriter struct {
	bytes.Buffer
	kind string
}

func (w *splitArchiveFailingWriter) Write(data []byte) (int, error) {
	row, err := decodeArchiveRow(data)
	if err != nil {
		return 0, err
	}
	if row.Kind == w.kind {
		return 0, errSplitArchiveIO
	}
	return w.Buffer.Write(data)
}

func TestSplitExportPreservesSourceWhenAnyArchiveRowFails(t *testing.T) {
	source := newSplitBackupFixture(t, true)
	appendSplitTestLog(t, source, "sample", []byte("readable v2"))
	if err := source.meta.Put(t.Context(), "jobs:legacy", []byte(`{"complete":true}`)); err != nil {
		t.Fatal(err)
	}
	if err := source.meta.PutStream(t.Context(), "job_logs:legacy", []byte("readable legacy")); err != nil {
		t.Fatal(err)
	}
	for _, stage := range []string{"header", "record", "object", "legacy_log", "complete"} {
		t.Run(stage, func(t *testing.T) {
			writer := &splitArchiveFailingWriter{kind: stage}
			res, err := ExportSplitTo(t.Context(), source.meta, source.registry, writer, SplitBackupOptions{Offline: true})
			if !errors.Is(err, errSplitArchiveIO) || bytes.Contains(writer.Bytes(), []byte(`"kind":"complete"`)) {
				t.Fatalf("failed write published a complete archive: %+v, %v", res, err)
			}
			assertRestoredSample(t, source, []byte("readable v2"))
		})
	}
}
