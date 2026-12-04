package storage

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
)

func TestSplitRestoreRejectsInvalidHeadersBeforeCreatingLayout(t *testing.T) {
	source := newSplitBackupFixture(t, true)
	valid := exportSplitFixture(t, source)
	wrongFormat := rewriteSplitArchive(t, valid, func(rows []splitArchiveRow) []splitArchiveRow {
		rows[0].Format = "future-backup-format"
		return rows
	})
	invalidNamespace := rewriteSplitArchive(t, valid, func(rows []splitArchiveRow) []splitArchiveRow {
		rows[0].Namespace = strings.Repeat("x", 32)
		return rows
	})
	for _, tc := range []struct {
		name    string
		archive []byte
		offline bool
		want    string
	}{
		{"offline acknowledgement", valid, false, "requires --offline"},
		{"unterminated header", []byte(`{"kind":"header"}`), true, "unexpected EOF"},
		{"unknown format", wrongFormat, true, "invalid split backup header"},
		{"nonhex namespace", invalidNamespace, true, "invalid source namespace"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			target := newSplitBackupFixture(t, false)
			_, err := ImportSplitFrom(t.Context(), target.meta, target.registry, bytes.NewReader(tc.archive), SplitBackupOptions{Offline: tc.offline})
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("restore error = %v, want %q", err, tc.want)
			}
			if _, err := target.meta.Get(t.Context(), StorageLayoutKey); !errors.Is(err, ErrNotFound) {
				t.Fatalf("invalid header created a layout: %v", err)
			}
		})
	}
}

func TestSplitRestoreRejectsInvalidStagedMetadata(t *testing.T) {
	source := newSplitBackupFixture(t, true)
	if err := source.meta.Put(t.Context(), "jobs:sample", []byte(`{"id":"sample","complete":true}`)); err != nil {
		t.Fatal(err)
	}
	archive := exportSplitFixture(t, source)
	for _, tc := range []struct {
		name string
		edit func([]splitArchiveRow, int) []splitArchiveRow
		want string
	}{
		{"missing layout", func(rows []splitArchiveRow, i int) []splitArchiveRow {
			return slices.Delete(rows, i, i+1)
		}, "missing its source storage layout"},
		{"expiring layout", func(rows []splitArchiveRow, i int) []splitArchiveRow {
			rows[i].Expires = 1
			return rows
		}, "invalid archived layout"},
		{"duplicate layout", func(rows []splitArchiveRow, i int) []splitArchiveRow {
			return append(rows, rows[i])
		}, "duplicate or unwritable metadata record"},
		{"obsolete metadata entry", func(rows []splitArchiveRow, i int) []splitArchiveRow {
			return append(rows, splitArchiveRow{Kind: "record", Key: "global/readiness_probe", Data: []byte("{}")})
		}, "invalid split metadata record"},
		{"unsupported row kind", func(rows []splitArchiveRow, i int) []splitArchiveRow {
			return append(rows, splitArchiveRow{Kind: "future-row"})
		}, "unknown split archive row"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			changed := rewriteSplitArchive(t, archive, func(rows []splitArchiveRow) []splitArchiveRow {
				index := slices.IndexFunc(rows, func(row splitArchiveRow) bool { return row.Key == StorageLayoutKey })
				if index < 0 {
					t.Fatal("fixture is missing its storage layout row")
				}
				return tc.edit(rows, index)
			})
			assertSplitRestoreRemainsIncomplete(t, changed, tc.want)
		})
	}
}

func TestSplitRestoreRejectsInvalidLegacyLogFragments(t *testing.T) {
	source := newSplitBackupFixture(t, true)
	payload := bytes.Repeat([]byte{'x'}, JobLogChunkSize+1)
	if err := source.meta.Put(t.Context(), "job_logs:legacy", payload); err != nil {
		t.Fatal(err)
	}
	if err := source.meta.Put(t.Context(), "jobs:legacy", []byte(`{"id":"legacy","complete":true}`)); err != nil {
		t.Fatal(err)
	}
	archive := exportSplitFixture(t, source)
	for _, tc := range []struct {
		name string
		edit func([]splitArchiveRow, int) []splitArchiveRow
		want string
	}{
		{"checksum", func(rows []splitArchiveRow, i int) []splitArchiveRow {
			rows[i].SHA256 = strings.Repeat("0", 64)
			return rows
		}, "legacy log fragment checksum mismatch"},
		{"premature completion", func(rows []splitArchiveRow, i int) []splitArchiveRow {
			rows[i].Final = true
			return rows
		}, "invalid legacy log fragment"},
		{"missing initial fragment", func(rows []splitArchiveRow, i int) []splitArchiveRow {
			return slices.Delete(rows, i, i+1)
		}, "legacy log does not start at offset zero"},
		{"duplicate initial fragment", func(rows []splitArchiveRow, i int) []splitArchiveRow {
			return slices.Insert(rows, i, rows[i])
		}, "out-of-order legacy log fragment"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			changed := rewriteSplitArchive(t, archive, func(rows []splitArchiveRow) []splitArchiveRow {
				index := slices.IndexFunc(rows, func(row splitArchiveRow) bool { return row.Kind == "legacy_log" })
				if index < 0 {
					t.Fatal("fixture is missing its legacy log fragments")
				}
				return tc.edit(rows, index)
			})
			assertSplitRestoreRemainsIncomplete(t, changed, tc.want)
		})
	}
}

func assertSplitRestoreRemainsIncomplete(t *testing.T, archive []byte, want string) {
	t.Helper()
	target := newSplitBackupFixture(t, false)
	_, err := ImportSplitFrom(t.Context(), target.meta, target.registry, bytes.NewReader(archive), SplitBackupOptions{Offline: true})
	if err == nil || !strings.Contains(err.Error(), want) {
		t.Fatalf("restore error = %v, want %q", err, want)
	}
	layout, err := LoadStorageLayout(t.Context(), target.meta)
	if err != nil || layout.Phase != "restoring" {
		t.Fatalf("failed restore layout = %+v, %v, want restoring", layout, err)
	}
}

type shortBackupWriter struct {
	bytes.Buffer
}

func (w *shortBackupWriter) Write(data []byte) (int, error) {
	return w.Buffer.Write(data[:len(data)-1])
}

func TestSplitExportReturnsShortWriteAndKeepsSourceReadable(t *testing.T) {
	source := newSplitBackupFixture(t, true)
	appendSplitTestLog(t, source, "finished", []byte("job completed"))
	out := &shortBackupWriter{}
	_, err := ExportSplitTo(t.Context(), source.meta, source.registry, out, SplitBackupOptions{Offline: true})
	if !errors.Is(err, io.ErrShortWrite) {
		t.Fatalf("export error = %v, want short write", err)
	}
	if strings.Contains(out.String(), `"kind":"complete"`) {
		t.Fatal("incomplete export contains a completion row")
	}
	layout, err := LoadStorageLayout(t.Context(), source.meta)
	if err != nil || !reflect.DeepEqual(layout, source.layout) {
		t.Fatalf("short write changed source layout from %+v to %+v (%v)", source.layout, layout, err)
	}
	got, _, err := source.repo.Read(t.Context(), "finished", 0, 32)
	if err != nil || string(got) != "job completed" {
		t.Fatalf("short write changed source log to %q (%v)", got, err)
	}
}

func TestSplitRestoreDoesNotStartWhenStagingDirectoryIsMissing(t *testing.T) {
	source := newSplitBackupFixture(t, true)
	target := newSplitBackupFixture(t, false)
	archive := exportSplitFixture(t, source)
	missing := filepath.Join(t.TempDir(), "absent")
	_, err := ImportSplitFrom(t.Context(), target.meta, target.registry, bytes.NewReader(archive), SplitBackupOptions{Offline: true, TempDir: missing})
	if !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("restore error = %v, want missing staging directory", err)
	}
	layout, err := LoadStorageLayout(t.Context(), target.meta)
	if err != nil || layout.Phase != "restoring" {
		t.Fatalf("failed restore layout = %+v, %v", layout, err)
	}
	if layout.NamespaceID == source.layout.NamespaceID {
		t.Fatal("restore reused the source namespace")
	}
}

func TestSplitRestoreChecksTerminalCounts(t *testing.T) {
	source := newSplitBackupFixture(t, true)
	archive := exportSplitFixture(t, source)
	lines := bytes.SplitAfter(archive, []byte("\n"))
	last := len(lines) - 2
	row, err := decodeArchiveRow(lines[last])
	if err != nil || row.Counts == nil {
		t.Fatalf("terminal counts = %+v, %v", row, err)
	}
	row.Counts.Records++
	var terminal bytes.Buffer
	writer := &splitArchiveWriter{w: &terminal}
	if err := writer.row(row, false); err != nil {
		t.Fatal(err)
	}
	lines[last] = terminal.Bytes()
	assertSplitRestoreRemainsIncomplete(t, bytes.Join(lines, nil), "terminal checksum or counts mismatch")
}

func TestBackupKeyWalkReturnsVisitorErrors(t *testing.T) {
	fixture := newSplitBackupFixture(t, false)
	root := fixture.meta.baseDir
	if err := fixture.meta.Put(t.Context(), "global/settings", []byte("{}")); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{".checkpoint.json", "bootstrap-admin.json", "notes.txt", "job-history.list"} {
		if err := os.WriteFile(filepath.Join(root, name), []byte("fixture"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	var keys []string
	if err := walkBackupKeys(t.Context(), fixture.meta, func(key string) error {
		keys = append(keys, key)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	slices.Sort(keys)
	if !slices.Equal(keys, []string{"global/settings", "job-history"}) {
		t.Fatalf("metadata inventory = %v", keys)
	}

	stopped := errors.New("inventory consumer stopped")
	err := walkBackupKeys(t.Context(), fixture.meta, func(key string) error {
		return fmt.Errorf("visit %s: %w", key, stopped)
	})
	if !errors.Is(err, stopped) {
		t.Fatalf("key walk error = %v, want visitor error", err)
	}
}

func TestStorageCopyPreflightRequiresQuiescenceAndReadableLogs(t *testing.T) {
	source := newSplitBackupFixture(t, true)
	appendSplitTestLog(t, source, "complete", []byte("checked contents"))
	if err := PreflightStorageCopy(t.Context(), source.meta, source.registry, true); err != nil {
		t.Fatalf("completed source rejected: %v", err)
	}
	if err := PreflightStorageCopy(t.Context(), source.meta, source.registry, false); err == nil || !strings.Contains(err.Error(), "offline operation") {
		t.Fatalf("preflight without acknowledgement = %v", err)
	}
	for _, row := range []struct{ key, value, want string }{
		{"global/master_lease", "{", "invalid leadership lease"},
		{"active_jobs", "{", "invalid active job index"},
		{"active_jobs", `[{"id":"running"}]`, "source still has active jobs"},
	} {
		if err := source.meta.Put(t.Context(), row.key, []byte(row.value)); err != nil {
			t.Fatal(err)
		}
		err := PreflightStorageCopy(t.Context(), source.meta, source.registry, true)
		if err == nil || !strings.Contains(err.Error(), row.want) {
			t.Fatalf("preflight with %s=%s = %v, want %q", row.key, row.value, err, row.want)
		}
		if err := source.meta.Delete(t.Context(), row.key); err != nil {
			t.Fatal(err)
		}
	}
}

func TestStorageCopyPreflightAcceptsLegacyAndRejectsUninitializedSplit(t *testing.T) {
	fixture := newSplitBackupFixture(t, false)
	if err := fixture.meta.Put(t.Context(), "global/settings", []byte("{}")); err != nil {
		t.Fatal(err)
	}
	if err := PreflightStorageCopy(t.Context(), fixture.meta, nil, true); err != nil {
		t.Fatalf("legacy source rejected: %v", err)
	}
	if err := PreflightStorageCopy(t.Context(), fixture.meta, fixture.registry, true); err == nil {
		t.Fatal("preflight accepted split storage with no layout")
	}
}
