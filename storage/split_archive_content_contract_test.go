package storage

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"slices"
	"strings"
	"testing"
)

func TestSplitBackupUsesCanonicalLogAndSkipsDeletedLegacyBodies(t *testing.T) {
	ctx := t.Context()
	source := newSplitBackupFixture(t, true)
	appendSplitTestLog(t, source, "sample", []byte("canonical content"))
	for key, data := range map[string]string{
		"job_logs:sample":       "obsolete content",
		"job_logs:gone":         "deleted content",
		"deleted_job_logs:gone": "{}",
	} {
		if err := source.meta.Put(ctx, key, []byte(data)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := JobLogAppend(ctx, source.meta, "chunked", 0, []byte("version one"), true, 100); err != nil {
		t.Fatal(err)
	}
	archive := exportSplitFixture(t, source)
	target := newSplitBackupFixture(t, false)
	result, err := ImportSplitFrom(ctx, target.meta, target.registry, bytes.NewReader(archive), SplitBackupOptions{Offline: true})
	if err != nil || result.LegacyChunks != 0 {
		t.Fatalf("noncanonical legacy body was exported: %+v, %v", result, err)
	}
	assertRestoredSample(t, target, []byte("canonical content"))
	data, manifest, err := JobLogRead(ctx, target.meta, "chunked", 0, 100)
	if err != nil || !manifest.Final || string(data) != "version one" {
		t.Fatalf("version-one log was lost: %q, %+v, %v", data, manifest, err)
	}
	if _, err := target.meta.Get(ctx, "job_logs:gone"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("deleted log body was restored: %v", err)
	}
}

func TestSplitExportRejectsUnreadableOrIncompleteLogMetadata(t *testing.T) {
	for _, tc := range []struct {
		name       string
		key        string
		data       string
		legacyBody bool
		want       string
	}{
		{"unrecognized manifest version", JobLogManifestKey("sample"), `{"format":8}`, false, "unsupported job log format"},
		{"malformed manifest", JobLogManifestKey("sample"), "{", false, "unexpected end of JSON input"},
		{"missing canonical legacy job", "jobs:unrelated", "{}", true, "requires a completed canonical job"},
		{"running canonical legacy job", "jobs:sample", `{"complete":false}`, true, "not a completed job"},
		{"unsealed v1 log", JobLogManifestKey("sample"), `{"format":1,"offset":0,"final":false}`, false, "is not sealed"},
		{"invalid expiry", "_expire/job_logs:sample", "absent timestamp", true, "invalid character"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			source := newSplitBackupFixture(t, true)
			if tc.legacyBody {
				if err := source.meta.PutStream(ctx, "job_logs:sample", []byte("old log")); err != nil {
					t.Fatal(err)
				}
			}
			if err := source.meta.Put(ctx, tc.key, []byte(tc.data)); err != nil {
				t.Fatal(err)
			}
			var out bytes.Buffer
			_, err := ExportSplitTo(ctx, source.meta, source.registry, &out, SplitBackupOptions{Offline: true})
			if err == nil || !strings.Contains(err.Error(), tc.want) || bytes.Contains(out.Bytes(), []byte(`"kind":"complete"`)) {
				t.Fatalf("inconsistent source produced a restorable archive: %v (want %q)", err, tc.want)
			}
		})
	}
}

func TestSplitRestoreRejectsCrossRecordLogInconsistencies(t *testing.T) {
	source := newSplitBackupFixture(t, true)
	appendSplitTestLog(t, source, "sample", []byte("saved log"))
	archive := exportSplitFixture(t, source)
	manifestKey := JobLogManifestKey("sample")
	for _, tc := range []struct {
		name string
		edit func([]splitArchiveRow, int) []splitArchiveRow
		want string
	}{
		{"root expiration", func(rows []splitArchiveRow, i int) []splitArchiveRow {
			rows[i].Expires = 1
			return rows
		}, "v2 log root cannot expire"},
		{"other namespace", func(rows []splitArchiveRow, i int) []splitArchiveRow {
			var root JobLogV2Root
			_ = json.Unmarshal(rows[i].Data, &root)
			root.Namespace = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
			rows[i].Data, _ = json.Marshal(root)
			return rows
		}, "invalid source log namespace"},
		{"wrong manifest version", func(rows []splitArchiveRow, i int) []splitArchiveRow {
			rows[i].Data = []byte(`{"format":77}`)
			return rows
		}, "unsupported job log format"},
		{"two log formats", func(rows []splitArchiveRow, _ int) []splitArchiveRow {
			return append(rows, splitArchiveRow{
				Kind: "legacy_log", Key: "sample", Final: true,
				SHA256: "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
			})
		}, "duplicate legacy and manifest log"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			modified := rewriteSplitArchive(t, archive, func(rows []splitArchiveRow) []splitArchiveRow {
				i := slices.IndexFunc(rows, func(row splitArchiveRow) bool { return row.Key == manifestKey })
				if i < 0 {
					t.Fatal("fixture did not contain manifest")
				}
				return tc.edit(rows, i)
			})
			assertSplitRestoreRemainsIncomplete(t, modified, tc.want)
		})
	}
}

func TestSplitRestoreReportsMissingCompletionAndMalformedRows(t *testing.T) {
	source := newSplitBackupFixture(t, true)
	archive := exportSplitFixture(t, source)
	header, _, found := bytes.Cut(archive, []byte("\n"))
	if !found {
		t.Fatal("fixture has no header line")
	}
	for _, tc := range []struct {
		name string
		body string
		want string
	}{
		{"header only", "", io.ErrUnexpectedEOF.Error()},
		{"incomplete JSON", "{\n", "unexpected EOF"},
		{"two rows on one line", "{}{}\n", "multiple values"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			corrupt := append(append(append([]byte{}, header...), '\n'), tc.body...)
			assertSplitRestoreRemainsIncomplete(t, corrupt, tc.want)
		})
	}
}
