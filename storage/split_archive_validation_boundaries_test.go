package storage

import (
	"bytes"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestSplitRestoreRejectsInvalidAndDuplicateArchiveObjects(t *testing.T) {
	source := newSplitBackupFixture(t, true)
	appendSplitTestLog(t, source, "sample", []byte("persisted log"))
	archive := exportSplitFixture(t, source)
	for _, tt := range []struct {
		name string
		edit func([]splitArchiveRow, int) []splitArchiveRow
		want string
	}{
		{"missing store", func(rows []splitArchiveRow, i int) []splitArchiveRow {
			rows[i].StoreID = ""
			return rows
		}, "invalid archive object"},
		{"wrong body length", func(rows []splitArchiveRow, i int) []splitArchiveRow {
			rows[i].Size++
			return rows
		}, "invalid archive object"},
		{"wrong namespace", func(rows []splitArchiveRow, i int) []splitArchiveRow {
			_, suffix, _ := strings.Cut(rows[i].Key, "/")
			rows[i].Key = strings.Repeat("f", 32) + "/" + suffix
			return rows
		}, "invalid archive object"},
		{"invalid object name", func(rows []splitArchiveRow, i int) []splitArchiveRow {
			rows[i].Key = rows[0].Namespace + "/unexpected"
			return rows
		}, "invalid"},
		{"duplicate object", func(rows []splitArchiveRow, i int) []splitArchiveRow {
			return slices.Insert(rows, i, rows[i])
		}, "duplicate archive object identity"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			data := rewriteSplitArchive(t, archive, func(rows []splitArchiveRow) []splitArchiveRow {
				index := slices.IndexFunc(rows, func(row splitArchiveRow) bool { return row.Kind == "object" })
				if index < 0 {
					t.Fatal("fixture has no object row")
				}
				return tt.edit(rows, index)
			})
			assertSplitRestoreRemainsIncomplete(t, data, tt.want)
		})
	}
}

func TestSplitRestoreLeavesMetadataInactiveWhenStagingDirectoryCannotOpen(t *testing.T) {
	source := newSplitBackupFixture(t, true)
	appendSplitTestLog(t, source, "sample", []byte("persisted log"))
	archive := exportSplitFixture(t, source)
	target := newSplitBackupFixture(t, false)
	taken := filepath.Join(t.TempDir(), "archive-stage")
	if err := os.WriteFile(taken, []byte("previous file"), 0600); err != nil {
		t.Fatal(err)
	}
	res, err := ImportSplitFrom(t.Context(), target.meta, target.registry, bytes.NewReader(archive), SplitBackupOptions{Offline: true, TempDir: taken})
	if err == nil || res.Objects != 0 || res.Records != 0 {
		t.Fatalf("restore continued without an available staging directory: %+v, %v", res, err)
	}
	if data, err := os.ReadFile(taken); err != nil || string(data) != "previous file" {
		t.Fatalf("failed restore changed the staging path: %q, %v", data, err)
	}
	if _, err := ValidateStorageLayout(t.Context(), target.meta, target.registry); !errors.Is(err, ErrStorageLayoutNotReady) {
		t.Fatalf("partially initialized target became ready: %v", err)
	}
}

func TestLegacyS3ExpiryInspectionReportsMalformedEnvelopes(t *testing.T) {
	for _, tc := range []struct {
		name, body, want string
	}{
		{"too short", `{}`, "invalid legacy log envelope"},
		{"invalid metadata", `{"data":"YWJj","revision":`, "unexpected end"},
		{"noncanonical long envelope", `{"revision":"retained","data":"` + strings.Repeat("a", 8192) + `"}`, ErrUnsupported.Error()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := legacyEnvelopeStorage(t, tc.body, nil)
			err := requirePermanentLegacyLog(t.Context(), store, "sample")
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("legacy expiry inspection error = %v, want %q", err, tc.want)
			}
		})
	}
}

func TestLegacyS3ExpiryInspectionRejectsInconsistentRanges(t *testing.T) {
	store := legacyEnvelopeStorage(t, `{"data":"YWJj","revision":"retained"}`, func(response *http.Response) {
		response.Header.Del("Content-Range")
	})
	err := requirePermanentLegacyLog(t.Context(), store, "sample")
	if !errors.Is(err, ErrUnsupported) || !strings.Contains(err.Error(), "ignored bounded Range") {
		t.Fatalf("legacy expiry read accepted an inconsistent range: %v", err)
	}
}

func TestS3BackupInventoryPropagatesVisitorFailureAndStops(t *testing.T) {
	const contents = "<ListBucketResult><IsTruncated>false</IsTruncated>" +
		"<Contents><Key>tenant/jobs:first</Key></Contents>" +
		"<Contents><Key>tenant/jobs:second</Key></Contents></ListBucketResult>"
	store, reads := s3ArchiveInventoryFixture(t, contents, nil)
	failure := errors.New("archive no longer writable")
	var visited []string
	err := walkBackupKeys(t.Context(), store, func(key string) error {
		visited = append(visited, key)
		return failure
	})
	if !errors.Is(err, failure) || !slices.Equal(visited, []string{"jobs:first"}) || len(*reads) != 0 {
		t.Fatalf("inventory after visitor failure = %v, object reads %v, error %v", visited, *reads, err)
	}
}

func TestS3BackupInventoryRejectsInvalidInventoryKeys(t *testing.T) {
	const contents = "<ListBucketResult><IsTruncated>false</IsTruncated>" +
		"<Contents><Key>tenant/jobs//invalid</Key></Contents></ListBucketResult>"
	store, reads := s3ArchiveInventoryFixture(t, contents, nil)
	err := walkBackupKeys(t.Context(), store, func(key string) error {
		t.Fatalf("invalid inventory key reached the visitor: %q", key)
		return nil
	})
	if err == nil || !strings.Contains(err.Error(), "invalid storage key") || len(*reads) != 0 {
		t.Fatalf("invalid inventory key = %v, object reads %v", err, *reads)
	}
}
