package storage

import (
	"fmt"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

type inventoryResponse struct {
	status int
	body   string
}

func s3ArchiveInventoryFixture(t *testing.T, contents string, replies map[string]inventoryResponse) (*S3Storage, *[]string) {
	t.Helper()
	reads := []string{}
	rt := s3SDKRoundTripFunc(func(req *http.Request) (*http.Response, error) {
		reply := inventoryResponse{status: http.StatusOK, body: contents}
		contentType := "application/xml"
		if req.URL.Query().Get("list-type") != "2" {
			reads = append(reads, req.URL.Path)
			var found bool
			reply, found = replies[req.URL.Path]
			if !found {
				return nil, fmt.Errorf("unexpected inventory object read %s", req.URL.Path)
			}
			if reply.status == http.StatusOK {
				contentType = "application/octet-stream"
			}
		}
		headers := http.Header{}
		headers.Set("Content-Type", contentType)
		headers.Set("Etag", `"retained"`)
		headers.Set("Content-Length", strconv.Itoa(len(reply.body)))
		headers.Set("Last-Modified", time.Unix(1, 0).UTC().Format(http.TimeFormat))
		return &http.Response{
			StatusCode: reply.status, ContentLength: int64(len(reply.body)), Body: io.NopCloser(strings.NewReader(reply.body)),
			Header: headers, Request: req,
		}, nil
	})
	return &S3Storage{client: newS3SDKTestClient(t, rt), bucket: "test", prefix: "tenant"}, &reads
}

func TestS3BackupInventoryPreservesApplicationRecordsAlongsideLegacyProbes(t *testing.T) {
	const known = "capability/0123456789abcdef0123456789abcdef"
	const removed = "capability/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	const ordinary = "capability/application-document"
	probe := ".capability/not-a-record"
	keys := []string{"other/unknown", "tenant/" + probe, "tenant/" + known, "tenant/" + removed, "tenant/" + ordinary, "tenant/job_logs:sample"}
	reply := "<ListBucketResult><IsTruncated>false</IsTruncated>"
	for _, key := range keys {
		reply += "<Contents><Key>" + key + "</Key></Contents>"
	}
	reply += "</ListBucketResult>"
	const path = "/test/tenant/"
	store, reads := s3ArchiveInventoryFixture(t, reply, map[string]inventoryResponse{
		path + known:    {http.StatusOK, "probe"},
		path + removed:  {http.StatusNotFound, "<Error><Code>NoSuchKey</Code><Message>Object disappeared</Message></Error>"},
		path + ordinary: {http.StatusOK, `{"data":"bGl2ZQ==","revision":"application"}`},
	})
	var visited []string
	err := walkBackupKeys(t.Context(), store, func(key string) error {
		visited = append(visited, key)
		return nil
	})
	if err != nil || !slices.Equal(visited, []string{ordinary, "job_logs:sample"}) {
		t.Fatalf("inventory preserved wrong records: %v, %v", visited, err)
	}
	if want := []string{path + known, path + removed, path + ordinary}; !slices.Equal(*reads, want) {
		t.Fatalf("inventory read %v, want %v", *reads, want)
	}
}

func TestS3BackupInventoryReportsUnavailableCapabilityMetadata(t *testing.T) {
	const key = "/test/tenant/capability/unavailable"
	const contents = "<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>tenant/capability/unavailable</Key></Contents></ListBucketResult>"
	store, _ := s3ArchiveInventoryFixture(t, contents, map[string]inventoryResponse{
		key: {http.StatusForbidden, "<Error><Code>AccessDenied</Code><Message>Read refused</Message></Error>"},
	})
	err := walkBackupKeys(t.Context(), store, func(key string) error {
		t.Errorf("unavailable record appeared in inventory: %s", key)
		return nil
	})
	if err == nil || !strings.Contains(err.Error(), "Read refused") {
		t.Fatalf("unavailable S3 metadata returned %v", err)
	}
}
