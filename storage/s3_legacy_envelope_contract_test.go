package storage

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"
)

func legacyEnvelopeStorage(t *testing.T, data string, changeRange func(*http.Response)) *S3Storage {
	t.Helper()
	transport := s3SDKRoundTripFunc(func(req *http.Request) (*http.Response, error) {
		h := http.Header{"Etag": []string{`"retained"`}, "Last-Modified": []string{time.Unix(0, 0).UTC().Format(http.TimeFormat)}}
		h.Set("Content-Length", strconv.Itoa(len(data)))
		response := &http.Response{
			StatusCode: http.StatusOK, Header: h, ContentLength: int64(len(data)), Body: io.NopCloser(strings.NewReader("")), Request: req,
		}
		if req.Method == http.MethodHead {
			return response, nil
		}
		if req.Method != http.MethodGet || req.Header.Get("If-Match") != `"retained"` {
			return nil, fmt.Errorf("unexpected unversioned read: %s %v", req.Method, req.Header)
		}
		var start, end int
		if _, err := fmt.Sscanf(req.Header.Get("Range"), "bytes=%d-%d", &start, &end); err != nil || start < 0 || end >= len(data) || end < start || end-start+1 > 4096 {
			return nil, fmt.Errorf("unexpected legacy read range %q", req.Header.Get("Range"))
		}
		response.StatusCode = http.StatusPartialContent
		response.ContentLength = int64(end - start + 1)
		h.Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(data)))
		h.Set("Content-Length", strconv.Itoa(end-start+1))
		response.Body = io.NopCloser(strings.NewReader(data[start : end+1]))
		if changeRange != nil {
			changeRange(response)
		}
		return response, nil
	})
	return &S3Storage{client: newS3SDKTestClient(t, transport), bucket: "test", prefix: "tenant"}
}

func TestLegacyS3ExpiryInspectionRecognizesShortEnvelopesAndTombstones(t *testing.T) {
	for _, tc := range []struct {
		name, body string
		want       error
	}{
		{"short live log", `{"data":"YWJj","revision":"retained"}`, nil},
		{"stored empty body", `{"data":null,"revision":"retained"}`, nil},
		{"tombstone", `{"data":null,"deleted":true,"revision":"retained"}`, ErrNotFound},
		{"malformed short envelope", `{"data":"YWJj without terminator}`, ErrUnsupported},
		{"noncanonical field order", `{"revision":"retained","data":"YWJj"}`, ErrUnsupported},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := legacyEnvelopeStorage(t, tc.body, nil)
			if err := requirePermanentLegacyLog(t.Context(), store, "entry"); !errors.Is(err, tc.want) {
				t.Fatalf("legacy envelope returned %v, want %v", err, tc.want)
			}
		})
	}
}

func TestLegacyS3RangeRejectsInconsistentReplyHeadersAndLengths(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*http.Response)
		want   string
	}{
		{"wrong span", func(r *http.Response) { r.Header.Set("Content-Range", "bytes 1-8/36") }, "invalid S3 Content-Range"},
		{"short body", func(r *http.Response) { r.Body = io.NopCloser(bytes.NewReader([]byte{'a'})) }, "invalid S3 range length"},
		{"ignored range", func(r *http.Response) { r.Header.Del("Content-Range"); r.StatusCode = http.StatusOK }, "ignored bounded Range"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := legacyEnvelopeStorage(t, `{"data":"YWJj","revision":"retained"}`, tc.change)
			got, err := store.getLegacyObjectRange(t.Context(), "job_logs:entry", "retained", 0, 8)
			if len(got) != 0 || err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("inconsistent response returned %q, %v, want %q", got, err, tc.want)
			}
		})
	}
}
