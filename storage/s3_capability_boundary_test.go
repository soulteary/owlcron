package storage

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"
)

func TestS3ConditionalCapabilityFailuresDoNotReachApplicationWrites(t *testing.T) {
	probeUnavailable := errors.New("fixture conditional probe interrupted")
	for _, tt := range []struct {
		name, removeHeader, want string
		failAt                   int
	}{
		{"update condition unsupported", "If-Match", "does not enforce If-Match", 2},
		{"insert condition unsupported", "If-None-Match", "does not enforce If-None-Match", 3},
		{"update error", "", "conditional update probe", 2},
		{"collision error", "", "conditional collision probe", 3},
	} {
		t.Run(tt.name, func(t *testing.T) {
			const key = "/test/tenant/application"
			backend := &recoveryS3Transport{failed: true, objects: map[string][]byte{key: []byte("retained")}}
			writes := 0
			transport := s3SDKRoundTripFunc(func(req *http.Request) (*http.Response, error) {
				if req.Method == http.MethodPut {
					writes++
					if writes == tt.failAt {
						if tt.removeHeader == "" {
							return nil, probeUnavailable
						}
						req = req.Clone(req.Context())
						req.Header.Del(tt.removeHeader)
					}
				}
				return backend.RoundTrip(req)
			})
			target := &S3Storage{client: newS3SDKTestClient(t, transport), bucket: "test", prefix: "tenant"}
			err := target.compareAndSwap(context.Background(), "application", []byte("changed"), "")
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("incompatible conditional write returned %v, want %q", err, tt.want)
			}
			if len(backend.objects) != 1 || string(backend.objects[key]) != "retained" || target.capabilityChecked {
				t.Fatalf("failed capability check left %d objects, application=%q, cached=%t", len(backend.objects), backend.objects[key], target.capabilityChecked)
			}
		})
	}
}
