package storage

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/soulteary/owlcron/blob"
	"github.com/soulteary/owlcron/types"
)

func TestBlobRegistryValidatesEveryConfiguredStore(t *testing.T) {
	valid := types.BlobStoreConfig{Engine: "Filesystem", BaseDir: t.TempDir()}
	missing := filepath.Join(t.TempDir(), "missing-credential")
	for _, tc := range []struct {
		name   string
		write  string
		stores map[string]types.BlobStoreConfig
		want   string
	}{
		{"empty", "", nil, "stores and a write_store"},
		{"missing write store", "missing", map[string]types.BlobStoreConfig{"logs": valid}, "write_store is not configured"},
		{"invalid id", "logs", map[string]types.BlobStoreConfig{"logs": valid, "spaces in id": valid}, "invalid store ID"},
		{"unsupported engine", "logs", map[string]types.BlobStoreConfig{"logs": {Engine: "unsupported"}}, "unsupported blob engine"},
		{"missing directory", "logs", map[string]types.BlobStoreConfig{"logs": {Engine: "Filesystem"}}, "filesystem base_dir is required"},
		{"missing access file", "logs", map[string]types.BlobStoreConfig{"logs": {Engine: "S3", AccessKeyFile: missing}}, "read blob credential file"},
		{"missing secret file", "logs", map[string]types.BlobStoreConfig{"logs": {Engine: "S3", AccessKey: "fixture-access", SecretKeyFile: missing}}, "read blob credential file"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			registry, err := NewBlobRegistry(&types.BlobStorageConfig{WriteStore: tc.write, Stores: tc.stores})
			if registry != nil || err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("invalid configuration returned a usable registry: %v, %v", registry, err)
			}
		})
	}
}

func TestBlobCredentialValidatesFileBeforeConsideringEnvironment(t *testing.T) {
	const env = "OWLCRON_TEST_BLOB_CREDENTIAL"
	t.Setenv(env, "environment value")
	path := filepath.Join(t.TempDir(), "credential")
	if _, err := blobCredential("", path, env); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing credential file silently fell back: %v", err)
	}
	if err := os.WriteFile(path, []byte(strings.Repeat("a", 16*1024+1)), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := blobCredential("", path, env); !errors.Is(err, blob.ErrInvalidConfig) {
		t.Fatalf("oversized credential file accepted: %v", err)
	}
	if err := os.WriteFile(path, []byte("file value\r\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if got, err := blobCredential("", path, env); err != nil || got != "file value" {
		t.Fatalf("file credential: %q, %v", got, err)
	}
	if got, err := blobCredential("", "", env); err != nil || got != "environment value" {
		t.Fatalf("environment credential: %q, %v", got, err)
	}
}

type registryCloseFault struct {
	blob.Store
	calls int
	err   error
}

func (s *registryCloseFault) Close() error {
	s.calls++
	return s.err
}

func TestBlobRegistryClosesEveryStoreAfterAnotherFails(t *testing.T) {
	firstErr := errors.New("first store close failed")
	secondErr := errors.New("second store close failed")
	first := &registryCloseFault{err: firstErr}
	second := &registryCloseFault{err: secondErr}
	ok := &registryCloseFault{}
	r := &BlobRegistry{stores: map[string]blob.Store{"first": first, "second": second, "ok": ok}}
	err := r.Close()
	if !errors.Is(err, firstErr) || !errors.Is(err, secondErr) {
		t.Fatalf("close discarded a backend failure: %v", err)
	}
	if first.calls != 1 || second.calls != 1 || ok.calls != 1 {
		t.Fatalf("close skipped a backend: %d, %d, %d", first.calls, second.calls, ok.calls)
	}
}
