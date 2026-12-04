package blob

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestFilesystemRejectsUnavailableAndNonDirectoryStorageRoots(t *testing.T) {
	if fs, err := NewFilesystem(""); fs != nil || !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("empty root = %v, %v", fs, err)
	}
	path := filepath.Join(t.TempDir(), "existing-file")
	if err := os.WriteFile(path, []byte("kept"), 0600); err != nil {
		t.Fatal(err)
	}
	if fs, err := NewFilesystem(path); fs != nil || err == nil {
		t.Fatalf("regular root file = %v, %v", fs, err)
	}
	data, err := os.ReadFile(path)
	if err != nil || string(data) != "kept" {
		t.Fatalf("constructor changed an existing file: %v", err)
	}
}

func TestFilesystemTreatsDirectoryObjectsAndFileParentsAsInvalid(t *testing.T) {
	dir := t.TempDir()
	fs, err := NewFilesystem(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = fs.Close() })
	if err := os.Mkdir(filepath.Join(dir, "directory"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "file"), []byte("kept"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := fs.Stat(t.Context(), "directory"); !errors.Is(err, ErrIntegrity) {
		t.Fatalf("stat directory = %v", err)
	}
	if err := fs.Delete(t.Context(), "directory"); !errors.Is(err, ErrIntegrity) {
		t.Fatalf("delete directory = %v", err)
	}
	if err := fs.Put(t.Context(), writeSpec("file/child", []byte("new")), bytes.NewBufferString("new")); !errors.Is(err, ErrIntegrity) {
		t.Fatalf("object with file parent = %v", err)
	}
	if _, err := fs.Scan(t.Context(), "file/", "", 5); err == nil {
		t.Fatal("scan accepted an ordinary file as an object directory")
	}
	bt, err := os.ReadFile(filepath.Join(dir, "file"))
	if err != nil || string(bt) != "kept" {
		t.Fatalf("invalid object operation changed existing data: %v", err)
	}
}

func TestFilesystemClosedBackendAndCanceledContextReportErrors(t *testing.T) {
	fs := newTestFilesystem(t)
	key := "object"
	if err := fs.Put(t.Context(), writeSpec(key, []byte("data")), bytes.NewBufferString("data")); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := fs.Stat(ctx, key); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled stat = %v", err)
	}
	if _, err := fs.Open(ctx, key); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled open = %v", err)
	}
	if err := fs.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := fs.Open(t.Context(), key); err == nil {
		t.Fatal("closed backend still opened an object")
	}
	if _, err := fs.Scan(t.Context(), "", "", 1); err == nil {
		t.Fatal("closed backend still started an inventory")
	}
}

func TestS3ConstructsDefaultAndHostOnlyEndpointsWithoutConnecting(t *testing.T) {
	for _, endpoint := range []string{"", "s3.example.test"} {
		store, err := NewS3(S3Config{Endpoint: endpoint, Bucket: "fixture-bucket", AccessKey: "fixture-access", SecretKey: "fixture-secret"})
		if err != nil {
			t.Fatal(err)
		}
		if !store.transport.DisableCompression || store.physical("object") != "object" {
			t.Fatalf("unexpected default adapter: compression disabled=%v key=%q", store.transport.DisableCompression, store.physical("object"))
		}
		if err := store.Close(); err != nil {
			t.Fatal(err)
		}
	}
	for _, cfg := range []S3Config{
		{Bucket: "fixture-bucket", AccessKey: "fixture-access"},
		{Bucket: "Fixture Bucket", AccessKey: "fixture-access", SecretKey: "fixture-secret"},
	} {
		if store, err := NewS3(cfg); store != nil || !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("invalid S3 constructor error = %v", err)
		}
	}
}
