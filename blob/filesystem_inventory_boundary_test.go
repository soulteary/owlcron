package blob

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"testing/iotest"
)

type cancelingBlobReader struct {
	cancel context.CancelFunc
}

func (r cancelingBlobReader) Read(p []byte) (int, error) {
	r.cancel()
	return copy(p, "fixture"), io.EOF
}

func TestFilesystemDoesNotPublishCanceledOrInterruptedBody(t *testing.T) {
	fs := newTestFilesystem(t)
	canceled, cancel := context.WithCancel(t.Context())
	defer cancel()
	readErr := errors.New("upload was interrupted")
	for _, tt := range []struct {
		name string
		ctx  context.Context
		body io.Reader
		want error
	}{
		{"canceled", canceled, cancelingBlobReader{cancel}, context.Canceled},
		{"interrupted", t.Context(), iotest.ErrReader(readErr), readErr},
	} {
		t.Run(tt.name, func(t *testing.T) {
			spec := writeSpec("objects/"+tt.name, []byte("fixture"))
			if err := fs.Put(tt.ctx, spec, tt.body); !errors.Is(err, tt.want) {
				t.Fatalf("interrupted upload returned %v, want %v", err, tt.want)
			}
			if _, err := fs.Stat(t.Context(), spec.Key); !errors.Is(err, ErrNotFound) {
				t.Fatalf("interrupted body became a stored object: %v", err)
			}
		})
	}
	if page, err := fs.Scan(t.Context(), "objects/", "", 10); err != nil || len(page.Objects) != 0 {
		t.Fatalf("interrupted uploads left inventory entries: %+v, %v", page, err)
	}
}

func TestFilesystemInventoryIgnoresNonRegularEntriesAndBoundsDepth(t *testing.T) {
	root := t.TempDir()
	fs, err := NewFilesystem(root)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = fs.Close() })
	if err := syscall.Mkfifo(filepath.Join(root, "unpublished-pipe"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := fs.Put(t.Context(), writeSpec("sample", []byte("stored")), strings.NewReader("stored")); err != nil {
		t.Fatal(err)
	}
	page, err := fs.Scan(t.Context(), "", "", 100)
	if err != nil || len(page.Objects) != 1 || page.Objects[0].Key != "sample" {
		t.Fatalf("inventory treated a nonregular entry as a blob: %+v, %v", page, err)
	}
	if err := os.MkdirAll(filepath.Join(root, strings.Repeat("nested/", maxKeyDepth)), 0700); err != nil {
		t.Fatal(err)
	}
	if page, err := fs.Scan(t.Context(), "", "", 100); !errors.Is(err, ErrIntegrity) || len(page.Objects) != 0 {
		t.Fatalf("depth beyond the supported root returned partial data: %+v, %v", page, err)
	}
}
