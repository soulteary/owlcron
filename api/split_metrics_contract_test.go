package api

import (
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/soulteary/owlcron/engine"
	"github.com/soulteary/owlcron/storage"
	"github.com/soulteary/owlcron/types"
	"go.uber.org/zap"
)

func TestMetricsReportsSplitStorageCountersWithBoundedLabels(t *testing.T) {
	e := newSplitMetricsFixture(t)
	key := &types.APIKey{ID: "split-metrics-client", Key: "fixture-only-metrics-key", Enabled: true, Privileges: types.Privileges{"view_metrics": true}}
	if err := e.SaveAPIKeyToStorage(key); err != nil {
		t.Fatal(err)
	}
	router := http.NewServeMux()
	NewServer(e, zap.NewNop()).RegisterRoutes(router)
	req := httptest.NewRequest(http.MethodGet, "/api/app/metrics/v1", nil)
	req.Header.Set("X-API-Key", key.Key)
	w := httptest.NewRecorder()
	router.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("split metrics HTTP status = %d: %s", w.Code, w.Body.String())
	}
	output := w.Body.String()
	for _, expected := range []string{
		"# TYPE owlcron_spool_limit_bytes gauge\nowlcron_spool_limit_bytes 4194304\n",
		"# TYPE owlcron_blob_put_total counter\nowlcron_blob_put_total 0\n",
		"# TYPE owlcron_blob_put_seconds_total counter\nowlcron_blob_put_seconds_total 0.000000000\n",
		"# TYPE owlcron_blob_gc_errors_total counter\nowlcron_blob_gc_errors_total 0\n",
	} {
		if !strings.Contains(output, expected) {
			t.Fatalf("split storage metrics did not include %q", expected)
		}
	}
	if strings.Contains(output, key.Key) || strings.Contains(output, "{") {
		t.Fatal("split metrics contains a credential or an unbounded label")
	}
}

func newSplitMetricsFixture(t *testing.T) *engine.Engine {
	t.Helper()
	root := t.TempDir()
	cfg := &types.Config{
		StorageBaseDir: filepath.Join(root, "metadata"), LogDir: filepath.Join(root, "logs"), QueueDir: filepath.Join(root, "queue"),
		BlobStorage: &types.BlobStorageConfig{WriteStore: "logs", Stores: map[string]types.BlobStoreConfig{
			"logs": {Engine: "Filesystem", BaseDir: filepath.Join(root, "objects")},
		}},
		JobLogStorage: &types.JobLogStorageConfig{WriteFormat: 2, SpoolMaxBytes: 4 << 20},
	}
	meta, err := storage.OpenConfiguredMetadata(cfg)
	if err != nil {
		t.Fatal(err)
	}
	registry, err := storage.NewBlobRegistry(cfg.BlobStorage)
	if err != nil {
		t.Fatal(err)
	}
	defer registry.Close()
	if _, err := storage.InitializeStorageLayout(t.Context(), meta, registry, "ready"); err != nil {
		t.Fatal(err)
	}
	e, err := engine.NewEngine(cfg, zap.NewNop())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = e.Shutdown() })
	return e
}
