package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/soulteary/owlcron/storage"
	"github.com/soulteary/owlcron/types"
	"go.uber.org/zap"
)

func captureCLIOutput(t *testing.T, fn func() error) (string, error) {
	t.Helper()
	file, err := os.CreateTemp(t.TempDir(), "cli-output-")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	previous := os.Stdout
	os.Stdout = file
	defer func() { os.Stdout = previous }()
	callErr := fn()
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(file)
	if err != nil {
		t.Fatal(err)
	}
	return string(body), callErr
}

func TestStatusCLIRequiresSuccessfulOwlCronResponse(t *testing.T) {
	for _, tc := range []struct {
		name, body, reason string
		status             int
	}{
		{"healthy", `{"code":0}`, "", http.StatusOK},
		{"unready", `{"code":1}`, "unsuccessful Owlcron response", http.StatusOK},
		{"missing status code", `{}`, "invalid or unsuccessful", http.StatusOK},
		{"upstream HTTP failure", "not ready", "status check failed: 503", http.StatusServiceUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
				if request.Method != http.MethodGet || request.URL.Path != "/dashboard/api/app/ping" {
					t.Errorf("status request = %s %s", request.Method, request.URL.Path)
				}
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer server.Close()
			output, err := captureCLIOutput(t, func() error {
				handled, err := Run([]string{"status"}, &types.Config{BaseAppURL: server.URL + "/dashboard/"}, zap.NewNop())
				if !handled {
					t.Error("status did not dispatch to the CLI")
				}
				return err
			})
			if tc.reason == "" {
				if err != nil || !strings.Contains(output, "Server is running:") {
					t.Fatalf("healthy status = %s, %v", output, err)
				}
			} else if err == nil || !strings.Contains(err.Error(), tc.reason) || strings.Contains(output, "Server is running:") {
				t.Fatalf("failed status = %s, %v, want %q", output, err, tc.reason)
			}
		})
	}
}

func TestStorageCLIReadsListsAndDeletesOnlyRequestedRecord(t *testing.T) {
	config := &types.Config{StorageBaseDir: t.TempDir()}
	store, err := openStorage(config)
	if err != nil {
		t.Fatal(err)
	}
	defer closeStorage(store)
	src := filepath.Join(t.TempDir(), "value.json")
	value := []byte(`{"title":"stored value"}`)
	if err := os.WriteFile(src, value, 0600); err != nil {
		t.Fatal(err)
	}
	if err := store.ListPush(t.Context(), "events", map[string]any{"id": "first", "title": "Scheduled"}); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"put", "fixture", src}, "Stored 24 bytes"},
		{[]string{"get", "fixture"}, string(value)},
		{[]string{"list", "events"}, "Scheduled"},
		{[]string{"list_get", "events"}, "1 items"},
		{[]string{"delete", "fixture"}, "Deleted key"},
	} {
		output, err := captureCLIOutput(t, func() error { return cmdStorageCLI(tc.args, config, zap.NewNop()) })
		if err != nil || !strings.Contains(output, tc.want) {
			t.Fatalf("storage %v = %s, %v, want %q", tc.args, output, err, tc.want)
		}
	}
	if _, err := store.Get(t.Context(), "fixture"); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("deleted fixture record = %v", err)
	}
	if got, err := store.ListGetInfo(t.Context(), "events"); err != nil || got.Length != 1 {
		t.Fatalf("unrelated indexed rows changed: %+v, %v", got, err)
	}
}

func TestStorageMaintenanceAndRepairPreserveCurrentActivity(t *testing.T) {
	config := &types.Config{StorageBaseDir: t.TempDir()}
	store, err := openStorage(config)
	if err != nil {
		t.Fatal(err)
	}
	defer closeStorage(store)
	activity := make([]int, 10003)
	for i := range activity {
		activity[i] = i
	}
	payload, err := json.Marshal(activity)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Put(t.Context(), "logs/activity", payload); err != nil {
		t.Fatal(err)
	}
	for _, cmd := range []string{"maint", "storage-repair"} {
		if handled, err := Run([]string{cmd}, config, zap.NewNop()); err != nil || !handled {
			t.Fatalf("%s handled=%v error=%v", cmd, handled, err)
		}
	}
	items, err := store.ListGet(t.Context(), "logs/activity", 0, 0)
	if err != nil || len(items) != 10000 || items[0] != float64(0) || items[9999] != float64(9999) {
		t.Fatalf("maintenance did not retain 10000 newest records, len=%d error=%v", len(items), err)
	}
}

func TestLegacyStorageMigrationCopiesRecordsWithoutChangingSource(t *testing.T) {
	config := &types.Config{StorageBaseDir: t.TempDir()}
	store, err := openStorage(config)
	if err != nil {
		t.Fatal(err)
	}
	defer closeStorage(store)
	target := t.TempDir()
	payload := []byte(`{"id":"fixture","enabled":true}`)
	for key, value := range map[string][]byte{"events:fixture": payload, "events": []byte(`[` + string(payload) + `]`)} {
		if err := store.Put(context.Background(), key, value); err != nil {
			t.Fatal(err)
		}
	}
	output, err := captureCLIOutput(t, func() error { return cmdStorageMigrate([]string{target}, config, zap.NewNop()) })
	if err != nil || !strings.Contains(output, "Migrated") {
		t.Fatalf("storage migrate = %s, %v", output, err)
	}
	copyStorage, err := openStorage(&types.Config{StorageBaseDir: target})
	if err != nil {
		t.Fatal(err)
	}
	defer closeStorage(copyStorage)
	for _, candidate := range []storage.Storage{store, copyStorage} {
		got, err := candidate.Get(t.Context(), "events:fixture")
		if err != nil || !bytes.Equal(got, payload) {
			t.Fatalf("migrated record = %q, %v", got, err)
		}
	}
}

func TestStorageCLIReportsIncompleteQueries(t *testing.T) {
	config := &types.Config{StorageBaseDir: t.TempDir()}
	for _, args := range [][]string{{"put"}, {"delete"}, {"list"}} {
		t.Run(fmt.Sprint(args), func(t *testing.T) {
			if err := cmdStorageCLI(args, config, zap.NewNop()); err == nil {
				t.Fatalf("invalid storage arguments accepted: %v", args)
			}
		})
	}
}
