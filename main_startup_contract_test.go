package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/soulteary/owlcron/storage"
	"github.com/soulteary/owlcron/types"
)

func TestRunRejectsMalformedSettingsBeforeCreatingRuntimeDirectories(t *testing.T) {
	t.Setenv("OWLCRON_SECRET_KEY", "")
	file := filepath.Join(t.TempDir(), "malformed.json")
	if err := os.WriteFile(file, []byte("{"), 0600); err != nil {
		t.Fatal(err)
	}
	setRunArguments(t, "-config", file, "-debug")
	if err := run(); err == nil || !strings.Contains(err.Error(), "load config:") {
		t.Fatalf("malformed configuration error = %v", err)
	}
	dir, err := os.ReadDir(filepath.Dir(file))
	if err != nil || len(dir) != 1 || dir[0].Name() != "malformed.json" {
		t.Fatalf("malformed startup created files: %v (%v)", dir, err)
	}
}

func TestRunRejectsBusyHTTPListenerBeforeStartingTheEngine(t *testing.T) {
	t.Setenv("OWLCRON_SECRET_KEY", "")
	reserved, err := net.Listen("tcp", ":0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reserved.Close() })

	root := t.TempDir()
	config := types.Config{
		HTTPPort: reserved.Addr().(*net.TCPAddr).Port,
		Hostname: "test-startup", StorageEngine: "Filesystem",
		StorageBaseDir: filepath.Join(root, "data"), LogDir: filepath.Join(root, "logs"), QueueDir: filepath.Join(root, "queue"),
		SecretKey: "fixture-secret-with-at-least-32-bytes", UDPBroadcastPort: -1,
	}
	file := writeStartupSettings(t, root, config)
	setRunArguments(t, "-config", file)
	err = run()
	if !errors.Is(err, syscall.EADDRINUSE) || !strings.Contains(err.Error(), "bind HTTP port:") {
		t.Fatalf("busy port startup error = %v", err)
	}
	if _, err := os.Stat(filepath.Join(config.StorageBaseDir, "bootstrap-admin.json")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("engine bootstrapped an account before reserving the listener: %v", err)
	}
}

func TestRunReportsUnavailableStorageBackend(t *testing.T) {
	t.Setenv("OWLCRON_SECRET_KEY", "")
	root := t.TempDir()
	config := types.Config{
		StorageEngine: "unavailable-fixture-backend", StorageBaseDir: filepath.Join(root, "data"),
		LogDir: filepath.Join(root, "logs"), QueueDir: filepath.Join(root, "queue"),
		SecretKey: "fixture-secret-with-at-least-32-bytes",
	}
	setRunArguments(t, "-config", writeStartupSettings(t, root, config))
	if err := run(); err == nil || !strings.Contains(err.Error(), "create engine:") {
		t.Fatalf("unknown storage backend startup error = %v", err)
	}
}

func writeStartupSettings(t *testing.T, dir string, config types.Config) string {
	t.Helper()
	data, err := json.Marshal(config)
	if err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(dir, "config.json")
	if err := os.WriteFile(file, data, 0600); err != nil {
		t.Fatal(err)
	}
	return file
}

func setRunArguments(t *testing.T, args ...string) {
	t.Helper()
	originalArgs, originalFlags := os.Args, flag.CommandLine
	t.Cleanup(func() { os.Args, flag.CommandLine = originalArgs, originalFlags })
	os.Args = append([]string{"owlcron"}, args...)
	flag.CommandLine = flag.NewFlagSet(os.Args[0], flag.ContinueOnError)
	t.Chdir(t.TempDir())
}

func TestRunServesLocalAPIAndCompletesRequestedShutdown(t *testing.T) {
	t.Setenv("OWLCRON_SECRET_KEY", "")
	t.Setenv("OWLCRON_ADMIN_PASSWORD", "")
	port := processFreePort(t)
	root := t.TempDir()
	config := types.Config{
		HTTPPort: port, Hostname: "shutdown-test",
		StorageEngine: "Filesystem", StorageBaseDir: filepath.Join(root, "data"),
		LogDir: filepath.Join(root, "logs"), QueueDir: filepath.Join(root, "queue"),
		SecretKey: "local-fixture-with-at-least-32-bytes", UDPBroadcastPort: -1,
		SchedulerStartupGrace: 3600, ChildKillTimeout: 1,
	}
	store, err := storage.OpenConfiguredMetadata(&config)
	if err != nil {
		t.Fatal(err)
	}
	const apiKey = "local-shutdown-fixture-key"
	raw, err := json.Marshal(types.APIKey{ID: "fixture", Key: apiKey, Enabled: true, Privileges: types.Privileges{"admin": true}})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Put(t.Context(), "api_keys:"+apiKey, raw); err != nil {
		t.Fatal(err)
	}
	setRunArguments(t, "-config", writeStartupSettings(t, root, config))
	const page = "<html>Owl Cron fixture</html>"
	writeDaemonStaticPage(t, page)

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGTERM)
	defer signal.Stop(sig)
	done := make(chan error, 1)
	go func() { done <- run(); close(done) }()
	defer stopRunFixture(t, done)

	client := &http.Client{Timeout: time.Second}
	defer client.CloseIdleConnections()
	base := fmt.Sprintf("http://127.0.0.1:%d", port)
	awaitProcess(t, 5*time.Second, "local status route", func() bool {
		res, err := client.Get(base + "/api/app/status")
		if err != nil {
			return false
		}
		defer res.Body.Close()
		_, _ = io.Copy(io.Discard, res.Body)
		return res.StatusCode == http.StatusOK
	})
	assertDaemonStaticPage(t, client, base, page)
	request, err := http.NewRequestWithContext(t.Context(), http.MethodPost, base+"/api/app/shutdown_server", strings.NewReader(`{"hostname":"shutdown-test"}`))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("X-API-Key", apiKey)
	response, err := client.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	var reply struct {
		Code   int    `json:"code"`
		Status string `json:"status"`
	}
	if err := json.NewDecoder(response.Body).Decode(&reply); err != nil || reply.Code != 0 || reply.Status != "shutdown_requested" {
		t.Fatalf("shutdown response = %+v, %v", reply, err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the daemon did not return after the shutdown request")
	}
}

func writeDaemonStaticPage(t *testing.T, page string) {
	t.Helper()
	if err := os.Mkdir("htdocs", 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile("htdocs/index.html", []byte(page), 0600); err != nil {
		t.Fatal(err)
	}
}

func assertDaemonStaticPage(t *testing.T, client *http.Client, base, page string) {
	t.Helper()
	staticResponse, err := client.Get(base + "/")
	if err != nil {
		t.Fatal(err)
	}
	content, readErr := io.ReadAll(staticResponse.Body)
	staticResponse.Body.Close()
	if readErr != nil || staticResponse.StatusCode != http.StatusOK || string(content) != page {
		t.Fatalf("static page: status=%d, content=%q, error=%v", staticResponse.StatusCode, content, readErr)
	}
}

func stopRunFixture(t *testing.T, done <-chan error) {
	t.Helper()
	select {
	case <-done:
		return
	default:
	}
	// The test's temporary signal subscription handles a signal that arrives
	// before run has installed its own. Retries stop once run returns.
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	timeout := time.NewTimer(5 * time.Second)
	defer timeout.Stop()
	for {
		select {
		case <-done:
			return
		case <-ticker.C:
			_ = syscall.Kill(os.Getpid(), syscall.SIGTERM)
		case <-timeout.C:
			t.Error("the in-process daemon did not stop")
			return
		}
	}
}
