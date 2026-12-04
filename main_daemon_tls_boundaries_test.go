package main

import (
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

	"github.com/soulteary/owlcron/types"
)

func TestRunServesTheNativeTLSListenerAndStopsOnSignal(t *testing.T) {
	t.Setenv("OWLCRON_SECRET_KEY", "")
	t.Setenv("OWLCRON_ADMIN_PASSWORD", "fixture-administrator-password")
	root := t.TempDir()
	fixture := &processFixture{
		Dir: root,
		Config: &types.Config{
			HTTPPort: processFreePort(t), Hostname: "tls-daemon",
			StorageEngine: "Filesystem", StorageBaseDir: filepath.Join(root, "data"),
			LogDir: filepath.Join(root, "logs"), QueueDir: filepath.Join(root, "queue"),
			SecretKey: "fixture-secret-has-at-least-32-bytes", UDPBroadcastPort: -1, SchedulerStartupGrace: 3600,
		},
	}
	configureProcessTLS(t, fixture)
	setRunArguments(t, "-config", writeStartupSettings(t, root, *fixture.Config))
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGTERM)
	defer signal.Stop(sig)
	done := make(chan error, 1)
	go func() { done <- run(); close(done) }()
	defer stopRunFixture(t, done)

	awaitProcess(t, 5*time.Second, "native TLS ping response", func() bool {
		resp, err := fixture.Client.Get(fixture.URL + "/api/app/ping")
		if err != nil {
			return false
		}
		defer resp.Body.Close()
		body, err := io.ReadAll(resp.Body)
		return err == nil && resp.TLS != nil && len(resp.TLS.VerifiedChains) != 0 &&
			resp.StatusCode == http.StatusOK && strings.Contains(string(body), `"code":0`)
	})
	select {
	case err := <-done:
		t.Fatalf("server stopped before receiving a signal: %v", err)
	default:
	}
	// Retry signals until the server's temporary handler receives one. The
	// test subscription keeps a signal arriving during startup in this process.
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	for {
		select {
		case <-ticker.C:
			if err := syscall.Kill(os.Getpid(), syscall.SIGTERM); err != nil {
				t.Fatal(err)
			}
		case err := <-done:
			if err != nil {
				t.Fatalf("TLS daemon shutdown error: %v", err)
			}
			return
		case <-deadline.C:
			t.Fatal("TLS daemon did not stop after SIGTERM")
		}
	}
}

func TestRunReportsStartupFailureAndReleasesTheHTTPListener(t *testing.T) {
	t.Setenv("OWLCRON_SECRET_KEY", "")
	root := t.TempDir()
	config := types.Config{
		HTTPPort: processFreePort(t), Hostname: "broken-bootstrap",
		StorageEngine: "Filesystem", StorageBaseDir: filepath.Join(root, "data"),
		LogDir: filepath.Join(root, "logs"), QueueDir: filepath.Join(root, "queue"),
		SecretKey: "fixture-secret-has-at-least-32-bytes", UDPBroadcastPort: -1,
	}
	t.Setenv("OWLCRON_ADMIN_USERNAME", "valid-bootstrap")
	t.Setenv("OWLCRON_ADMIN_PASSWORD", "short")
	setRunArguments(t, "-config", writeStartupSettings(t, root, config))
	if err := run(); err == nil || !strings.Contains(err.Error(), "start engine:") || !strings.Contains(err.Error(), "bootstrap password") {
		t.Fatalf("invalid bootstrap returned %v", err)
	}
	listener, err := net.Listen("tcp", fmt.Sprintf(":%d", config.HTTPPort))
	if err != nil {
		t.Fatalf("failed startup retained the listening socket: %v", err)
	}
	defer listener.Close()
}
