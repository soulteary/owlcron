package main

import (
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/soulteary/owlcron/storage"
	"github.com/soulteary/owlcron/types"
)

func TestVersionCommandDoesNotInspectSettings(t *testing.T) {
	root := t.TempDir()
	invalid := filepath.Join(root, "config.json")
	if err := os.WriteFile(invalid, []byte("bad JSON"), 0600); err != nil {
		t.Fatal(err)
	}
	setRunArguments(t, "-config", invalid, "version")
	if err := run(); err != nil {
		t.Fatalf("version attempted to load invalid settings: %v", err)
	}
	if _, err := os.Stat("data"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("version command created runtime state: %v", err)
	}
}

func TestRunReleasesHTTPReservationWhenStoredStatePreventsStartup(t *testing.T) {
	t.Setenv("OWLCRON_SECRET_KEY", "")
	dir := t.TempDir()
	config := types.Config{
		HTTPPort: processFreePort(t), Hostname: "fixture-invalid-state",
		StorageEngine: "Filesystem", StorageBaseDir: filepath.Join(dir, "data"),
		LogDir: filepath.Join(dir, "logs"), QueueDir: filepath.Join(dir, "queue"),
		SecretKey: "fixture-with-at-least-32-characters", UDPBroadcastPort: -1,
	}
	store, err := storage.OpenConfiguredMetadata(&config)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Put(t.Context(), "global/state", []byte("{")); err != nil {
		t.Fatal(err)
	}
	setRunArguments(t, "-config", writeStartupSettings(t, dir, config))
	if err := run(); err == nil || !strings.Contains(err.Error(), "start engine:") {
		t.Fatalf("startup with damaged state = %v", err)
	}
	listener, err := net.Listen("tcp", fmt.Sprintf(":%d", config.HTTPPort))
	if err != nil {
		t.Fatalf("failed startup retained its listener: %v", err)
	}
	_ = listener.Close()
	if data, err := store.Get(t.Context(), "global/state"); err != nil || string(data) != "{" {
		t.Fatalf("failed startup modified the stored state: %q, %v", data, err)
	}
}
