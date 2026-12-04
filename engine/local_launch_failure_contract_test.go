package engine

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/soulteary/owlcron/types"
)

func TestLocalLaunchRecordsExitStatusWithoutRetry(t *testing.T) {
	e := jobTestEngine(t)
	event := installTestPlugin(t, e, "printf 'job failed\\n'\nexit 29\n")
	ids, err := e.jobManager.LaunchJobWithIDs(event, 123)
	if err != nil || len(ids) != 1 {
		t.Fatalf("launch = %v, %v", ids, err)
	}
	job := waitFinished(t, e, ids[0])
	if job.Code != 29 || job.AbortReason != "" || job.RetriesUsed != 0 || !strings.Contains(job.Description, "exit status 29") {
		t.Fatalf("unexpected exit status = %+v", job)
	}
	log, err := readAllStoredLog(t.Context(), e.storage, job.ID)
	if err != nil || !strings.Contains(string(log), "job failed") {
		t.Fatalf("failed job output = %q, %v", log, err)
	}
}

func TestLocalLaunchFailsBeforeStartingAnUnknownExecutionIdentity(t *testing.T) {
	for _, target := range []string{"user", "group"} {
		t.Run(target, func(t *testing.T) {
			e := jobTestEngine(t)
			event := installTestPlugin(t, e, "printf 'should never execute\\n'\n")
			name := "owlcron-test-nonexistent-principal-" + target
			plugin, err := e.jobManager.GetPluginFromStorage(event.Plugin)
			if err != nil {
				t.Fatal(err)
			}
			if target == "user" {
				plugin.UID = name
			} else {
				plugin.GID = name
			}
			if err := e.jobManager.SavePluginToStorage(plugin); err != nil {
				t.Fatal(err)
			}
			ids, err := e.jobManager.LaunchJobWithIDs(event, 123)
			if err != nil || len(ids) != 1 {
				t.Fatalf("launch = %v, %v", ids, err)
			}
			job := waitFinished(t, e, ids[0])
			if job.Code == 0 || job.PID != 0 || !strings.Contains(job.Description, name) {
				t.Fatalf("invalid execution identity was accepted: %+v", job)
			}
			log, err := readAllStoredLog(t.Context(), e.storage, job.ID)
			if err != nil || strings.Contains(string(log), "should never execute") {
				t.Fatalf("invalid job output = %q, %v", log, err)
			}
		})
	}
}

func TestAbortCancelsPendingLocalJobWithoutExecuting(t *testing.T) {
	e := jobTestEngine(t)
	marker := filepath.Join(t.TempDir(), "execution-marker")
	script := filepath.Join(t.TempDir(), "pending.sh")
	if err := os.WriteFile(script, []byte("printf 'started\\n' > \"$1\"\n"), 0700); err != nil {
		t.Fatal(err)
	}
	job := &types.Job{
		ID: "future-local", Event: "scheduled", Hostname: e.Hostname(),
		Command: "/bin/sh " + script + " " + marker, Pending: true,
		When: float64(time.Now().Add(30 * time.Second).Unix()),
	}
	e.jobManager.launchLocalJob(job)
	if err := e.jobManager.AbortJob(job.ID, "fixture canceled before start"); err != nil {
		t.Fatal(err)
	}
	got := waitFinished(t, e, job.ID)
	if got.Code == 0 || got.Pending || got.PID != 0 || got.AbortReason != "fixture canceled before start" {
		t.Fatalf("pending completion = %+v", got)
	}
	if _, err := os.Stat(marker); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("canceled job executed its command: %v", err)
	}
}
