package engine

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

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

func TestLocalLaunchDoesNotStartWhenActiveReservationCannotBePersisted(t *testing.T) {
	e := jobTestEngine(t)
	root := t.TempDir()
	marker := filepath.Join(root, "execution-marker")
	script := filepath.Join(root, "job.sh")
	if err := os.WriteFile(script, []byte("printf 'started\\n' > \"$1\"\n"), 0700); err != nil {
		t.Fatal(err)
	}
	job := &types.Job{
		ID: "active-reservation", Event: "scheduled", Hostname: e.Hostname(),
		Command: "/bin/sh " + script + " " + marker,
	}
	base := e.storage
	failed := &queueFailureStorage{Storage: base}
	failed.fail("active_jobs")
	e.storage = failed
	e.jobManager.launchLocalJob(job)
	settled := waitFinished(t, e, job.ID)
	if settled.Code == 0 || settled.PID != 0 || settled.StorageError == "" || settled.AbortReason != "Failed to persist active job" {
		t.Fatalf("failed reservation outcome = %+v", settled)
	}
	if _, err := os.Stat(marker); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("unreserved job executed its command: %v", err)
	}
	e.storage = base
	if err := e.jobManager.RetryPendingCompletions(); err != nil {
		t.Fatal(err)
	}
	recovered, ok := e.GetDeadJob(job.ID)
	if !ok || recovered.StorageError != "" || recovered.Code != settled.Code || recovered.AbortReason != settled.AbortReason {
		t.Fatalf("restored reservation failure = %+v", recovered)
	}
}
