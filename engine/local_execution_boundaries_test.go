package engine

import (
	"errors"
	"os"
	"os/exec"
	"os/user"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/soulteary/owlcron/types"
)

func TestLocalLaunchReportsLogInitializationFailureBeforeStartingCommand(t *testing.T) {
	for _, tt := range []struct {
		name      string
		directory bool
	}{
		{"file in place of log parent", false},
		{"directory in place of log file", true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			e := jobTestEngine(t)
			dir := t.TempDir()
			blocked := filepath.Join(dir, "blocked")
			if tt.directory {
				if err := os.Mkdir(blocked, 0700); err != nil {
					t.Fatal(err)
				}
			} else {
				writeLocalLog(t, blocked, "keep original file")
			}

			marker := filepath.Join(dir, "started")
			logFile := blocked
			if !tt.directory {
				logFile = filepath.Join(blocked, "job.log")
			}
			job := &types.Job{
				ID: "log-init-failed", Hostname: e.Hostname(), Event: "fixture",
				Command: "/usr/bin/touch " + strconv.Quote(marker), LogFile: logFile,
			}
			e.jobManager.launchLocalJob(job)
			result := waitFinished(t, e, job.ID)
			if result.Code == 0 || result.PID != 0 || !strings.Contains(result.Description, "blocked") {
				t.Fatalf("invalid log path produced unexpected outcome: %+v", result)
			}
			if _, err := os.Stat(marker); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("command started without an available log: %v", err)
			}
		})
	}
}

func TestDuplicateLocalLaunchDoesNotReplaceItsActiveReservation(t *testing.T) {
	e := jobTestEngine(t)
	e.config.ChildKillTimeout = 1
	manager := e.jobManager
	job := &types.Job{
		ID: "already-scheduled", Hostname: e.Hostname(), Event: "fixture", Pending: true,
		Command: "/bin/true", When: float64(time.Now().Add(30 * time.Second).Unix()),
	}
	manager.launchLocalJob(job)
	duplicate := types.CloneJob(job)
	duplicate.Command = "/bin/false"
	manager.launchLocalJob(duplicate)

	active := e.GetActiveJobs()[job.ID]
	if active == nil || active.Command != job.Command || active.ProcessToken == "" {
		t.Fatalf("duplicate launch changed active job: %+v", active)
	}
	jobs, err := e.storage.ListGet(t.Context(), "active_jobs", 0, 0)
	if err != nil || len(jobs) != 1 || storageItemID(jobs[0]) != job.ID {
		t.Fatalf("duplicate launch changed the durable reservation set: %v, %v", jobs, err)
	}
	if err := manager.AbortJob(job.ID, "fixture finished"); err != nil {
		t.Fatal(err)
	}
	if result := waitFinished(t, e, job.ID); result.Code == 0 || result.PID != 0 {
		t.Fatalf("duplicate changed cancellation result: %+v", result)
	}
}

func TestExecutionCredentialResolvesCurrentAccountNamesAndIDs(t *testing.T) {
	current, err := user.Current()
	if err != nil {
		t.Fatal(err)
	}
	group, err := user.LookupGroupId(current.Gid)
	if err != nil {
		t.Fatal(err)
	}
	for _, settings := range []*types.Job{
		{UID: current.Username},
		{UID: current.Uid, GID: current.Gid},
		{GID: group.Name},
	} {
		cmd := &exec.Cmd{SysProcAttr: &syscall.SysProcAttr{Setpgid: true}}
		if err := configureCredential(cmd, settings); err != nil {
			t.Fatal(err)
		}
		credential := cmd.SysProcAttr.Credential
		if credential == nil || strconv.Itoa(int(credential.Uid)) != current.Uid || strconv.Itoa(int(credential.Gid)) != current.Gid || !cmd.SysProcAttr.Setpgid {
			t.Fatalf("resolved credential %+v for user %q and group %q", credential, settings.UID, settings.GID)
		}
	}
}
