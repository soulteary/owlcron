package engine

import (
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

func TestJobAdmissionRejectsInvalidDefinitionsBeforeReservingWork(t *testing.T) {
	e := jobTestEngine(t)
	if err := e.jobManager.SavePluginToStorage(&types.Plugin{ID: "active-plugin", Enabled: true, Command: "/bin/true"}); err != nil {
		t.Fatal(err)
	}
	if err := e.jobManager.SavePluginToStorage(&types.Plugin{ID: "disabled-plugin", Command: "/bin/true"}); err != nil {
		t.Fatal(err)
	}
	days := -1
	for _, tc := range []struct {
		name string
		edit func(*types.Event)
		want string
	}{
		{"disabled event", func(e *types.Event) { e.Enabled = false }, "event is disabled"},
		{"detached event", func(e *types.Event) { e.Detached = true }, "detached execution is not supported"},
		{"retention out of range", func(e *types.Event) { e.LogExpireDays = &days }, "invalid log_expire_days"},
		{"missing plugin", func(e *types.Event) { e.Plugin = "missing-plugin" }, "plugin not found"},
		{"disabled plugin", func(e *types.Event) { e.Plugin = "disabled-plugin" }, "plugin is disabled"},
		{"missing category", func(e *types.Event) { e.Category = "unknown-category" }, "category is missing or disabled"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			event := &types.Event{ID: "test-admission", Title: "Admission fixture", Plugin: "active-plugin", Target: "local", Enabled: true}
			tc.edit(event)
			ids, err := e.jobManager.LaunchJobWithIDs(event, time.Now().Unix())
			if len(ids) != 0 || err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("admission returned %v, %v, want %q", ids, err, tc.want)
			}
			if active := e.GetActiveJobs(); len(active) != 0 {
				t.Fatalf("rejected launch reserved work: %+v", active)
			}
		})
	}
}

func TestAbortStopsAStaggeredJobBeforeTheExecutableStarts(t *testing.T) {
	e := jobTestEngine(t)
	output := filepath.Join(t.TempDir(), "did-run")
	executable := filepath.Join(t.TempDir(), "marker")
	if err := os.WriteFile(executable, []byte("#!/bin/sh\nprintf '%s' ran > \"$1\"\n"), 0700); err != nil {
		t.Fatal(err)
	}
	job := &types.Job{
		ID: "staggered-fixture", Hostname: "local", Command: executable + " " + output,
		When: float64(time.Now().Add(time.Hour).Unix()), Pending: true,
	}
	e.jobManager.launchLocalJob(job)
	if err := e.jobManager.AbortJob(job.ID, "cancel delayed fixture"); err != nil {
		t.Fatal(err)
	}
	finished := waitFinished(t, e, job.ID)
	if finished.Code == 0 || finished.Pending || finished.PID != 0 || finished.AbortReason != "cancel delayed fixture" {
		t.Fatalf("staggered job settled as %+v", finished)
	}
	if _, err := os.Stat(output); !os.IsNotExist(err) {
		t.Fatalf("canceled job started its executable: %v", err)
	}
}

func TestExecutionTimeoutFinishesAnUnresponsivePlugin(t *testing.T) {
	e := jobTestEngine(t)
	event := installTestPlugin(t, e, "exec sleep 30\n")
	event.Timeout = 1
	ids, err := e.jobManager.LaunchJobWithIDs(event, time.Now().Unix())
	if err != nil || len(ids) != 1 {
		t.Fatalf("launch timeout fixture = %v, %v", ids, err)
	}
	job := waitFinished(t, e, ids[0])
	if job.Code == 0 || !strings.Contains(job.AbortReason, "Exceeded maximum run time") {
		t.Fatalf("timeout completion = %+v", job)
	}
}

func TestLocalExecutionKeepsExecutableStartFailureInJobHistory(t *testing.T) {
	e := jobTestEngine(t)
	event := installTestPlugin(t, e, "printf '%s\\n' '{\"complete\":1}'\n")
	missing := filepath.Join(t.TempDir(), "missing-executable")
	if err := e.jobManager.SavePluginToStorage(&types.Plugin{ID: event.Plugin, Enabled: true, Command: missing}); err != nil {
		t.Fatal(err)
	}
	ids, err := e.jobManager.LaunchJobWithIDs(event, time.Now().Unix())
	if err != nil || len(ids) != 1 {
		t.Fatalf("reserve start failure fixture = %v, %v", ids, err)
	}
	job := waitFinished(t, e, ids[0])
	if job.Code == 0 || job.PID != 0 || !strings.Contains(job.Description, "failed to start plugin") {
		t.Fatalf("start failure completion = %+v", job)
	}
}

func TestPluginCredentialSelectionResolvesCurrentNamesAndNumericIDs(t *testing.T) {
	current, err := user.Current()
	if err != nil {
		t.Fatal(err)
	}
	group, err := user.LookupGroupId(strconv.Itoa(os.Getgid()))
	if err != nil {
		t.Fatal(err)
	}
	for _, job := range []*types.Job{
		{UID: current.Username, GID: group.Name},
		{UID: strconv.Itoa(os.Getuid()), GID: strconv.Itoa(os.Getgid())},
	} {
		command := &exec.Cmd{SysProcAttr: &syscall.SysProcAttr{}}
		if err := configureCredential(command, job); err != nil {
			t.Fatal(err)
		}
		credential := command.SysProcAttr.Credential
		if credential == nil || credential.Uid != uint32(os.Getuid()) || credential.Gid != uint32(os.Getgid()) {
			t.Fatalf("configured credential = %+v", credential)
		}
	}
}
