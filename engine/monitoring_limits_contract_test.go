package engine

import (
	"strings"
	"testing"
	"time"

	"github.com/soulteary/owlcron/types"
)

func TestJobMonitorAppliesCategoryLimitsOnlyToLocalRunningJobs(t *testing.T) {
	e := jobTestEngine(t)
	e.config.JobMemoryMax = 200
	e.config.JobMemorySustain = 0
	cat := &types.Category{ID: "limited", Title: "Limited", Enabled: true, MemoryLimit: 100, CPULimit: 50, CPUSustain: 1}
	if err := e.SaveCategoryToStorage(cat); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"timeout", "resource-cap", "global-cap", "idle-pending", "remote-node"} {
		job := &types.Job{ID: id, Event: "scheduled", Category: cat.ID, Hostname: e.Hostname(), TimeStart: float64(time.Now().Unix()), Mem: &types.ResourceUsage{Current: 125}}
		switch id {
		case "timeout":
			job.TimeStart -= 3
			job.Timeout = 1
		case "global-cap":
			job.Category = ""
			job.Mem.Current = 250
		case "idle-pending":
			job.Pending = true
		case "remote-node":
			job.Hostname = "other-worker"
		}
		e.activeJobs[id] = job
	}
	e.jobManager.MonitorAllActiveJobs()
	for id, want := range map[string]string{
		"timeout": "maximum run time", "resource-cap": "memory limit of 100 bytes", "global-cap": "memory limit of 200 bytes",
	} {
		if job := e.GetActiveJobs()[id]; job == nil || !strings.Contains(job.AbortReason, want) {
			t.Fatalf("missing local job limit result for %s: %+v", id, job)
		}
	}
	for _, id := range []string{"idle-pending", "remote-node"} {
		if job := e.GetActiveJobs()[id]; job == nil || job.AbortReason != "" {
			t.Fatalf("limit was applied to unmanaged job %s: %+v", id, job)
		}
	}
}
