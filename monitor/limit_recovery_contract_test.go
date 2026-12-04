package monitor

import (
	"strings"
	"testing"
	"time"

	"github.com/soulteary/owlcron/types"
	"go.uber.org/zap"
)

func TestUsageRecoveryResetsOnlyTheLimitThatRecovered(t *testing.T) {
	m := NewResourceMonitor(zap.NewNop())
	job := &types.Job{ID: "limits", Mem: &types.ResourceUsage{Current: 200}, CPU: &types.ResourceUsage{Current: 99}}
	if exceeded, reason := m.CheckResourceLimits(job, 100, 30, 80, 30); exceeded || reason != "" || job.FlaggedTime == 0 {
		t.Fatalf("first sample = %t, %q, flagged at %d", exceeded, reason, job.FlaggedTime)
	}
	now := time.Now().Unix()
	m.flags[job.ID] = resourceFlags{memory: now - 20, cpu: now - 29}
	job.Mem.Current = 50
	if exceeded, reason := m.CheckResourceLimits(job, 100, 120, 80, 120); exceeded || reason != "" || job.FlaggedTime != now-29 {
		t.Fatalf("recovered memory changed CPU tracking: %t, %q, flagged at %d", exceeded, reason, job.FlaggedTime)
	}
	if flags := m.flags[job.ID]; flags.memory != 0 || flags.cpu != now-29 {
		t.Fatalf("wrong flags after memory recovery: %+v", flags)
	}
	if exceeded, reason := m.CheckResourceLimits(job, 100, 120, 80, 10); !exceeded || !strings.Contains(reason, "CPU limit") {
		t.Fatalf("sustained CPU limit = %t, %q", exceeded, reason)
	}
	job.CPU.Current = 10
	if exceeded, reason := m.CheckResourceLimits(job, 100, 120, 80, 10); exceeded || reason != "" || job.FlaggedTime != 0 {
		t.Fatalf("all usage below limits = %t, %q, flagged at %d", exceeded, reason, job.FlaggedTime)
	}
}
