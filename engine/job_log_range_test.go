package engine

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/soulteary/owlcron/storage"
	"github.com/soulteary/owlcron/types"
)

func TestReadJobLogRangeUsesLocalActiveLogAndHonorsDeletion(t *testing.T) {
	e := jobTestEngine(t)
	const jobID = "live-with-log"
	logDir := filepath.Join(e.config.LogDir, "jobs")
	if err := os.MkdirAll(logDir, 0700); err != nil {
		t.Fatal(err)
	}
	const content = "starting\nrunning\n"
	if err := os.WriteFile(filepath.Join(logDir, jobID+".log"), []byte(content), 0600); err != nil {
		t.Fatal(err)
	}
	e.activeJobs[jobID] = &types.Job{ID: jobID, Hostname: "local"}
	for _, tc := range []struct {
		offset, limit int64
		want          string
	}{
		{0, 8, "starting"},
		{9, 40, "running\n"},
		{17, 1, ""},
		{100, 4, ""},
	} {
		got, size, err := e.ReadJobLogRange(t.Context(), jobID, tc.offset, tc.limit)
		if err != nil || size != int64(len(content)) || string(got) != tc.want {
			t.Errorf("range %d:%d = %q, %d, %v; want %q, %d", tc.offset, tc.limit, got, size, err, tc.want, len(content))
		}
	}
	if _, _, err := e.ReadJobLogRange(t.Context(), jobID, -1, 4); err == nil {
		t.Fatal("negative offset accepted")
	}
	if err := e.storage.Put(t.Context(), "deleted_job_logs:"+jobID, []byte("{}")); err != nil {
		t.Fatal(err)
	}
	if got, _, err := e.ReadJobLogRange(t.Context(), jobID, 0, 10); !errors.Is(err, storage.ErrNotFound) || len(got) != 0 {
		t.Fatalf("deleted local log = %q, %v", got, err)
	}
}
