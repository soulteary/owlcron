package engine

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/soulteary/owlcron/types"
)

func TestWorkerLogRequestReturnsOnlyTheRequestedRange(t *testing.T) {
	e := newSchedulingTestEngine(t, "reporting-master")
	setMasterForTest(e)
	conn, remote := overloadSocketPair(t)
	peer := &SlaveConnection{Hostname: "worker", Socket: conn}
	if err := e.comm.SaveServerToStorage(&types.Server{Hostname: peer.Hostname}); err != nil {
		t.Fatal(err)
	}
	e.comm.mu.Lock()
	e.comm.slaves[peer.Hostname] = peer
	e.comm.mu.Unlock()

	const content = "start\nprogress\nfinished\n"
	const id = "fixture-job"
	e.mu.Lock()
	e.activeJobs[id] = &types.Job{ID: id, Hostname: peer.Hostname}
	e.activeJobs["recently-removed"] = &types.Job{ID: "recently-removed", Hostname: peer.Hostname}
	e.mu.Unlock()
	if _, err := e.jobLogAppend(t.Context(), id, 0, []byte(content), true, e.logHardLimit()); err != nil {
		t.Fatal(err)
	}
	if err := e.storage.Put(t.Context(), "deleted_job_logs:recently-removed", []byte("{}")); err != nil {
		t.Fatal(err)
	}

	for _, unused := range []string{"", "unavailable-job", "recently-removed"} {
		e.comm.handleSlaveMessage(peer, map[string]any{"type": "fetch_job_log", "data": map[string]any{"job_id": unused}})
	}
	e.comm.handleSlaveMessage(peer, map[string]any{"type": "fetch_job_log", "data": map[string]any{"job_id": id, "offset": float64(6)}})
	if err := remote.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	var frame struct {
		Type string `json:"type"`
		Data struct {
			JobID      string `json:"job_id"`
			Log        string `json:"log"`
			Offset     int    `json:"offset"`
			NextOffset int    `json:"next_offset"`
			TotalSize  int    `json:"total_size"`
		} `json:"data"`
	}
	if err := remote.ReadJSON(&frame); err != nil {
		t.Fatal(err)
	}
	if frame.Type != "job_log_data" || frame.Data.JobID != id || frame.Data.Offset != 6 || frame.Data.Log != content[6:] {
		t.Fatalf("worker log response = %+v", frame)
	}
	if frame.Data.NextOffset != len(content) || frame.Data.TotalSize != len(content) {
		t.Fatalf("worker log response positions = %+v", frame.Data)
	}
}

func TestWorkerStatusSnapshotRetainsRecentCompletion(t *testing.T) {
	e := securityEngine(t)
	t.Cleanup(e.cancel)
	peer := &SlaveConnection{Hostname: "worker"}
	e.deadJobs["done"] = &types.Job{ID: "done", Hostname: "worker", Complete: true, Code: 0}
	e.comm.mergeSlaveActiveJobs(peer, map[string]any{
		"running":  types.Job{ID: "running", Hostname: "worker", Progress: 0.4},
		"done":     types.Job{ID: "done", Hostname: "worker", Progress: 0.9},
		"mismatch": types.Job{ID: "other-id", Hostname: "worker"},
		"finished": types.Job{ID: "finished", Hostname: "worker", Complete: true},
		"bad":      json.RawMessage(`"not-a-job"`),
	})
	jobs := e.GetActiveJobs()
	if len(jobs) != 1 || jobs["running"] == nil || jobs["running"].Progress != 0.4 {
		t.Fatalf("active worker jobs = %+v", jobs)
	}
	done, ok := e.GetDeadJob("done")
	if !ok || !done.Complete || done.Progress != 0 {
		t.Fatalf("stale snapshot changed terminal job: %+v", done)
	}
	e.comm.handleSlaveJobUpdate(peer, map[string]any{"id": "running", "progress": 0.7, "pid": float64(123)})
	e.comm.handleSlaveJobUpdate(peer, map[string]any{"id": "running", "progress": 1.5})
	if job := e.GetActiveJobs()["running"]; job == nil || job.Progress != 0.7 || job.PID != 123 {
		t.Fatalf("worker updates = %+v", job)
	}
}
