package engine

import (
	"context"
	"errors"
	"testing"
)

func TestSplitStorageMetricsTrackCommittedLogOperationsAndCollection(t *testing.T) {
	e := splitTestEngine(t)
	ctx := t.Context()
	initial := e.MetricsSnapshot()
	if !initial.SplitStorage || initial.SpoolLimitBytes != e.config.JobLogStorage.SpoolMaxBytes {
		t.Fatalf("unexpected initial storage metrics: %+v", initial)
	}
	const log = "first completed line\n"
	if _, err := e.jobLogAppend(ctx, "metrics-log", 0, []byte(log), true, e.logHardLimit()); err != nil {
		t.Fatal(err)
	}
	data, info, err := e.jobLogRead(ctx, "metrics-log", 0, 512)
	if err != nil || string(data) != log || !info.Final {
		t.Fatalf("committed log = %q, %+v, %v", data, info, err)
	}
	if err := e.collectLogObjects(ctx); err != nil {
		t.Fatal(err)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if err := e.collectLogObjects(canceled); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled collection = %v", err)
	}
	if current := e.MetricsSnapshot(); current.BlobPutTotal <= initial.BlobPutTotal ||
		current.BlobGetTotal <= initial.BlobGetTotal || current.BlobPutNanos <= initial.BlobPutNanos ||
		current.BlobGCScanned <= initial.BlobGCScanned || current.BlobGCDeleted != initial.BlobGCDeleted ||
		current.BlobGCErrors != initial.BlobGCErrors+1 {
		t.Fatalf("unexpected metrics after append, read and collection: before=%+v after=%+v", initial, current)
	}
}
