package jobs_test

import (
	"sync"
	"testing"
	"time"

	"github.com/eunmann/s3-inv-db/internal/jobs"
	"github.com/eunmann/s3-inv-db/pkg/extsort/events"
)

const stageDownloading = "downloading"

type captureReporter struct {
	mu      sync.Mutex
	updates []jobs.Update
}

func (c *captureReporter) report(u jobs.Update) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.updates = append(c.updates, u)
}

func (c *captureReporter) last() jobs.Update {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.updates) == 0 {
		return jobs.Update{}
	}

	return c.updates[len(c.updates)-1]
}

func (c *captureReporter) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()

	return len(c.updates)
}

func TestRecorder_StageTransitionsAppendRecords(t *testing.T) {
	rep := &captureReporter{}
	rec := jobs.NewRecorder(rep.report)
	defer rec.Close()

	rec.OnProgress(events.Progress{Stage: "preparing"})
	rec.OnProgress(events.Progress{Stage: stageDownloading})
	rec.OnProgress(events.Progress{Stage: "building"})
	rec.OnProgress(events.Progress{Stage: "done"})

	stages := rec.Snapshot()
	if len(stages) != 4 {
		t.Fatalf("len(stages) = %d, want 4 (preparing, downloading, building, done): %+v", len(stages), stages)
	}
	for i, name := range []string{"preparing", stageDownloading, "building", "done"} {
		if stages[i].Name != name {
			t.Errorf("stages[%d].Name = %q, want %q", i, stages[i].Name, name)
		}
	}
	for i := range 3 {
		if stages[i].InProgress() {
			t.Errorf("stages[%d] (%s) still in-progress after later transition", i, stages[i].Name)
		}
		if stages[i].Duration <= 0 {
			t.Errorf("stages[%d] (%s) Duration not stamped: %v", i, stages[i].Name, stages[i].Duration)
		}
	}
	if !stages[3].InProgress() {
		t.Errorf("final stage should still be in-progress until close")
	}
}

func TestRecorder_StageEndEventOverridesDurationAndBytes(t *testing.T) {
	rep := &captureReporter{}
	rec := jobs.NewRecorder(rep.report)
	defer rec.Close()

	rec.OnProgress(events.Progress{Stage: stageDownloading})
	want := events.StageTiming{
		Stage:    events.StageDownload,
		Duration: 1234 * time.Millisecond,
		Rows:     999,
		Bytes:    8675309,
	}
	rec.Bus().Publish(events.Event{
		Stage:   events.StagePipeline,
		Type:    events.EvtStageEnd,
		Payload: want,
		Time:    time.Now(),
	})

	if !waitFor(50*time.Millisecond, func() bool {
		for _, s := range rec.Snapshot() {
			if s.Name == stageDownloading && s.Duration == want.Duration {
				return true
			}
		}

		return false
	}) {
		t.Fatalf("drainer did not apply EvtStageEnd in time: %+v", rec.Snapshot())
	}
	stages := rec.Snapshot()
	dl := stages[0]
	if dl.Name != stageDownloading {
		t.Fatalf("unexpected stage[0]: %+v", dl)
	}
	if dl.Duration != want.Duration || dl.Bytes != want.Bytes || dl.Rows != want.Rows {
		t.Errorf("stage[0] = %+v, want Duration=%v Bytes=%d Rows=%d", dl, want.Duration, want.Bytes, want.Rows)
	}
	if dl.InProgress() {
		t.Error("stage[0] should be closed after EvtStageEnd")
	}
}

func TestRecorder_MergeStageEndAttachesToBuilding(t *testing.T) {
	rep := &captureReporter{}
	rec := jobs.NewRecorder(rep.report)
	defer rec.Close()

	rec.OnProgress(events.Progress{Stage: stageDownloading})
	rec.OnProgress(events.Progress{Stage: "building"})
	rec.Bus().Publish(events.Event{
		Stage: events.StagePipeline,
		Type:  events.EvtStageEnd,
		Payload: events.StageTiming{
			Stage:    events.StageMerge,
			Duration: 5 * time.Second,
			Rows:     42,
		},
		Time: time.Now(),
	})

	if !waitFor(50*time.Millisecond, func() bool {
		for _, s := range rec.Snapshot() {
			if s.Name == "building" && s.Duration == 5*time.Second {
				return true
			}
		}

		return false
	}) {
		t.Fatalf("merge end did not attach to building stage: %+v", rec.Snapshot())
	}
}

func TestRecorder_ReportFiresOnEveryProgressAndEvent(t *testing.T) {
	rep := &captureReporter{}
	rec := jobs.NewRecorder(rep.report)
	defer rec.Close()

	rec.OnProgress(events.Progress{Stage: stageDownloading})
	rec.OnProgress(events.Progress{Stage: stageDownloading, Done: 3, Total: 10})
	rec.Bus().Publish(events.Event{
		Stage: events.StagePipeline,
		Type:  events.EvtStageEnd,
		Payload: events.StageTiming{
			Stage:    events.StageDownload,
			Duration: time.Second,
			Bytes:    100,
		},
		Time: time.Now(),
	})

	if !waitFor(50*time.Millisecond, func() bool { return rep.count() >= 3 }) {
		t.Fatalf("expected >= 3 reports, got %d", rep.count())
	}
	last := rep.last()
	if len(last.Stages) != 1 || last.Stages[0].Name != stageDownloading {
		t.Errorf("last update stages = %+v", last.Stages)
	}
}

func TestRecorder_CloseIsIdempotentAndStopsDrainer(t *testing.T) {
	rep := &captureReporter{}
	rec := jobs.NewRecorder(rep.report)

	rec.OnProgress(events.Progress{Stage: stageDownloading})
	rec.Close()
	rec.Close()

	defer func() {
		if r := recover(); r != nil {
			t.Errorf("Bus().Publish after Close panicked: %v", r)
		}
	}()
	rec.Bus().Publish(events.Event{
		Stage: events.StagePipeline,
		Type:  events.EvtStageEnd,
	})
}

func TestRecorder_OnProgressAfterCloseIsNoop(t *testing.T) {
	rep := &captureReporter{}
	rec := jobs.NewRecorder(rep.report)
	rec.OnProgress(events.Progress{Stage: stageDownloading})
	before := rep.count()
	rec.Close()
	rec.OnProgress(events.Progress{Stage: "building"})
	if rep.count() != before {
		t.Errorf("post-close OnProgress should not emit; before=%d after=%d", before, rep.count())
	}
}

func TestRecorder_SpillCompletedFeedsDiagnosticsNotStageRows(t *testing.T) {
	// SpillCompleted.Rows is post-aggregation pipeline-internal — it
	// must not pollute the user-facing stage Rows. It does count
	// towards SpillCount/SpillBytes for the build log's diagnostics line.
	rep := &captureReporter{}
	rec := jobs.NewRecorder(rep.report)
	defer rec.Close()

	rec.OnProgress(events.Progress{Stage: stageDownloading})
	rec.Bus().Publish(events.Event{
		Stage: events.StageSpill,
		Type:  events.EvtSpillCompleted,
		Payload: events.SpillCompleted{
			WorkerID: 1, Rows: 500, Bytes: 4096, Duration: 10 * time.Millisecond,
		},
		Time: time.Now(),
	})
	rec.Bus().Publish(events.Event{
		Stage: events.StageSpill,
		Type:  events.EvtSpillCompleted,
		Payload: events.SpillCompleted{
			WorkerID: 2, Rows: 250, Bytes: 2048,
		},
		Time: time.Now(),
	})

	if !waitFor(50*time.Millisecond, func() bool {
		u := rep.last()

		return u.SpillCount == 2 && u.SpillBytes == 6144
	}) {
		t.Fatalf("spill diagnostics did not converge: %+v", rep.last())
	}
	stage := rec.Snapshot()[0]
	if stage.Rows != 0 {
		t.Errorf("Rows after two spills = %d, want 0 (spills do not contribute to Rows)", stage.Rows)
	}
}

func TestRecorder_MergeRoundsAndBytes(t *testing.T) {
	rep := &captureReporter{}
	rec := jobs.NewRecorder(rep.report)
	defer rec.Close()

	rec.OnProgress(events.Progress{Stage: "building"})
	for i := range 3 {
		rec.Bus().Publish(events.Event{
			Stage:   events.StageMerge,
			Type:    events.EvtRoundCompleted,
			Payload: events.BatchCommitted{WorkerID: i},
			Time:    time.Now(),
		})
	}
	rec.Bus().Publish(events.Event{
		Stage: events.StagePipeline,
		Type:  events.EvtStageEnd,
		Payload: events.StageTiming{
			Stage: events.StageMerge, Duration: time.Second,
			Rows: 1000, BytesWritten: 9_876_543,
		},
		Time: time.Now(),
	})

	if !waitFor(50*time.Millisecond, func() bool {
		u := rep.last()

		return u.MergeRounds == 3 && u.MergeBytes == 9_876_543
	}) {
		t.Fatalf("merge diagnostics did not converge: %+v", rep.last())
	}
}

func TestRecorder_BatchCommittedAccumulatesIntoStage(t *testing.T) {
	rep := &captureReporter{}
	rec := jobs.NewRecorder(rep.report)
	defer rec.Close()

	rec.OnProgress(events.Progress{Stage: stageDownloading})
	for range 3 {
		rec.Bus().Publish(events.Event{
			Stage: events.StageParse,
			Type:  events.EvtBatchCommitted,
			Payload: events.BatchCommitted{
				Rows:  100,
				Bytes: 4096,
			},
			Time: time.Now(),
		})
	}
	if !waitFor(50*time.Millisecond, func() bool {
		s := rec.Snapshot()

		return len(s) == 1 && s[0].Rows >= 300
	}) {
		t.Fatalf("batch_committed did not accumulate: %+v", rec.Snapshot())
	}
	stage := rec.Snapshot()[0]
	if stage.Rows != 300 || stage.Bytes != 12288 {
		t.Errorf("accumulator = (rows=%d bytes=%d), want (300, 12288)", stage.Rows, stage.Bytes)
	}
}

func TestRecorder_OnProgressDoesNotClobberStageBytes(t *testing.T) {
	// done/total are a chunk-index progress counter; they must not be
	// written into the stage's byte total (which is the summed object
	// size from BatchCommitted). Regression for the chunk-index clobber.
	rep := &captureReporter{}
	rec := jobs.NewRecorder(rep.report)
	defer rec.Close()

	rec.OnProgress(events.Progress{Stage: stageDownloading})
	rec.Bus().Publish(events.Event{
		Stage:   events.StageParse,
		Type:    events.EvtBatchCommitted,
		Payload: events.BatchCommitted{Rows: 100, Bytes: 8_000_000},
		Time:    time.Now(),
	})
	if !waitFor(50*time.Millisecond, func() bool {
		s := rec.Snapshot()

		return len(s) == 1 && s[0].Bytes == 8_000_000
	}) {
		t.Fatalf("batch bytes did not land: %+v", rec.Snapshot())
	}
	// A later progress tick with a small chunk index must not overwrite
	// the 8 MB byte total.
	rec.OnProgress(events.Progress{Stage: stageDownloading, Done: 3, Total: 16})
	time.Sleep(20 * time.Millisecond)
	if got := rec.Snapshot()[0].Bytes; got != 8_000_000 {
		t.Errorf("stage Bytes after progress tick = %d, want 8000000 (chunk index must not clobber)", got)
	}
}

func TestRecorder_CloseDrainsBufferedEvents(t *testing.T) {
	// Events published right before Close (the pipeline's final
	// StageEnd / diagnostics) must still be drained, not dropped.
	rep := &captureReporter{}
	rec := jobs.NewRecorder(rep.report)

	rec.OnProgress(events.Progress{Stage: stageDownloading})
	rec.Bus().Publish(events.Event{
		Stage: events.StagePipeline,
		Type:  events.EvtStageEnd,
		Payload: events.StageTiming{
			Stage: events.StageDownload, Duration: 2 * time.Second,
			Rows: 777, Bytes: 4242,
		},
		Time: time.Now(),
	})
	// Close immediately — the StageEnd is likely still buffered.
	rec.Close()

	s := rec.Snapshot()
	if len(s) != 1 {
		t.Fatalf("len(stages) = %d, want 1: %+v", len(s), s)
	}
	if s[0].Duration != 2*time.Second || s[0].Rows != 777 || s[0].Bytes != 4242 {
		t.Errorf("buffered StageEnd dropped: stage = %+v", s[0])
	}
}

func TestRecorder_MergeEndDoesNotReopenClosedBuilding(t *testing.T) {
	// The StageMerge end-event fires after the pipeline has moved to
	// "finalizing", which closed "building". Mapping merge timing back
	// onto building must NOT overwrite its (earlier) end time — else
	// finalize time is double-counted. Rows/Bytes still attach.
	rep := &captureReporter{}
	rec := jobs.NewRecorder(rep.report)
	defer rec.Close()

	rec.OnProgress(events.Progress{Stage: "building"})
	rec.OnProgress(events.Progress{Stage: "finalizing"}) // closes building via the transition
	buildingEnd := rec.Snapshot()[0].EndedAt

	rec.Bus().Publish(events.Event{
		Stage: events.StagePipeline,
		Type:  events.EvtStageEnd,
		Payload: events.StageTiming{
			Stage: events.StageMerge, Duration: 99 * time.Second, Rows: 5000,
		},
		Time: time.Now(),
	})
	if !waitFor(50*time.Millisecond, func() bool {
		return rec.Snapshot()[0].Rows == 5000
	}) {
		t.Fatalf("merge end did not attach Rows: %+v", rec.Snapshot())
	}
	building := rec.Snapshot()[0]
	if !building.EndedAt.Equal(buildingEnd) {
		t.Errorf("building EndedAt was overwritten: got %v, want %v (pre-merge-end)", building.EndedAt, buildingEnd)
	}
	if building.Duration == 99*time.Second {
		t.Error("building Duration was overwritten with the full merge-phase duration")
	}
}

func waitFor(timeout time.Duration, cond func() bool) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return true
		}
		time.Sleep(time.Millisecond)
	}

	return cond()
}

// TestRecorder_ForwardsStep checks that a step's progress reaches the
// job with its step name, without opening a timeline stage of its own.
func TestRecorder_ForwardsStep(t *testing.T) {
	rep := &captureReporter{}
	rec := jobs.NewRecorder(rep.report)
	defer rec.Close()

	rec.OnProgress(events.Progress{Stage: "finalizing"})
	rec.OnProgress(events.Progress{Stage: "finalizing", Step: "Writing hash slots", Done: 4, Total: 9})

	last := rep.last()
	if last.Stage != "finalizing" || last.Step != "Writing hash slots" || last.StageDone != 4 || last.StageTotal != 9 {
		t.Errorf("last update = %+v", last)
	}
	if len(last.Stages) != 1 || last.Stages[0].Name != "finalizing" {
		t.Errorf("timeline = %+v, want the finalizing stage only", last.Stages)
	}
}
