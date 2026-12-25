package handlers

import (
	"context"
	"strconv"
	"strings"
	"time"

	"github.com/eunmann/s3-inv-db/internal/jobs"
	"github.com/eunmann/s3-inv-db/internal/templates"
	"github.com/eunmann/s3-inv-db/pkg/humanfmt"
)

// maxAttempts caps the walk back over a run's builds, so a circular link
// can't run forever.
const maxAttempts = 10

// BuildLog is what is known about how a run got here: its last build step
// by step, the ones before it, and where its data is.
type BuildLog struct {
	// Job is the last build, nil when the run was never built.
	Job *jobs.Job
	// Error is the last build's failure, raw.
	Error    string
	Took     string
	Steps    []BuildStep
	Attempts []string
	// Baseline is how long the inventory's last successful build took;
	// Left and Deadline are when this one ends if it takes as long. Set
	// while it runs.
	Baseline string
	Left     string
	Deadline time.Time
	// Source is the run's manifest and files, one fact a line.
	Source []string
}

// BuildStep is one stage of a build: "Downloading & parsing" and "12s,
// 31.0K objects, 2.6K/s".
type BuildStep struct {
	StartedAt time.Time
	Label     string
	Detail    string
	Running   bool
	Failed    bool
}

func (h *Handlers) buildLog(ctx context.Context, run *RunView) *BuildLog {
	log := &BuildLog{Job: run.LatestJob, Error: run.ErrorText()}
	info, _ := h.manager.Get(run.CompositeID())
	took := info.LoadDuration
	if j := run.LatestJob; j != nil {
		log.Steps = buildSteps(j)
		log.Attempts = h.earlierAttempts(ctx, j)
		if j.State.IsLive() {
			h.addBaseline(ctx, log)
		} else if took <= 0 {
			took = buildDuration(j)
		}
	}
	if took > 0 && !run.Busy() {
		log.Took = humanfmt.Duration(took)
	}
	add := func(cond bool, fact string) {
		if cond {
			log.Source = append(log.Source, fact)
		}
	}
	add(run.ManifestKey != "", "Manifest: "+run.ManifestKey)
	add(run.FileCount > 0, templates.Plural(run.FileCount, "data file", "data files")+", "+humanfmt.BytesUint64(uint64(max(run.TotalBytes, 0)))+" "+run.FileFormat)
	add(run.State.IsLoaded(), "Index: "+humanfmt.BytesUint64(info.IndexBytes)+", "+humanfmt.CountUint64(info.NodeCount)+" prefixes")

	return log
}

// buildDuration prefers the stages' sum: the stored start and end are
// whole seconds, so a fast build would come out as 0.
func buildDuration(j *jobs.Job) time.Duration {
	var sum time.Duration
	for _, s := range j.Stages {
		sum += max(s.Duration, 0)
	}
	if sum == 0 && !j.StartedAt.IsZero() && !j.FinishedAt.IsZero() {
		return j.FinishedAt.Sub(j.StartedAt)
	}

	return sum
}

func buildSteps(j *jobs.Job) []BuildStep {
	var steps []BuildStep
	for _, s := range j.Stages {
		if s.Name == "done" {
			continue // an end mark, not a stage
		}
		step := BuildStep{StartedAt: s.StartedAt, Label: templates.StageLabel(s.Name), Running: s.InProgress() && j.State.IsLive(), Failed: s.Err != ""}
		var parts []string
		took := s.Duration
		if step.Running {
			took = time.Since(s.StartedAt)
		} else if d := templates.DurationFromNs(took.Nanoseconds()); d != "" {
			parts = append(parts, d)
		}
		if s.Rows > 0 {
			parts = append(parts, humanfmt.CountUint64(s.Rows)+rowsNoun(s.Name, s.Rows))
			if rate := templates.ThroughputRate(s.Rows, took); rate != "" {
				parts = append(parts, rate)
			}
		}
		step.Detail = strings.Join(parts, ", ")
		steps = append(steps, step)
	}

	return steps
}

// rowsNoun is what a stage counts, in the number that fits.
func rowsNoun(stage string, n uint64) string {
	one, many := "", ""
	switch stage {
	case "downloading":
		one, many = " object", " objects"
	case "building":
		one, many = " prefix", " prefixes"
	}
	if n == 1 {
		return one
	}

	return many
}

// earlierAttempts is one line for each build before latest, newest first.
func (h *Handlers) earlierAttempts(ctx context.Context, latest *jobs.Job) []string {
	var out []string
	for id := latest.PrevJobID; id != "" && len(out) < maxAttempts; {
		prev, err := h.jobStore.Get(ctx, id)
		if err != nil {
			break
		}
		line := "Attempt " + strconv.Itoa(prev.AttemptCount) + " " + string(prev.State)
		if !prev.FinishedAt.IsZero() {
			line += ", " + templates.Timestamp(prev.FinishedAt)
		}
		if d := buildDuration(&prev); d > 0 {
			line += ", after " + humanfmt.Duration(d)
		}
		if s := summarizeBuildError(prev.Error); s != "" {
			line += ": " + s
		}
		out = append(out, line)
		id = prev.PrevJobID
	}

	return out
}

// addBaseline estimates a running build's end from the inventory's last
// successful one; nothing once it ran longer.
func (h *Handlers) addBaseline(ctx context.Context, log *BuildLog) {
	j := log.Job
	prev, err := h.jobStore.LatestSuccessfulBuildForConfig(ctx, j.InventoryID.ConfigID(), j.ID)
	if err != nil {
		return
	}
	baseline := buildDuration(&prev)
	if baseline <= 0 {
		return
	}
	log.Baseline = humanfmt.Duration(baseline)
	if j.State != jobs.StateRunning || j.StartedAt.IsZero() {
		return
	}
	if left := baseline - time.Since(j.StartedAt); left > 0 {
		log.Left, log.Deadline = humanfmt.Duration(left), time.Now().Add(left)
	}
}
