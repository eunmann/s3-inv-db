// Package templates provides HTML template rendering with embedded templates.
package templates

import (
	"embed"
	"errors"
	"fmt"
	"html/template"
	"io"
	"io/fs"
	"maps"
	"time"

	"github.com/eunmann/s3-inv-db/pkg/humanfmt"
)

// formatETAAt produces a human-readable remaining-time estimate
// relative to the provided "now". Returns the empty string when an
// estimate isn't meaningful — no start time, no progress yet, or
// already at/past completion. The clock is parameterised so golden
// tests can pin time.
func formatETAAt(now, startedAt time.Time, done, total int64) string {
	if startedAt.IsZero() || done <= 0 || total <= 0 || done >= total {
		return ""
	}
	elapsed := now.Sub(startedAt)
	if elapsed <= 0 {
		return ""
	}
	remaining := time.Duration(float64(elapsed) * float64(total-done) / float64(done))

	return humanfmt.Duration(remaining)
}

// progressPct rounds done/total to a whole-percent integer for display.
// Returns 0 when total is zero so callers can do `{{if gt (progressPct …) 0}}`.
func progressPct(done, total int64) int {
	if total <= 0 || done <= 0 {
		return 0
	}
	if done >= total {
		return 100
	}

	return int(float64(done) * 100.0 / float64(total))
}

// stageLabel renders pipeline phase names from the build pipeline.
func stageLabel(stage string) string {
	switch stage {
	case "preparing":
		return "Preparing"
	case "initializing":
		return "Initializing"
	case stageDownloading:
		return "Downloading & parsing"
	case stageMerging:
		return "Merging spilled runs"
	case stageFetching:
		return "Fetching published index"
	case stageBuilding:
		return "Building index"
	case stageFinalizing:
		return "Finalizing"
	case "done":
		return "Done"
	default:
		return stage
	}
}

// durationFromNs renders a nanosecond count as a humanised duration.
// Returns "" for non-positive inputs so templates can hide empty slots.
func durationFromNs(ns int64) string {
	if ns <= 0 {
		return ""
	}

	return humanfmt.Duration(time.Duration(ns))
}

// Span exposes span to other packages: d in whole units, "1m5s".
func Span(d time.Duration) string { return span(d) }

// Clock exposes clockSince to other packages.
func Clock(now, t time.Time) string { return clockSince(now, t) }

// StageLabel exposes stageLabel to other packages (the build log).
func StageLabel(stage string) string { return stageLabel(stage) }

// DurationFromNs exposes durationFromNs to other packages.
func DurationFromNs(ns int64) string { return durationFromNs(ns) }

// ThroughputRate formats rows/duration as a humanised per-second rate.
// Returns "" when either input is zero so callers can render conditionally
// without an extra template guard.
func ThroughputRate(rows uint64, d time.Duration) string {
	if rows == 0 || d <= 0 {
		return ""
	}
	rate := float64(rows) / d.Seconds()

	return humanfmt.Count(int64(rate)) + "/s"
}

// TierLabel converts a raw S3 storage-class identifier (e.g.
// "INTELLIGENT_TIERING_FREQUENT_SMALL") into a friendlier label
// ("Intelligent-Tiering Frequent (< 128 KiB)") for UI rendering.
// Unknown tiers fall back to the raw name.
func TierLabel(raw string) string {
	switch raw {
	case "STANDARD":
		return "Standard"
	case "STANDARD_IA":
		return "Standard-IA"
	case "ONEZONE_IA":
		return "One Zone-IA"
	case "GLACIER_IR":
		return "Glacier Instant Retrieval"
	case "GLACIER":
		return "Glacier Flexible Retrieval"
	case "DEEP_ARCHIVE":
		return "Glacier Deep Archive"
	case "REDUCED_REDUNDANCY":
		return "Reduced Redundancy"
	case "INTELLIGENT_TIERING_FREQUENT":
		return "Intelligent-Tiering Frequent"
	case "INTELLIGENT_TIERING_INFREQUENT":
		return "Intelligent-Tiering Infrequent"
	case "INTELLIGENT_TIERING_ARCHIVE_INSTANT":
		return "Intelligent-Tiering Archive Instant"
	case "INTELLIGENT_TIERING_ARCHIVE":
		return "Intelligent-Tiering Archive"
	case "INTELLIGENT_TIERING_DEEP_ARCHIVE":
		return "Intelligent-Tiering Deep Archive"
	case "INTELLIGENT_TIERING_FREQUENT_SMALL":
		return "Intelligent-Tiering Frequent (< 128 KiB)"
	case "STANDARD_IA_SMALL":
		return "Standard-IA (< 128 KiB)"
	case "ONEZONE_IA_SMALL":
		return "One Zone-IA (< 128 KiB)"
	case "GLACIER_IR_SMALL":
		return "Glacier Instant Retrieval (< 128 KiB)"
	case "EXPRESS_ONEZONE":
		return "Express One Zone"
	case "OUTPOSTS":
		return "Outposts"
	case "SNOW":
		return "Snow"
	}

	return raw
}

//go:embed templates/*.html templates/partials/*.html
var embeddedTemplates embed.FS

// Sentinel errors for template helper argument validation.
var (
	errPageNotFound = errors.New("page template not found")
)

// Renderer manages HTML template rendering.
//
// Each page template is fully resolved at load time (layout + every partial +
// the page itself) and stored in its own *template.Template tree. RenderPartial
// uses a separate partials-only tree. We never call Clone — html/template
// forbids cloning a tree after it has been executed, which would break every
// request after the first.
type Renderer struct {
	pages    map[string]*template.Template
	partials *template.Template
	funcMap  template.FuncMap
	now      func() time.Time
	base     BasePath
}

// Option configures a Renderer at construction time.
type Option func(*Renderer)

// WithBasePath serves every URL the templates write under base.
func WithBasePath(base BasePath) Option {
	return func(r *Renderer) { r.base = base }
}

// New creates a new template renderer with the embedded templates parsed.
// HTML hot-reload during local development is handled by Air watching
// templates/*.html files (per .air.toml) — Air rebuilds the binary on
// HTML change, which re-runs the embed.FS load on startup. There's no
// in-process devMode-reload path because there doesn't need to be.
func New(opts ...Option) (*Renderer, error) {
	r := &Renderer{now: time.Now}
	for _, opt := range opts {
		opt(r)
	}
	r.funcMap = r.buildFuncMap()
	if err := r.loadTemplates(); err != nil {
		return nil, err
	}

	return r, nil
}

// buildFuncMap composes the per-domain func sub-maps and binds the
// time-aware helpers to the renderer's clock.
func (r *Renderer) buildFuncMap() template.FuncMap {
	out := template.FuncMap{}
	for _, sub := range []template.FuncMap{
		r.formatFuncs(),
		r.urlFuncs(),
		jobFuncs(),
	} {
		maps.Copy(out, sub)
	}

	return out
}

// FuncMap returns a default-clock, root-served function map. Kept for
// tests and callers that don't need the time-injection plumbing.
func FuncMap() template.FuncMap {
	return (&Renderer{now: time.Now}).buildFuncMap()
}

// urlFuncs build every URL a template writes, under the renderer's base
// path. Templates write a literal app path as {{path "/browse"}}.
func (r *Renderer) urlFuncs() template.FuncMap {
	base := r.base

	return template.FuncMap{
		"path":     base.Path,
		"basePath": func() string { return string(base) },
		"assetURL": func(name string) string { return base.Path(assetURL(name)) },
		"navLinks": func() []NavLink { return navLinks(base) },
	}
}

// formatFuncs covers byte / count / time / cost / tier label
// rendering. Receiver-bound so the time helpers can read the
// renderer's clock (defaults to time.Now).
func (r *Renderer) formatFuncs() template.FuncMap {
	now := r.now
	if now == nil {
		now = time.Now
	}

	return template.FuncMap{
		"timestamp":          Timestamp,
		"formatTimeRelative": func(t time.Time) string { return formatTimeRelativeAt(now(), t) },
		"clock":              func(t time.Time) string { return clockSince(now(), t) },
		"formatETA": func(startedAt time.Time, done, total int64) string {
			return formatETAAt(now(), startedAt, done, total)
		},
		"progressPct": progressPct,
		"tierLabel":   TierLabel,
		"plural":      Plural,
	}
}

// jobFuncs renders a build's progress.
func jobFuncs() template.FuncMap {
	return template.FuncMap{
		"stageLabel":   stageLabel,
		"liveSegments": liveSegments,
		"rfc3339":      rfc3339,
	}
}

// formatTimeRelativeAt is formatTimeRelative parameterised on "now"
// so golden tests can pin time.
func formatTimeRelativeAt(now, t time.Time) string {
	if t.IsZero() {
		return "-"
	}
	since := now.Sub(t)
	switch {
	case since < time.Minute:
		return "just now"
	case since < time.Hour:
		return fmt.Sprintf("%d min ago", int(since.Minutes()))
	case since < 24*time.Hour:
		return fmt.Sprintf("%d hr ago", int(since.Hours()))
	default:
		return Timestamp(t)
	}
}

// Timestamp is t in UTC with its year and zone.
func Timestamp(t time.Time) string {
	if t.IsZero() {
		return ""
	}

	return t.UTC().Format("Jan 2, 2006 15:04 UTC")
}

func (r *Renderer) loadTemplates() error {
	srcs, err := readTemplates(embeddedTemplates)
	if err != nil {
		return err
	}

	// Partials-only tree for RenderPartial.
	partials := template.New("partials").Funcs(r.funcMap)
	for name, src := range srcs.Partials {
		if _, err := partials.New(name).Parse(src); err != nil {
			return fmt.Errorf("parse partial %s: %w", name, err)
		}
	}
	r.partials = partials

	// One fully-resolved tree per page: layout + every partial + the page.
	r.pages = make(map[string]*template.Template, len(srcs.Pages))
	for pageName, pageSrc := range srcs.Pages {
		t := template.New(pageName).Funcs(r.funcMap)
		if _, err := t.Parse(srcs.Layout); err != nil {
			return fmt.Errorf("parse layout for %s: %w", pageName, err)
		}
		for partialName, partialSrc := range srcs.Partials {
			if _, err := t.New(partialName).Parse(partialSrc); err != nil {
				return fmt.Errorf("parse partial %s for page %s: %w", partialName, pageName, err)
			}
		}
		if _, err := t.Parse(pageSrc); err != nil {
			return fmt.Errorf("parse page %s: %w", pageName, err)
		}
		r.pages[pageName] = t
	}

	return nil
}

// templateSources groups the three text bundles loaded from disk: the
// layout, the keyed partials, and the keyed pages. Returned together
// from readTemplates so loadTemplates can wire them up.
type templateSources struct {
	Partials map[string]string
	Pages    map[string]string
	Layout   string
}

// readTemplates loads layout + partials + page sources from any fs.FS
// rooted at the project layout (templates/, templates/partials/).
func readTemplates(src fs.FS) (templateSources, error) {
	layoutBytes, err := fs.ReadFile(src, "templates/layout.html")
	if err != nil {
		return templateSources{}, fmt.Errorf("read layout: %w", err)
	}
	partials, err := readDirFiles(src, "templates/partials", false)
	if err != nil {
		return templateSources{}, err
	}
	pages, err := readDirFiles(src, "templates", true)
	if err != nil {
		return templateSources{}, err
	}
	delete(pages, "layout.html")

	return templateSources{
		Layout:   string(layoutBytes),
		Partials: partials,
		Pages:    pages,
	}, nil
}

// Enumerates a directory and returns a map of either path→content
// (full path key) or basename→content. The partials code path needs
// full paths (used as the parsed template name); pages key by basename.
func readDirFiles(src fs.FS, dir string, basenameKey bool) (map[string]string, error) {
	entries, err := fs.ReadDir(src, dir)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", dir, err)
	}
	out := make(map[string]string, len(entries))
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		path := dir + "/" + entry.Name()
		content, err := fs.ReadFile(src, path)
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", path, err)
		}
		key := path
		if basenameKey {
			key = entry.Name()
		}
		out[key] = string(content)
	}

	return out, nil
}

// BasePath is the URL prefix the templates write every URL under.
func (r *Renderer) BasePath() BasePath { return r.base }

// Render renders a full page template.
func (r *Renderer) Render(w io.Writer, name string, data any) error {
	t, ok := r.pages[name]
	if !ok {
		return fmt.Errorf("%w: %s", errPageNotFound, name)
	}
	if err := t.ExecuteTemplate(w, "layout", data); err != nil {
		return fmt.Errorf("execute template %s: %w", name, err)
	}

	return nil
}

// RenderPartial renders a partial template without layout.
func (r *Renderer) RenderPartial(w io.Writer, name string, data any) error {
	if err := r.partials.ExecuteTemplate(w, "templates/partials/"+name, data); err != nil {
		return fmt.Errorf("execute partial template %s: %w", name, err)
	}

	return nil
}
