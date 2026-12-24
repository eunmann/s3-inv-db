# HTTP API

`s3-inv-db-server` exposes the index over JSON and an HTMX-driven SSR
web UI. Page actions (load/unload, browse, compare) submit via
`hx-post` / `hx-get` and the server returns HTML row/level partials
that swap in place — there is no JSON-then-reload pattern.

For startup flags and the JSON config schema see
[configuration](configuration.md). For why auto-load and budgeting
exist, see [operations](operations.md).

## Routes

Every route below is under `base_path`, which is empty unless set:
with `base_path` `/admin/inventory`, the dashboard is
`/admin/inventory/` and the job stream
`/admin/inventory/api/jobs/stream`. `/healthz` also answers at the
root. Links, redirects (`Location`) and the htmx header
`HX-Replace-Url` carry the prefix; scripts read it from the page's
`<meta name="base-path">`.

### HTML pages

| Route | Returns | Notes |
|---|---|---|
| `GET /` | HTML | Dashboard — each configuration's latest loaded run: objects, size, est. cost and change since the previous loaded run; then system status (builds, failures, auto-load, disk budget) |
| `GET /inventories` | HTML | Runs per configuration: what each loaded run holds, load/unload/pin, per-config auto-load settings when the server runs `--auto-load` |
| `GET /browse` | HTML or row partial | Prefix explorer; content-negotiated on `HX-Request` |
| `GET /compare` | HTML or level partial | Compare two runs at one prefix |
| `GET /help` | HTML | Built-in glossary + workflows |
| `GET /healthz` | text/plain `ok` | Liveness probe (no auth, no S3) |
| `GET /static/tailwind.css` | text/css | Embedded compiled stylesheet, ETag-revalidated |
| `GET /static/help.js` | application/javascript | Embedded help-page JS (TOC active-link + filter), ETag-revalidated |
| `GET /static/live.js` | application/javascript | Embedded live job-update script, ETag-revalidated |
| `GET /static/levels.js` | application/javascript | Embedded Browse and Compare script, ETag-revalidated |
| `GET /static/htmx.min.js` | application/javascript | Embedded htmx 1.9.10, so pages load no third-party script; ETag-revalidated |

### HTMX partials

The `POST`s change state and answer without a body; the page then
refreshes what shows the run.

| Route | Method | Notes |
|---|---|---|
| `/partials/runs/{src}/{name}` | GET | One configuration's runs; `?older=1` adds the ones the page folds away |
| `/partials/drawer/{src}/{id}/{run}` | GET | One run's details |
| `/partials/discovered/{src}/{id}/{run}/load` | POST | Submits an async build job: 202, or 204 when the run is already loaded or building. After a failed or cancelled build it is the next attempt |
| `/partials/discovered/{src}/{id}/{run}/unload` | POST | Unload and delete the index: 204 |
| `/partials/discovered/{src}/{id}/{run}/pin` | POST | Set the pin (`pinned=true\|false`): 204 |
| `/partials/browse/direct?inventory_id=&prefix=` | GET | The row of the objects in no child, which a level of 4096+ children loads after the page |
| `/partials/notifications` | GET | Failure-aggregation banner; the layout polls this every 30s |

### JSON APIs

A Go program can call these routes with the [Go client](client.md),
which owns their request and response types.

Every error under `/api` is JSON, `{"error":"<message>"}`: from the
routes, from an unknown path (404) or method (405, with `Allow`), from
a cross-origin refusal (403), from a panic (500), and from the job
stream before it starts. The one exception is the auto-load setting's
script-free form submit, below.

Read-only:

| Route | Notes |
|---|---|
| `GET /api/inventories/{id}` | One inventory's metadata, with `totals`: its objects by storage class as last loaded, at today's prices, kept after it is unloaded (includes `load_duration_ns`, the wall-clock time of the most recent successful load — present and non-zero only when `state == "loaded"`) |
| `GET /api/inventories/{id}/stats?prefix=…` | Per-prefix stats |
| `GET /api/inventories/{id}/descendants?prefix=…&depth=…&limit=…&offset=…` | Depth-walk descendants, paged: `{"descendants":[…],"total":N,"limit":L,"offset":O}`. `limit` defaults to 1000 and is clamped to 10000; `offset` defaults to 0; `total` counts every match. Also accepts `min_count` / `min_bytes` |
| `GET /api/inventories/{id}/top?prefix=&depth=&limit=&by=bytes\|count` | Top-N descendants ranked by metric (also at `/api/top?inventory_id=…`) |
| `GET /metrics` | Prometheus text format — request counters, latency histograms, queue counters. Mounted on the main router. |
| `GET /api/discovered` | List discovered inventories (when discovery configured). `gone` marks a loaded run that is no longer in S3, `discovery_error` what S3 couldn't list or read |
| `GET /api/stats?inventory_id=&prefix=` | Stats for one prefix in one inventory. `no_storage_class` is set, here and in every stats answer, when the inventory has no StorageClass column: there are no tiers and no cost |
| `GET /api/configurations` | Inventory configurations grouped by `<src>/<inv>` with their runs, each with its `totals`; `gone` and `discovery_error` as in `/api/discovered`. A `gone` run stays here after it is unloaded, for its totals |
| `GET /api/browse?inventory_id=&prefix=&sort=&dir=&page=&page_size=&direct=&compare_with=` | Browse one prefix in one run; `sort` is `size`, `objects`, `cost` or `segment` (default `size`, `desc`). `direct=true` adds `direct`, the objects in no child, which reads every child. `compare_with`, another loaded run of the configuration, adds that run's numbers as `before` |
| `GET /api/space?inventory_id=&prefix=&limit=` | [Where the space is](#where-the-space-is-and-what-changed): a few prefixes at any depth |
| `GET /api/changes?from=&to=&prefix=&limit=` | [What changed](#where-the-space-is-and-what-changed) between two runs: a few prefixes at any depth |
| `GET /api/compare?from=&to=&prefix=&sort=&dir=&page=&page_size=&show_unchanged=` | Compare two runs at one prefix (includes PUT API one-time costs). `direct_from` and `direct_to` are the objects in no child |
| `GET /api/disk-budget` | Tracker counters: cap, used, reserved, available, headroom |
| `GET /api/notifications` | Aggregated poll-failure + auto-load-failure list; each has the raw `message` and a one-sentence `summary` |

Mutating:

| Route | Method | Notes |
|---|---|---|
| `/api/inventories` | POST | Register a non-discovered inventory |
| `/api/inventories/{id}/load` | POST | Synchronous load |
| `/api/inventories/{id}/unload` | POST | Unload; a discovered run's cache dir is deleted |
| `/api/inventories/{id}` | DELETE | Remove; a discovered run's cache dir is deleted. **409** while the run is loading (cancel its job first) |
| `/api/inventories/{id}/stats:batch` | POST | Body: `{"prefixes":[...],"show_tiers":bool,"estimate_cost":bool}`. Returns one row per prefix with `found=false` for misses. Cap defaults to 1000; override with `query_batch_max`. |
| `/api/inventories/{id}/pin` | POST | Toggle pin state (`pinned=true|false`); pinned runs are never auto-evicted |
| `/api/configurations/{src}/{name}/auto-load` | POST | Set auto-load + retention for a configuration (`auto_load=on|off`, `retention=N`). **409** when the request changes a setting the config file's `inventories[]` entry sets. Returns JSON, except a non-htmx request whose `Accept` includes `text/html` (a script-free form submit) gets a 303 to `/inventories` on success and a plain-text error otherwise |
| `/api/indexes/refresh` | POST | List the inventory or index source now and start an auto-load poll, instead of waiting for the next interval. Returns `{"auto_load": bool}`, plus `HX-Refresh: true` for an htmx request (the inventories page's Refresh); 503 with no source configured |
| `/api/jobs/{id}/cancel` | POST | Cancel an in-flight job: **202**, or 404 when it is no longer running |
| `/api/jobs/{id}/retry` | POST | Start a new build of a failed or cancelled build job's run: **202**; 404 for no such job, 409 for a job that isn't a failed or cancelled build |

### Where the space is, and what changed

`/api/space` splits a prefix's objects over a few `parts`, prefixes at
any depth below it, and `rest`. A part's `own` numbers leave out the
parts below it, so the parts and `rest` add up to `total` exactly. A
prefix is a part when it holds at least `min_bytes` of its own: the
coarsest of 5, 2, 1, 0.5 and 0.1% of the total that puts half of it in
parts. A chain of single directories shows as its last one.

`/api/changes` does the same for what changed: a prefix is a part when
its own bytes grew or shrank by `min_bytes` or more, which is never less
than 0.1% of the larger run's bytes at the prefix. A move between
storage classes changes no bytes, so it is in no part of its own: it is
in `from` and `to`, by class, and `/api/compare` marks the children it
touched.

`limit` (default 20, at most 1000) is the most parts to list. Past it
`min_bytes` rises, and prefixes of one size stay or go together, so a
prefix spread evenly over very many children has no parts at all. When
every part is a child of the prefix, `all_direct` is set and the
children say as much.

### What the numbers cover

A run's `coverage` says when S3 scanned the bucket, whether noncurrent
versions are in the numbers (`all_versions`), and which columns the
inventory lacks. `noncurrent`, beside a prefix's totals, is how much of
them is noncurrent versions; it is absent when the inventory has no
`IsLatest` column to tell. No inventory lists incomplete multipart
uploads, and storage estimates leave out requests and data transfer.

### Server-Sent Events

`GET /api/jobs/stream` sends `retry: 2000`, then a `job` frame for every
job whose run is still in progress (queued, running, or terminal while
that final state is being written) and a `synced` frame; after that:

| Event | Data |
|---|---|
| `job` | A job's JSON snapshot whenever it changes: `ID`, `InventoryID`, `State`, `Stage`, `StageLabel`, `Step` (the step within the stage, when it has steps, such as finalizing's), the current counter's `StageDone`/`StageTotal` and `StepStartedAt` (when that counter started), `Stages`, … |
| `inventory` | `{"InventoryID": …}` when a run's catalog state changes outside a job (evicted, unloaded, pinned) |
| `listing` | `{"Config": "<source>/<name>"}` when a new S3 listing changed that configuration's runs; without `Config`, when any may have changed |
| `synced` | End of the connect snapshot: `{"Now": …}`, the server's clock |

Frames are coalesced per job and paced to one batch per 250ms, so a
reader sees each job's latest state (terminal states always arrive)
rather than every progress tick. A reader too far behind is
disconnected; it reconnects and resyncs from the snapshot. A `: ping`
comment every 15s keeps idle connections honest. At most 8 streams per
client IP (429 past that).

## Typed identifiers

Two named string types carry identifiers through the server for
compile-time safety; the JSON and the Go client carry both as plain
strings.

- `inventory.ID` — `<source-bucket>/<inventory-name>/<run-timestamp>`,
  primary key for one inventory run. As `{id}` in a path it is one
  escaped segment: `/api/inventories/src%2Finv%2F2026-10-24T01-00Z`.
- `jobs.ID` — random hex-encoded job identifier.

## Async load contract

`POST /partials/discovered/{src}/{id}/{run}/load` returns **202** and
starts a background build. The page's script (`/static/live.js`) follows
`/api/jobs/stream`: it updates the run's stage, percent, time left and
per-stage bar in place, and re-fetches the configuration's runs only
when a job changes state, a run's catalog state changes or S3 lists
other runs. `POST /api/jobs/{id}/cancel` signals the build context; the
run then offers **Retry**.

## Request body limits

Every handler that reads a body caps it and answers **413** when it is
exceeded: 4 KiB for `POST /api/inventories` and the form-encoded
pin / auto-load toggles; for `stats:batch`, about 6 KiB per allowed
prefix (`query_batch_max`, default 1000) — enough for the longest S3
key fully JSON-escaped.

## Cross-origin policy

Mutating requests (POST / PUT / PATCH / DELETE) are rejected by a
same-origin middleware if `Origin` or `Referer` doesn't match the
request host. Reads are public. A reverse proxy must forward the
browser's `Host` unchanged (see
[operations](operations.md#behind-a-reverse-proxy)).
