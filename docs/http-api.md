# HTTP API

`s3-inv-db-server` exposes the index over JSON and an HTMX-driven SSR
web UI. Page actions (load/unload, browse, compare) submit via
`hx-post` / `hx-get` and the server returns HTML partials that swap in
place — there is no JSON-then-reload pattern.

For startup flags and the JSON config schema see
[configuration](configuration.md). For why auto-load and budgeting
exist, see [operations](operations.md).

## Routes

Every route below is under `base_path`, which is empty unless set:
with `base_path` `/admin/inventory`, the overview is
`/admin/inventory/` and the job stream
`/admin/inventory/api/jobs/stream`. `/healthz` also answers at the
root. Links, redirects (`Location`) and the htmx header
`HX-Replace-Url` carry the prefix; scripts read it from the page's
`<meta name="base-path">`.

### HTML pages

| Route | Returns | Notes |
|---|---|---|
| `GET /` | HTML | Overview: one row per inventory, most expensive first, with its newest loaded run's numbers, the change since the run before and what its newest run is doing; an htmx request gets the part that changes |
| `GET /runs/{src}/{name}` | HTML | One inventory's runs, loaded or not, with Load, Cancel, Retry and Unload. `?all=1` adds the ones the page folds away, `?log=<run>` opens a run's build log |
| `GET /browse?inventory=&run=&since=&prefix=` | HTML or level partial | One prefix: where the space is, what changed since another run, its children. `inventory` is `<src>/<name>`; without `run` it is the newest loaded one. Content-negotiated on `HX-Request` |
| `GET /compare?from=&to=&prefix=` | HTML or level partial | Two runs side by side at one prefix |
| `GET /about` | HTML | What the numbers mean and leave out, and the price table |
| `GET /healthz` | text/plain `ok` | Liveness probe (no auth, no S3) |
| `GET /static/tailwind.css` | text/css | Embedded compiled stylesheet, ETag-revalidated |
| `GET /static/source-sans-3.woff2` | font/woff2 | Embedded typeface (licence at `/static/source-sans-3.txt`), ETag-revalidated |
| `GET /static/live.js` | application/javascript | Embedded live job-update script, ETag-revalidated |
| `GET /static/levels.js` | application/javascript | Embedded Browse and Compare script, ETag-revalidated |
| `GET /static/htmx.min.js` | application/javascript | Embedded htmx 1.9.10, so pages load no third-party script; ETag-revalidated |

### HTMX partials

The `POST`s change state and answer without a body; the page then
refreshes what shows the run.

| Route | Method | Notes |
|---|---|---|
| `/partials/discovered/{src}/{id}/{run}/load` | POST | Submits an async build job: 202, or 204 when the run is already loaded or building. After a failed or cancelled build it is the next attempt |
| `/partials/discovered/{src}/{id}/{run}/unload` | POST | Unload and delete the index: 204 |
| `/partials/browse/direct?inventory=&run=&since=&prefix=` | GET | The row of the objects in no child, which a level of 4096+ children loads after the page |
| `/partials/browse/note/{src}/{name}?shown=&since=&latest=` | GET | Browse's note about a newer or failed run |

### JSON APIs

A Go program can call these routes with the [Go client](client.md),
which owns their request and response types.

Every error under `/api` is JSON, `{"error":"<message>"}`: from the
routes, from an unknown path (404) or method (405, with `Allow`), from
a cross-origin refusal (403), from a panic (500), and from the job
stream before it starts.

Read-only:

| Route | Notes |
|---|---|
| `GET /api/inventories/{id}` | One inventory's metadata, with `totals`: its objects by storage class as last loaded, at today's prices, kept after it is unloaded (includes `load_duration_ns`, the wall-clock time of the most recent successful load — present and non-zero only when `state == "loaded"`), and a discovered run's newest build as `job` |
| `GET /api/inventories/{id}/stats?prefix=…` | Per-prefix stats |
| `GET /api/inventories/{id}/descendants?prefix=…&depth=…&limit=…&offset=…` | Depth-walk descendants, paged: `{"descendants":[…],"total":N,"limit":L,"offset":O}`. `limit` defaults to 1000 and is clamped to 10000; `offset` defaults to 0; `total` counts every match. Also accepts `min_count` / `min_bytes` |
| `GET /api/inventories/{id}/top?prefix=&depth=&limit=&by=bytes\|count` | Top-N descendants ranked by metric (also at `/api/top?inventory_id=…`) |
| `GET /metrics` | Prometheus text format — request counters, latency histograms, queue counters. Mounted on the main router. |
| `GET /api/discovered` | List discovered inventories (when discovery configured). `gone` marks a loaded run that is no longer in S3, `discovery_error` what S3 couldn't list or read |
| `GET /api/stats?inventory_id=&prefix=` | Stats for one prefix in one inventory. `no_storage_class` is set, here and in every stats answer, when the inventory has no StorageClass column: there are no tiers and no cost |
| `GET /api/configurations` | Inventory configurations grouped by `<src>/<inv>` with their runs, each with its `totals`; `gone` and `discovery_error` as in `/api/discovered`. A `gone` run stays here after it is unloaded, for its totals |
| `GET /api/browse?inventory_id=&prefix=&sort=&dir=&page=&page_size=&direct=&compare_with=` | Browse one prefix in one run; `sort` is `size`, `objects`, `cost` or `segment` (default `size`, `desc`). `direct=true` adds `direct`, the objects in no child, which reads every child. For a prefix the run lacks, `not_found` is set and `matches` lists up to 50 prefixes it may be the start of. `compare_with`, another loaded run of the configuration, adds that run's numbers as `before` |
| `GET /api/space?inventory_id=&prefix=&limit=` | [Where the space is](#where-the-space-is-and-what-changed): a few prefixes at any depth |
| `GET /api/changes?from=&to=&prefix=&limit=` | [What changed](#where-the-space-is-and-what-changed) between two runs: a few prefixes at any depth |
| `GET /api/compare?from=&to=&prefix=&sort=&dir=&page=&page_size=&show_unchanged=` | Compare two runs at one prefix (includes PUT API one-time costs). `direct_from` and `direct_to` are the objects in no child |
| `GET /api/disk-budget` | Tracker counters: cap, used, reserved, available, headroom |
| `GET /api/notifications` | Failures to list S3 and of auto-loads; each has the raw `message` and a one-sentence `summary` |

Mutating:

| Route | Method | Notes |
|---|---|---|
| `/api/inventories` | POST | Register a non-discovered inventory |
| `/api/inventories/{id}/load` | POST | Load. A discovered run is built in the background: **202** with its `job` (`id`, `state`, `error`), also when it is already building; poll `GET /api/inventories/{id}` until the job ends. A registered index is loaded when it answers **200**. **409** when already loaded, 404 for a run S3 doesn't hold, 503 for a discovered run with no source configured |
| `/api/inventories/{id}/unload` | POST | Unload; a discovered run's cache dir is deleted |
| `/api/inventories/{id}` | DELETE | Remove; a discovered run's cache dir is deleted. **409** while the run is loading (cancel its job first) |
| `/api/inventories/{id}/stats:batch` | POST | Body: `{"prefixes":[...],"show_tiers":bool,"estimate_cost":bool}`. Returns one row per prefix with `found=false` for misses. Cap defaults to 1000; override with `query_batch_max`. |
| `/api/indexes/refresh` | POST | List the inventory or index source now and start an auto-load poll, instead of waiting for the next interval. Returns `{"auto_load": bool}`, plus `HX-Refresh: true` for an htmx request (the overview's Refresh); 503 with no source configured |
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

Costs leave out the storage classes the price table has no price for, and
name them: `unpriced_tiers`, in `cost_estimate` or beside the totals.

`limit` (default 20, at most 1000) is the most parts to list. Past it
`min_bytes` rises, and prefixes of about one size (within a quarter)
stay or go together, so a prefix spread evenly over very many children
has no parts. Nor does one whose parts would hold less than 10% of the
total together: only parts of 5% or more each are listed then. No limit
drops a part of 5% or more. For a prefix with few or no parts,
`children` and `largest_child_bytes` say how evenly it is spread; the
latter is 0 when that is less than 0.1% of the total. When every
part is a child of the prefix, `all_direct` is set and the children say
as much.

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
| `inventory` | `{"InventoryID": …}` when a run's catalog state changes outside a job (evicted, unloaded) |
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

`POST /partials/discovered/{src}/{id}/{run}/load` (or
`/api/inventories/{id}/load`) returns **202** and starts a background
build. The page's script (`/static/live.js`) follows
`/api/jobs/stream`: it updates the run's stage, percent, time left and
build log in place, and re-fetches what the page shows only when a job
changes state, a run's catalog state changes or S3 lists other runs. `POST /api/jobs/{id}/cancel` signals the build context; the
run then offers **Retry**.

## Request body limits

Every handler that reads a body caps it and answers **413** when it is
exceeded: 4 KiB for `POST /api/inventories`; for `stats:batch`, about 6 KiB per allowed
prefix (`query_batch_max`, default 1000) — enough for the longest S3
key fully JSON-escaped.

## Cross-origin policy

Mutating requests (POST / PUT / PATCH / DELETE) are rejected by a
same-origin middleware if `Origin` or `Referer` doesn't match the
request host. Reads are public. A reverse proxy must forward the
browser's `Host` unchanged (see
[operations](operations.md#behind-a-reverse-proxy)).
