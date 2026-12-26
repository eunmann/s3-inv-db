# Operations

Running `s3-inv-db-server`: what it does on its own, how to size its
disk and memory, and what to watch. Settings are in
[configuration](configuration.md).

## What the server does

- **Discovers runs.** Every `discovery_refresh_interval` (1m) it lists
  `s3_source` for `<source-bucket>/<inventory-id>/<timestamp>/`
  folders. Names outside the charsets AWS allows are skipped with a
  warning: source buckets `a-z 0-9 . -` (3–63 chars), inventory IDs
  `A-Z a-z 0-9 . - _` (1–64 chars, not `.` or `..`).
- **Builds on request.** Load (UI or API) queues a build job and
  returns 202; the page follows progress over server-sent events.
  `max_concurrent_jobs` (1) builds run at once, in the order queued.
- **Auto-loads.** With `max_index_disk` set (and `auto_load` not
  `false`), at startup and every `auto_load_poll_interval` (15m) it
  queues each inventory's newest `retention_count` runs (2) that aren't
  loaded: every inventory's newest run first, then the second ones, so
  when the disk can't hold them all it holds the newest. It doesn't
  bring back a run you unloaded or whose build you cancelled. A failed
  auto-load is tried again at the first poll after a wait that doubles
  from 1 minute to 24 hours (to 1 hour when only the disk budget refused
  it). A build the server was killed in, for running out of memory say,
  counts as failed; one cut off by a shutdown (SIGTERM or SIGINT)
  doesn't. The waits end early when the server is restarted cleanly or
  another run that had failed loads, and loading by hand ignores them.
  To make room it unloads older runs, once the new index is built, and
  never another inventory's newest loaded one; with no room left it
  fails and says so. Turn it off for one inventory in
  [`inventories[]`](configuration.md#inventories).
- **Keeps history.** A run's objects, bytes and storage classes stay on
  its inventory's Runs page after the run is unloaded.
- **Keeps state** (runs and their totals, index ratios, job history) in
  `<cache_dir>/state.db` (SQLite). Finished jobs older than 30 days
  are pruned daily, keeping each run's last 20.

There is no built-in authentication: put the server behind your own
proxy or auth layer and list it in `trusted_proxies`. A server without
one can be reached by any web page open in a browser on its network
through a name the page controls; list the names it is meant to answer
to in `allowed_hosts` to refuse those requests.

## Behind a reverse proxy

- **At a sub-path.** To serve the server under a path of another site,
  set `base_path` (`/admin/inventory`) and forward that path unchanged:
  don't strip the prefix. Every page, partial, API route, the job
  stream, `/static/*` and `/metrics` answer under it, and links,
  redirects and htmx headers carry it. `/healthz` also answers at the
  root, so a load balancer's or container's health check needs no
  prefix.
- **Keep `Host`.** A browser's POST, PUT, PATCH or DELETE is refused
  (403) unless its `Origin`, or else `Referer`, names the request's
  `Host`: the cross-site request forgery check. Forward the browser's
  `Host` header unchanged. nginx replaces it unless told
  `proxy_set_header Host $host;`. With `allowed_hosts` set, list the
  name browsers use.
- **Client IP.** List the proxy in `trusted_proxies`, so logs and the
  limit of 8 job streams per client IP use the client's address from
  `X-Forwarded-For` rather than the proxy's.
- **Streaming.** The job stream (`<base_path>/api/jobs/stream`) is
  server-sent events with a comment every 15s. It sends
  `X-Accel-Buffering: no`, which turns off nginx's buffering; other
  proxies must not buffer `text/event-stream` responses or time out
  reads in under 15s.

```nginx
location /admin/inventory/ {
    proxy_pass http://s3-inv-db:8080;  # no URI: the path is passed as is
    proxy_set_header Host $host;
    proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
}
```

## Disk budget

`max_index_disk` caps the bytes of loaded indexes; a fifth of it is
headroom. A load is admitted if its estimate fits. For a
configuration's first load the estimate is **3.0 × the manifest's data
size for CSV, 2.3 × for Parquet** (whose files are about 1.3× larger
for the same objects). An index's size follows its prefix count, which
no manifest tells: measured on gzipped CSV, indexes are 1.0× (a
directory per object) to 1.5× (typical `year/month/day/...` keys)
their inventory, and 3.0× for the densest seeded layout (about 7
prefixes per object).

After that, a load is estimated from the **index ÷ data ratio of the
configuration's latest built run, plus a quarter**, kept in `state.db`
across restarts and converted by the 1.3× when the format changes. On
the seeded layouts that ratio rose at most 5.5% as a bucket grew and
14% when the keys came sorted instead of shuffled, which the quarter
covers; a format switch on top of both (9% short) can exceed it, and
the load settles at its built size. A learned estimate is held to
0.1–3.0× the data for CSV (0.08–2.3× for Parquet): a corrupt stored
ratio can't reserve nothing, and a tiny run's inflated ratio can't
reserve more than a first load would. To make room the planner
evicts, in order: the same configuration's runs past retention, then
the least recently queried runs. It never evicts a run loaded by hand,
which stays until it is unloaded (a load by hand that fails, is
cancelled or is cut off by a restart doesn't count), or one being read:
eviction waits for in-flight queries before deleting.

No load, by hand or automatic, unloads anything until its index is
built: a run whose build fails or is cancelled never costs a loaded
one. Meanwhile both are on disk, so for as long as the build runs the
indexes can exceed `max_index_disk` by the new one; the scratch space
below allows for it. A load by hand that would replace runs is refused
before it builds when the volume has less free space than its estimate:
unload a run first, which frees its disk at once, or enlarge the
volume. While a load is building, the runs it replaces can't make room
for another.

Once built, a load counts at its measured size. If that puts the
loaded indexes over `max_index_disk` (the headroom absorbs smaller
misses), the planner evicts for the difference; if only runs loaded by
hand are left to evict, the new index is unloaded and deleted and the
load is refused. Until the server restarts, loading that run again
reserves its measured size, so it is refused before rebuilding while
the space is still short.

An index's size is set by prefixes (distinct directories, objects' and
their parents'), not objects: about 28 bytes per prefix when directory
names repeat, plus each distinct name's length when they don't (64
bytes per prefix with a UUID directory per object). A prefix with
noncurrent versions takes about 8 bytes more.

The budget counts indexes only. **Size the volume for scratch too**,
per concurrent build, on top of `max_index_disk`. Scratch and index
together peak at about 35 bytes per prefix when directory names repeat;
names that don't repeat add up to 1.5 times their length. A prefix with
noncurrent versions adds about 10 bytes. **The multiple of the inventory
depends on how deep the keys are**: 1.5× a gzipped CSV inventory with
typical keys, just over 3× with about 7 prefixes per object.

Measured with `BenchmarkPipeline` (`peak_disk_B`, with
`S3INV_DISK_PEAK=1`, the highest of several) on gzipped CSV, 1M objects,
with a 400 MiB `GOMEMLIMIT` so that runs spill:

| Shape | Prefixes | Inventory | Index | Peak | Peak per prefix | Peak ÷ inventory |
|---|---|---|---|---|---|---|
| `realistic` | 2.37M | 53.9 MB | 67.0 MB | 78.0 MB | 33 B | 1.4× |
| `deep_pyramid` | 6.54M | 75.5 MB | 184.3 MB | 230.6 MB | 35 B | 3.1× |
| `unique_dirs` (a UUID per object) | 1.00M | 65.1 MB | 64.0 MB | 77.7 MB | 78 B | 1.2× |
| `hash_dirs` (a SHA-256 per object) | 1.00M | 76.0 MB | 95.9 MB | 130.9 MB | 131 B | 1.7× |

At 10M objects `realistic` (20.6M prefixes) peaked at 722 MB, 35 B per
prefix and 1.3× its inventory.

## Cache directory

```
<cache_dir>/
├── state.db
├── server.lock                     # locked while a server runs
└── <source-bucket>/<inventory-id>/
    ├── <run>/                      # a loaded index
    ├── .<run>.building-*/          # being built, renamed into place when complete
    └── .<run>.scratch-*/           # build scratch
```

One server per cache directory: a second one refuses to start, before it
touches anything. The lock is the kernel's, so it ends with the server
however it exits; the file stays and needs no cleanup. A rolling deploy
that starts the new server before stopping the old one needs a cache
directory for each. On a volume without file locks the server warns and
starts anyway.

A build never leaves a partial index: it writes to the hidden
directory and renames it into place only when complete. At startup the
server marks interrupted jobs `aborted` and interrupted loads `error`
(with Retry), reopens loaded runs, and removes leftover hidden
directories and runs it no longer has loaded, including one that won't
open: the log says why, and the run is rebuilt. It removes only
directories that hold an index manifest, but keep indexes you build
yourself outside `cache_dir`.

## Memory

The memory limit is `GOMEMLIMIT` if set (capped by the cgroup
`memory.max`), otherwise `min(0.85 × cgroup memory.max, 0.6 × RAM)`:
the cgroup also charges page cache and mmap'd pages that the Go limit
doesn't see. At 4 GiB or less, `GOGC` drops to 50 unless set. The
startup log line `process memory limit configured` shows the result.
Only cgroup v2 is read; on v1 set `GOMEMLIMIT`.

Builds spill to stay inside the limit ([how it works](how-it-works.md#building)).
Two concurrent builds both size themselves from the whole limit, so
raise `max_concurrent_jobs` only with memory to spare.

Queries use the page cache: a warm server looking large is expected,
and the kernel takes it back under pressure. A newly loaded index is
prefaulted into the page cache if it fits in 1/8 of the server's
memory alongside the others already prefaulted (Linux 5.14+); an
evicted 2.4M-prefix index plus 1000 lookups took 36 ms instead of
77 ms. After a restart the server serves first and prefaults in the
background. Default readahead is kept on purpose: `MADV_RANDOM`
helps only workloads of a few queries per cold period (#50, #77).

## Inventory format

Configure inventories as **Apache Parquet** where you can. Builds read
CSV (gzip) and Parquet (Snappy) alike, but gunzipping and parsing CSV
is the largest part of a build's input cost. In a 10M-object build on
4 vCPUs, a Parquet inventory built 9% faster with 11% less CPU than
the same objects as CSV, and 17% faster with 22% less CPU when it
listed old versions (the BenchmarkPipeline `format=parquet` shapes).
Only the [columns a build uses](how-it-works.md#reading-parquet) are
downloaded. ORC isn't supported.

## Builds outside the server

By default the server builds indexes itself. To build elsewhere (a
batch job, a bigger machine, CI) and only serve on the server:

```bash
s3-inv-db build --s3-manifest s3://inv/.../<source>/<inventory>/<run>/manifest.json \
  --out s3://indexes/prod/
```

The build uploads the index to
`s3://indexes/prod/<source>/<inventory>/<run>/`, its `manifest.json`
last: a run without one is still uploading and is ignored, as is one
whose manifest is of another version (published by an incompatible
build; republish it). Point the
server at it with `index_source: "s3://indexes/prod/"`:

- with `s3_source` too, loading a run downloads its published index if
  there is one, and builds in-process otherwise;
- without `s3_source`, the server lists runs from `index_source` and
  only downloads. It then needs no access to the inventories.

A download is verified against the manifest's CRC-32C checksums before
the index is used. Without `s3_source` it counts against the disk
budget at its exact size, read from the published manifest; with
`s3_source` too, a load reserves the same estimate as an in-process
build (the inventory's size times its learned or format's ratio), since the server
doesn't yet know whether it will download or build. The server notices new runs at the next poll; to make it look
now, call `POST /api/indexes/refresh` (for example as the build job's
last step).

```mermaid
flowchart LR
    T["Trigger"] --> B["s3-inv-db build<br/>--out s3://indexes/..."]
    B --> I[("Index bucket<br/>manifest.json last")]
    B -. "POST /api/indexes/refresh" .-> S["Server<br/>index_source"]
    I --> S
```

What triggers the build is up to you; the server doesn't consume
events. Common choices:

- **Cron** (or a CI schedule): run `build` after the inventory's usual
  delivery time.
- **EventBridge:** a rule on `Object Created` for keys ending in
  `manifest.json` in the inventory bucket starts an AWS Batch or ECS
  task running `build` with that key. The server image works as the
  task image: it includes the CLI (entrypoint `s3-inv-db`, command
  `build --s3-manifest ... --out s3://...`).
- **S3 event notification:** a notification on `manifest.json` invokes
  a Lambda that starts the same ECS task.

Permissions: the build role reads the inventory bucket (`s3:GetObject`,
`s3:ListBucket`) and writes the index prefix (`s3:PutObject`,
`s3:DeleteObject`); the server role only reads the index bucket
(`s3:GetObject`, `s3:ListBucket`), plus the inventories if it also
builds.

## Monitoring

- `GET /healthz`: liveness.
- `GET /metrics`: Prometheus metrics.
- `GET /api/disk-budget`: cap, used, reserved, headroom, available.
- `GET /api/notifications`: recent failures. The Overview shows each in
  its inventory's row.
- Build logs (info): `ingest phase complete`, `merge phase complete`
  and one `finalize step complete` per finalize step, each with its
  duration and how long it waited on storage: `major_faults`,
  `storage_read`/`storage_written`, and on Linux the system's
  `file_refaults` (page-cache thrash) and `io_stall_full`. The prefix
  hash builds beside the depth ordering, so its step covers only the
  part after it; `prefix hash build complete` logs its whole
  `duration` and how much of it ran `beside_row_writes`.

| Symptom | Likely cause | Fix |
|---|---|---|
| Low CPU during a build | S3 bandwidth | More vCPUs or network |
| Slow build, many run files | Spilling under a tight limit | Raise `GOMEMLIMIT` |
| Long final build phase | Ordering rows by depth and building the prefix hash | Expected past ~5M prefixes; both use more cores |
| A finalize step with high `major_faults` | Its scratch files don't fit in the page cache | More RAM, or fewer indexes loaded during builds |
| First queries slow | Cold page cache | Expected; prefault covers new loads |
| Load refused | Budget full of runs loaded by hand, or the volume can't hold the new index beside the runs it replaces | Unload one, raise `max_index_disk` or enlarge the volume |
