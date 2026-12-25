# Configuration

Every config key, server flag and environment variable. Per-subcommand
CLI flags are in the [CLI reference](cli.md); the authoritative list is
the `Config` struct in
[`internal/appconfig/appconfig.go`](../internal/appconfig/appconfig.go).

`s3-inv-db-server` and `s3-inv-db` share one JSON file, passed with
`--config`. An explicit flag wins (even when it equals the default),
then the file, then the default. Unknown keys are an error. Each binary
ignores keys it doesn't use: the CLI reads only `verbose`,
`pretty_logs`, `price_table` and `build_event_log`. Check a file with
`s3-inv-db config-check --config <path>` (it doesn't parse sizes,
durations or `base_path`; those fail at server start).

```json
{
  "addr": ":8080",
  "s3_source": "s3://my-bucket/inventory-data/",
  "cache_dir": "/var/cache/s3inv",
  "max_index_disk": "200GB",
  "max_concurrent_jobs": 2,
  "auto_load_poll_interval": "15m",
  "discovery_refresh_interval": "1m",
  "level_cache": "64MiB",
  "trusted_proxies": ["10.0.0.0/8"],
  "allowed_hosts": ["inventory.example.com"],
  "inventories": [
    {"source": "prod-bucket", "name": "daily-inventory", "retention_count": 5},
    {"source": "scratch-bucket", "name": "weekly", "auto_load": false}
  ]
}
```

## Keys

| Key | Flag | Default | What it does |
|---|---|---|---|
| `addr` | `--addr` | `:8080` | Listen address. |
| `s3_source` | `--s3-source` | empty | `s3://bucket/prefix/` where AWS writes inventories. Empty turns discovery off. |
| `index_source` | `--index-source` | empty | `s3://bucket/prefix/` where builds publish indexes (`build --out s3://...`). A load downloads a run's published index instead of building it. Without `s3_source`, the server lists runs from here and never builds. |
| `cache_dir` | `--cache-dir` | `/var/cache/s3inv` | Indexes, build scratch and `state.db`. Required with `s3_source` or `index_source`. |
| `max_index_disk` | `--max-index-disk` | none | Disk cap for loaded indexes, however they were loaded; a fifth is headroom. Setting it turns auto-load on. Without it, nothing is evicted. See [operations](operations.md#disk-budget). |
| `auto_load` | `--auto-load` | on with `max_index_disk`, off without | Load each inventory's newest runs as they arrive. `false` turns it off; `true` without `max_index_disk` refuses to start. |
| `auto_load_poll_interval` | `--auto-load-poll-interval` | `15m` | How often auto-load checks for new runs, after a first check at startup. |
| `auto_load_retention_default` | `--auto-load-retention-default` | `2` | How many of an inventory's newest runs stay loaded, unless its `inventories[]` entry says. |
| `discovery_refresh_interval` | `--discovery-refresh-interval` | `1m` | How often the run list is refreshed. |
| `max_concurrent_jobs` | `--max-concurrent-jobs` | `1` | Builds that run at once. |
| `query_batch_max` | `--query-batch-max` | `1000` | Most prefixes in one batch stats request. |
| `level_cache` | `--level-cache` | `64MiB` | Memory for the full order of levels with 4096+ children, so paging through them reads only the page. `0` turns it off. |
| `trusted_proxies` | `--trusted-proxies` | none | CIDRs or IPs whose `X-Forwarded-For` is believed; otherwise the client IP is the TCP peer. |
| `allowed_hosts` | `--allowed-hosts` | any | Host names or IPs, without ports, that requests may be addressed to. Any other `Host` gets a 421, which stops a web page from reaching the server through a name it controls (DNS rebinding). `/healthz` answers whatever the host. |
| `base_path` | `--base-path` | empty (the root) | URL prefix every route is served under, for a reverse proxy that serves the server at a sub-path, e.g. `/admin/inventory`. `/` plus segments of letters, digits, `-`, `.`, `_` and `~`, with no trailing `/`; any other value refuses to start. `/healthz` also answers at the root. See [operations](operations.md#behind-a-reverse-proxy). |
| `price_table` | `--price-table` | built-in us-east-1 | JSON price table for cost estimates (server and `query`). |
| `build_event_log` | `--event-log` (`build`) | off | `s3-inv-db build` appends its events here as JSON lines. |
| `verbose` | `--verbose` | `false` | Debug-level logs. |
| `pretty_logs` | `--pretty-logs` | `false` | Human-readable logs instead of JSON lines. |

Sizes are strings like `"50GB"`, `"1.5GiB"` or `"64 MiB"` (KB…TB are
powers of 1000, KiB…TiB of 1024). Durations use Go's form: `"90s"`,
`"15m"`, `"1h30m"`.

## `inventories[]`

What auto-load does with one inventory. This file is the only place to
set it: it is read at startup, and the UI shows it.

| Field | If omitted | What it does |
|---|---|---|
| `source` | required | Source bucket (the folder under `s3_source`). |
| `name` | required | Inventory configuration ID. |
| `auto_load` | `true` | `false`: load this inventory's runs only by hand. |
| `retention_count` | `auto_load_retention_default` | How many newest runs to keep loaded. |

## Environment variables

| Variable | What it does |
|---|---|
| `AWS_REGION`, `AWS_ACCESS_KEY_ID`, `AWS_PROFILE`, … | The AWS SDK's standard settings and credential chain. Set `AWS_REGION` to the inventory bucket's region. |
| `AWS_ENDPOINT_URL_S3` | Use a non-AWS S3 server (MinIO, versitygw), with path-style addressing. |
| `GOMEMLIMIT` | Memory limit. Unset: `min(0.85 × cgroup memory.max, 0.6 × RAM)`; see [operations](operations.md#memory). |
| `GOGC` | Left alone when set; otherwise 50 when the limit is 4 GiB or less. |
| `S3INV_MEM_DEBUG=1` | Log build memory stats every 5 s; with `S3INV_MEM_PPROF=1`, also serve pprof on `:6060`. |

Builds need `s3:GetObject` on the manifest and data files; discovery
also needs `s3:ListBucket` on the destination bucket.
Reports encrypted with a KMS key also need `kms:Decrypt` on it
([example policy](getting-started.md#aws-permissions)).
