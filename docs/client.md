# Go client

`github.com/eunmann/s3-inv-db/client` calls a running
`s3-inv-db-server` over its [JSON API](http-api.md#json-apis). It is
its own Go module and imports only the standard library, so it adds no
dependency to your build. The client owns the API's request and
response types: the server encodes these same types, and the two are
released together.

It covers every JSON route, reads and actions. The job stream
(`/api/jobs/stream`), `/metrics` and the HTML pages are for the web UI
and Prometheus, and are not in the client.

## Install

```bash
go get github.com/eunmann/s3-inv-db/client@v0.3.0
```

Use the client version of the server release you call (see
[Versioning](#versioning)).

## Construct

```go
c, err := client.New("https://portal.example/admin/inventory",
    client.WithHTTPClient(&http.Client{Timeout: 30 * time.Second}),
    client.WithUserAgent("billing-portal/1.4"),
    client.WithHeader("Authorization", "Bearer "+token),
)
```

The base URL is where the server's routes are: its address, plus its
[`base_path`](configuration.md#keys) if one is set, such as
`http://inventory:8080` or `https://portal.example/admin/inventory`. It
must be an absolute `http` or `https` URL without user info, a query or
a fragment; `New` returns `client.ErrInvalidBaseURL` otherwise.

- `WithHTTPClient` sets the `*http.Client` for transport and timeouts.
  The default, `http.DefaultClient`, has no timeout: bound calls with
  their context.
- `WithUserAgent` replaces the default User-Agent, `s3-inv-db-client`.
- `WithHeader` adds a header to every request, such as credentials a
  reverse proxy requires.

A `*client.Client` is safe for concurrent use. Every method takes a
`context.Context`.

## Example

The monthly storage cost of each top-level prefix in every
configuration's newest loaded run, most expensive first:

```go
cfgs, err := c.Configurations(ctx)
if err != nil {
    return err
}
for _, cfg := range cfgs.Configurations {
    var newest client.ConfigurationRun
    for _, run := range cfg.Runs {
        // Run names are UTC timestamps, so they sort by time.
        if run.State == client.StateLoaded && run.Run > newest.Run {
            newest = run
        }
    }
    if newest.ID == "" {
        continue
    }
    page, err := c.Browse(ctx, client.BrowseQuery{InventoryID: newest.ID, Sort: "cost"})
    if err != nil {
        return err
    }
    for _, child := range page.Children {
        fmt.Printf("%s %s: $%.2f/month\n", newest.ID, child.Prefix, float64(child.MonthlyCostMicrodollars)/1e6)
    }
}
```

Run IDs are `<source-bucket>/<inventory-name>/<run>`; the client
escapes them where they go in a path. Costs are in microdollars
(millionths of a US dollar), and fields ending in `Human` are numbers
formatted for people.

Where a run's bytes are, and what grew since the run before, without
walking the tree:

```go
space, err := c.Space(ctx, client.SpaceQuery{InventoryID: newest.ID})
for _, p := range space.Parts {
    fmt.Printf("%s: %d bytes\n", p.Prefix, p.Own.TotalBytes)
}
changes, err := c.Changes(ctx, client.ChangesQuery{From: previous.ID, To: newest.ID})
```

A prefix spread evenly over very many children has few parts or none;
`Children` and `LargestChildBytes` say so.

`Inventory` and `Configurations` give each run's `Totals`, also after it
is unloaded.

## Loading a run

`Load` takes the ID of any run `Configurations` lists, builds it if need
be and returns once it is loaded:

```go
inv, err := c.Load(ctx, "my-bucket/daily/2026-10-24T01-00Z")
switch {
case errors.Is(err, client.ErrLoadFailed):
    // the build failed or was cancelled; err says why
    err = c.RetryJob(ctx, inv.Job.ID)
case errors.Is(err, client.ErrConflict):
    // it is already loaded
}
```

When `ctx` ends first the build goes on: `inv.Job.ID` cancels it
(`CancelJob`), and `Inventory` gives its state.

## Errors

A non-2xx answer is a `*client.Error` with the status code and the
server's message; when a proxy in front of the server answers instead,
the message is its body, trimmed. `errors.Is` tells the common ones
apart:

| Sentinel | Status | For example |
|---|---|---|
| `client.ErrNotFound` | 404 | no such inventory, prefix or running job |
| `client.ErrConflict` | 409 | the inventory is not loaded, or `Load` finds it loaded |
| `client.ErrTooLarge` | 413 | a `BatchStats` body over the server's limit |
| `client.ErrTooManyRequests` | 429 | a proxy in front of the server is rate limiting |
| `client.ErrUnavailable` | 503 | the server has no S3 or index source for a route that needs one |

```go
stats, err := c.InventoryStats(ctx, id, client.StatsQuery{Prefix: "logs/"})
switch {
case errors.Is(err, client.ErrNotFound):
    // no such inventory or prefix
case errors.Is(err, client.ErrConflict):
    // not loaded: c.Load(ctx, id), or wait for auto-load
case err != nil:
    var apiErr *client.Error
    if errors.As(err, &apiErr) {
        log.Printf("server answered %d: %s", apiErr.StatusCode, apiErr.Message)
    }
    return err
}
```

Other errors (a refused connection, a cancelled context, a body that
doesn't decode) are returned wrapped, as Go's HTTP client gives them.

## Versioning

The client is tagged `client/vX.Y.Z` with each server release `vX.Y.Z`,
at the same commit, and the server's own build uses the client from
that commit. A client and a server of one release agree on every
request and response; use the client version that matches the server
you call. The project is pre-release, so the API may change between
releases.

By default a response field the client does not know is ignored, so a
client keeps working against a newer server that added one.
`client.WithStrictDecoding()` turns that into an error; the server's
tests use it to prove the client's types cover every field.
