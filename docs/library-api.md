# Library API

`pkg/indexread` is the supported external entry point for reading a
built index. Other `pkg/*` packages (`format`, `extsort`, `s3fetch`,
…) are importable but their surfaces target the internal build
pipeline rather than third-party callers — expect churn.

The HTTP server lives in `internal/server` and is not importable. To
call a running server from Go, use the [Go client](client.md).

For the full signature surface use `go doc` or
[pkg.go.dev](https://pkg.go.dev/github.com/eunmann/s3-inv-db/pkg/indexread).
This page documents the things that aren't obvious from signatures
alone.

## Example

```go
import "github.com/eunmann/s3-inv-db/pkg/indexread"

idx, err := indexread.Open("./my-index")
if err != nil {
    log.Fatal(err)
}
defer idx.Close()

stats, ok := idx.StatsForPrefix("data/2024/")
if !ok {
    return // prefix not present in the index
}
fmt.Printf("%d objects, %d bytes\n", stats.ObjectCount, stats.TotalBytes)
```

## Method surface (groups)

- **Lookup**: `Lookup`, `StatsForPrefix`, `Stats`, `PrefixString`,
  `ChildSegment` (the last segment of the prefix at a position, without
  the trailing slash, as a copy that outlives `Close`), `ChildPrefix`
  (a child's prefix and name in one allocation, from its parent's
  prefix), `CompareChildNames` (two children's names in sibling order,
  without allocating).
- **Tree navigation**: `Depth`, `HasChildren`, `Count`,
  `MaxDepth`.
- **Descendants**: `DescendantsAtDepth`, `DescendantsAtDepthFiltered`
  (apply a `Filter{MinCount, MinBytes}` to skip cheap nodes before
  materialising positions), `DescendantsPage` (one `[offset,
  offset+limit)` window of the filtered matches plus their total,
  holding only the page in memory).
- **Top-N**: `TopByBytes`, `TopByCount`, `TopFiltered`, and
  `RankDescendants` (either direction: largest or smallest first). They
  read the depth-block bounds and then about k blocks of stats.
- **Splits**: `SplitSpace` (where a prefix's bytes are) and
  `SplitChanges` (what changed between two indexes): a few prefixes at
  any depth that, with what is left, add up exactly. Their cost follows
  the smallest share listed and the depth, not the index's size.
- **Search**: `MatchPrefix` (the children an unknown prefix may be the
  start of, by binary search).
- **Per-tier**: `HasTierData`, `TierBreakdown`, `TierBreakdownMap`. A tier's
  name is its `TierID.Name()`.
- **Coverage**: `Source` (the bucket, the scan date, the columns the
  inventory had) and `Noncurrent` (the noncurrent versions under a
  prefix; false when the inventory doesn't say which they are).

## Non-obvious invariants

- **Lifetime**: `Index` holds mmap regions; they stay valid until
  `Close`. Don't retain `[]byte` views obtained from internal helpers
  past that point.
- **Concurrency**: every method on `*Index` is safe for concurrent
  reads. Call `Close` exactly once, after all readers have stopped.
- **Misses are not errors**: `Lookup` and `StatsForPrefix` return
  `ok=false` for an absent prefix. `Stats` on an out-of-range position
  returns the zero `Stats{}`. `DescendantsAt*` and `Top*` return
  `(nil, nil)` and `DescendantsPage` an empty page for out-of-bounds
  inputs. `Open`, `Close` and `PrefixString` are the methods that
  surface errors in normal use. A malformed depth index fails `Open`;
  the `error` from `DescendantsAt*`, `DescendantSpan`,
  `DescendantsPage` and `Top*` is non-nil only when a prefix's child
  range on disk leaves its depth (`ErrIndexInconsistent`, a damaged
  `core_stats.bin`).
- **Positions are in level order**: the root, then every depth-1
  prefix, then every depth-2 prefix, each depth in key order. A
  prefix's descendants at one depth are a contiguous range
  (`DescendantSpan`), in key order. See
  [index-format.md](index-format.md#level-order-positions).
- **Root and tier presence**: position 0 is the root prefix `""`.
  `HasTierData` is false for an index with no prefixes, and for one
  built over an inventory without a StorageClass column
  (`NoStorageClass`), whose classes are unknown. A row with an empty
  class is `STANDARD`. A storage class or
  Intelligent-Tiering access tier AWS does not document for S3
  Inventory fails the build (`tiers.ErrUnknownStorageClass`,
  `tiers.ErrUnknownAccessTier`), naming the value, file and key.
