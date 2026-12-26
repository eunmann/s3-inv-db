# Index Format

The index uses a row-major file format optimized for memory-mapped access. Each prefix has the same row index (its position, in [level order](#level-order-positions)) in every per-prefix file, so `pos → all stats` is one row read in one mmap.

## What's in the index — and what isn't

The index is **prefix-aggregated only**. The smallest unit stored
anywhere is a prefix; there is no per-object record. Each row in
`core_stats.bin` carries the *sum* of `object_count` and `total_bytes`
over every S3 object whose key sits under that prefix, and the
per-tier file does the same per storage class.

What this **rules out** without re-reading the source inventory:

- The size or storage class of a specific object key.
- "Largest 100 objects under this prefix" / per-object distributions.
- Distinguishing a leaf-object key from a deeper prefix in the tree.

This is a deliberate trade — keeping per-object rows would multiply
on-disk size by orders of magnitude. UI and CLI surfaces should
reinforce the prefix-tree mental model (text labels like "child
prefix", "Browse", "Compare") and **avoid file-system or document
metaphors** (folder/file/paper icons, the word "sub-folder") that
imply per-object operations are possible.

## Directory Structure

```
index/
├── manifest.json
├── tiers.json
├── core_stats.bin
├── core_patch.bin                 (only when patching pays)
├── core_patch.rows
├── depth_offsets.u64
├── depth_blocks.u64
├── mph.bin
├── mph_slots.bin
├── prefix_dict.bin
├── prefix_dict.off.u64
├── prefix_tree.bin
├── build.json                     (CLI builds only; not in the manifest)
└── tier_stats/                    (absent with one storage class and no old versions)
    ├── tier_dense.bin             (dense layout), or
    ├── tier_multi.bin             (multi layout)
    ├── tier_multi.rows
    ├── tier_multi.off.u64
    ├── tier_multi.mask            (multi layout, past 8 slots)
    ├── tier_old.bin               (only with noncurrent versions)
    ├── tier_old.rows
    ├── tier_old_patch.bin         (only when patching pays)
    └── tier_old_patch.rows
```

`tiers.json` and the `tier_stats/` files are absent from an index with
no prefixes.

Each prefix is stored in `prefix_tree.bin` as its parent plus one
dictionary segment, described under [Prefix Strings](#prefix-strings)
below.

### How a position ties the files together

A prefix's position is its row in every per-prefix file. The MPHF maps
a prefix string to it; the depth index maps a depth to its rows; each
core row points at its children's rows.

```mermaid
flowchart LR
    P["prefix string"] -->|wyhash| MPH["mph.bin<br/>BBHash partitions"]
    MPH -->|slot| SL["mph_slots.bin<br/>fingerprint + position"]
    SL -->|position| CS["core_stats.bin row<br/>count, bytes, child_start, tier field"]
    CS -. "sentinel value" .-> CP["core_patch.bin<br/>(rank in core_patch.rows)"]
    CS -->|"tier field + position"| TS["tier_stats/<br/>dense row, or multi slots<br/>(rank in tier_multi.rows)"]
    CS -->|position| TO["tier_stats/tier_old.bin<br/>noncurrent count, bytes<br/>(rank in tier_old.rows)"]
    SL -->|position| PT["prefix_tree.bin row<br/>segment ID + parent distance"]
    PT -->|segment ID| PD["prefix_dict.bin / .off.u64"]
    PT -->|parent| PT
    CS -->|"child_start(pos) .. child_start(pos+1)"| CS
    DO["depth_offsets.u64"] -->|"rows of depth d"| CS
    DB["depth_blocks.u64<br/>bounds per 64 rows"] -.->|"skip blocks"| CS
```

Why each structure was chosen: [how it works](how-it-works.md#data-structures).

## File Header

Every binary file except `mph.bin` and `prefix_dict.bin` starts with
the same 20-byte header (the `Header` struct in `pkg/format`), all
fields little-endian:

| Offset | Size | Field | Description |
|--------|------|-------|-------------|
| 0 | 4 | Magic | `0x53334944` ("S3ID" in ASCII) |
| 4 | 4 | Version | Format version (currently `18`) |
| 8 | 8 | Count | Number of rows |
| 16 | 4 | Width | Row stride in bytes |

Data follows as a packed array of fixed-stride rows (`core_stats.bin`,
`tier_dense.bin`, `tier_multi.bin` and `tier_old.bin` put a field-width
descriptor first; see below).

### Variable-width arrays

The `.u64` and `.u32` suffixes name the type a reader decodes to, not
the stored width. The builder stores each of these arrays at the
smallest width in bytes that holds its largest value, and records it in
`Width`:

| File | Width |
|------|-------|
| `depth_offsets.u64` | bytes for the number of rows (1–8) |
| `tier_stats/tier_multi.off.u64` | bytes for the number of stored tier slots (1–8) |
| `prefix_dict.off.u64` | bytes for the segment blob's size (1–8) |

A reader loads 8 bytes at `index × Width` and masks off the bytes
above `Width`. So that this load stays inside the mmap at the last
element, each of these files ends with an 8-byte zero tail pad.

## Core Stats (`core_stats.bin`)

A single row-major file with one row per prefix at its position, plus, when it pays, two patch files for the few values that
don't fit their field (`pkg/format/core_stats.go`, `core_patch.go`).

Layout:

| Offset | Size | Content |
|--------|------|---------|
| 0 | 20 | Header (`Width` = row width in bytes) |
| 20 | 4 | Stride descriptor: one byte per field, its width in bytes; the top bit of the first is set when there are patch files |
| 24 | `Count × Width` | Rows |
| end | 8 | Zero tail pad |

Fields, in row order:

| Field | Width (bytes) |
|-------|---------------|
| object_count | 1–8, patched |
| total_bytes | 1–8, patched |
| child_start | 1–8, patched: the position of the prefix's first child |
| tier_mask | 0–1 |

A field's offset in the row is the sum of the widths before it. On
open the reader checks that the descriptor's widths sum to the
header's `Width`. Rows are packed with no padding: aligning them to
cache lines measured no faster. `tier_mask` holds the prefix's tier
mask, in which bit *i* is set when tier slot *i* (the *i*-th tier in
`tiers.json`) holds data in this prefix, encoded by the tier layout
(see [Tier Statistics](#tier-statistics)): the mask itself, nothing
for the dense layout, or past 8 slots in the multi layout a 1-byte
code. Its width is 0 when no prefix has data outside slot 0; the mask
is then slot 0 for a prefix with data. A prefix's children are the
positions `[child_start(pos), child_start(pos + 1))`, with
`child_start(Count) = Count`; it has children exactly when that range
is not empty.

A field read is one 8-byte little-endian load masked to the field's
width; the tail pad keeps that load inside the mmap on the last row.

### Patched fields

The root and the top levels carry bucket-wide totals, so
a field sized for its largest value would make every row pay for a
handful. Instead the builder picks each patched field's width from the
data:

- It counts rows by the widths their three patched values need, then
  sizes every width combination exactly (rows × widths, plus the patch
  files for the rows that don't fit) and keeps the smallest whose
  exceptions are at most 0.5% of rows. Exceptions cost a rank and a
  table read and sit on the upper levels that listings read most, so
  the cap keeps reads fast (#54). When no narrower width pays for its
  exceptions it uses plain widths and writes no patch files.
- A value that doesn't fit stores the field's all-ones sentinel (a
  value equal to it needs the next width). Its row's bit is set in
  `core_patch.rows`, a ranked bit vector (layout as in
  `tier_multi.rows`), and the row's exact `object_count`,
  `total_bytes` and `child_start` go to `core_patch.bin` (Header,
  `Width` = 24, then three `uint64`s per exception in row order).
- A reader that loads a sentinel from a patched field (one under 8
  bytes in an index with patch files) reads the exact value at
  `rank(pos)` in `core_patch.bin`; every other read is the plain load.

On the 1M-object benchmark fixture the stride is 1 + 5 + 3 + 1 = 10
bytes with 0.02% of rows patched, against 3 + 7 + 3 + 1 = 14 bytes
unpatched.

The widths are chosen before any row is written, so `core_stats.bin`
and the patch files are written once, row by row in position order.
The count and bytes widths are counted as the rows are spooled (see
below). Child starts are known only once every depth's size is, but in
position order row *i*'s child start is above *i*, never below the
previous row's, and the last row's is `Count`. So a child start two or
more bytes narrower than `Count` needs would patch over 99% of rows,
and one byte narrower stays within the 0.5% cap only when `Count` is
within 0.5% above a power of 256. Only then does the builder read back
the rows whose child start needs the full width, a run at the end of
the deepest depths, for their count and bytes widths. The choice is the
one a count over every row's three widths would make. A row that
doesn't match the chosen widths or the planned number of exceptions
fails the build.

### Level-order positions

Positions number the prefixes level by level: the root `""` is 0, then
every depth-1 prefix in key order, then every depth-2 prefix in key
order, and so on. Each depth's prefixes are one contiguous range of
positions, and within it siblings are adjacent and in S3 key order, so
every prefix's children are one contiguous range too:
`[child_start(pos), child_start(pos + 1))`.

```
Key order          Position  child_start
""                 0         1
data/              1         3
data/2024/         3         5
data/2024/01/      5         7
data/2024/02/      6         7
logs/              2         4
logs/app/          4         7
```

The children of `data/` (position 1) are positions `[child_start(1),
child_start(2)) = [3, 4)`: `data/2024/`. Descendants k levels down are
the children of the children's range, k steps of two reads: the
children of positions `[lo, hi)` are `[child_start(lo),
child_start(hi))`. A listing, a filter or a ranking over one level
reads its rows in sequence.

Rows arrive in key order, which is not position order, so the builder
spools each prefix by depth (one file per depth in its temp directory,
about 8 B per prefix, 15 B with noncurrent versions) and writes every per-row file at finalize,
depth by depth: a prefix's first child is the number of rows already
seen at the next depth when it arrives, and its parent is the last row
seen at the depth above. Beside the spool's writes, in pipelined
stages over batches of rows, the builder gathers what fixes every
per-row file's widths (the core and tier statistics above, the segment
count and the widest parent distance below), so at finalize each file
is written once, straight to its final form, and spills each prefix's
MPHF key (21 B) for the hash build.

## Depth Index

Rows are grouped by depth, so the depth index is where each depth
starts, plus stats bounds per block of rows:

| File | Description |
|------|-------------|
| `depth_offsets.u64` | `depth_offsets[d]` = the first position at depth `d`; a trailing sentinel holds the total |
| `depth_blocks.u64` | Per block of 64 consecutive positions of one depth, bounds on their object counts and bytes; then levels of bounds over 64 blocks, 4096 and so on |

The prefixes at depth 2 are positions `[depth_offsets[2],
depth_offsets[3])`. A reader keeps the offsets in memory (one per
depth) and finds a position's depth with a binary search over them.

### Block bounds (`depth_blocks.u64`)

Each depth's rows are cut into blocks of 64 from its first row, the
last block possibly shorter; blocks never span two depths. Depth `d`
has `ceil((depth_offsets[d+1] − depth_offsets[d]) / 64)` blocks, stored
depth after depth, so a reader finds depth `d`'s first block from the
offsets alone and checks the file holds exactly the total on open.
Each block is one 8-byte word of four 16-bit codes,
from the low end: minimum count, maximum count, minimum bytes, maximum
bytes.

A code is a small float: below 1024 it is the value itself; above, its
top 6 bits are an exponent `e ≥ 1` and the value is
`(1024 | low 10 bits) << (e − 1)`, saturating at `2^64 − 1`. Minimums
round down and maximums up, so a block's bounds hold every entry, at
most 0.1% wider than its true extremes. 0.125 B per prefix.

After the last depth's blocks come the levels: for each depth in turn
with more than 64 blocks, a level of words that each merge the bounds
of up to 64 blocks, then a level merging 64 words of that one, until a
level has at most 64 words. The offsets alone give every size, so the
file is still checked exactly on open. The levels add 1/64 of the
blocks' size (0.002 B per prefix).

A search for a depth's rows of at least some size reads down the levels
from the lowest with few words over its span, so it reads the bounds
and blocks around the rows it finds, not one bound per 64 rows. The
splits behind "Where the space is" and "What changed" find a prefix's
large children this way.

Ranked queries (top-N, early size and objects pages) and filtered
descendant pages read the bounds first and skip blocks that can't
contribute. A ranking first finds a value k whole blocks are sure to
reach (the k-th largest of each block's guaranteed best), then scans
blocks in position order, skipping any block whose bound falls below
that value or, with k results held, at or below the k-th (a later
position loses the tie). That reads about k blocks of stats, plus one
bound per block of the span, unless many blocks' maximums lie within
the bounds' rounding (none below 2048, else up to 0.1%) of the k-th
result: the bounds can't rule those out, so they are scanned too, up to
the whole span (O(d)). A filtered page skips
blocks whose maximums fail the filter and counts blocks whose minimums
pass it without reading them. See [`pkg/format/depthblocks.go`](../pkg/format/depthblocks.go)
and [`pkg/indexread/top.go`](../pkg/indexread/top.go).

## MPHF (Minimal Perfect Hash Function)

The MPHF provides O(1) prefix-to-position lookups with BBHash (Limasset et al., 2017), implemented in `pkg/format/bbhash.go`.

| File | Description |
|------|-------------|
| `mph.bin` | BBHash partitions, each with its levels and fallback table (layout below) |
| `mph_slots.bin` | Per BBHash slot, the prefix's fingerprint and its position |

`mph.bin` layout, all little-endian `uint64`, with no file header:

| Words | Content |
|-------|---------|
| 1 | Partition bits `k` (0–16) |

then, for each of the `2^k` partitions in order:

| Words | Content |
|-------|---------|
| 1 | Key count `n` |
| 1 | Level count `L` (0 when every key is in the fallback table) |
| `L` | Each level's length in 64-bit words |
| sum of the lengths | Every level's bit vector, back to back |
| 1 | Fallback entry count `F` |
| `2F` | Each fallback entry's key hash, then its fingerprint, sorted by (hash, fingerprint) |

The file is exactly that long; a reader rejects any other size, more
than 16 partition bits or 64 levels, a level or fallback count the file
cannot hold, a partition whose set bits plus `F` are not `n`, and a
fallback entry out of order or outside its partition. `mph.bin` and
`mph_slots.bin` must agree on the key count: the sum of the `n`.

`mph_slots.bin` layout:

| Offset | Size | Content |
|--------|------|---------|
| 0 | 20 | Header (`Count` = slots, `Width` = 8 + position width) |
| 20 | 1 | Position width in bytes (the bytes the largest position needs) |
| 21 | `Count × Width` | Slots: 8-byte fingerprint, then the position |
| end − 8 | 8 | Zero tail pad |

The fingerprint and the position share a slot, so a lookup reads one
place: 11 bytes per slot on the 2.4M-prefix benchmark fixture.

### BBHash

The top `k` bits of a key hash choose its partition, and each partition is a BBHash of its own keys. Partition `p` owns the slots after every earlier partition's keys. Level 0 is a bit vector of about 2 bits per key of the partition (gamma 2). Each key hash sets the bit chosen by a splitmix64 mix of the hash and the level number. Bits that two keys share are cleared, and those keys move on to the next level, which is sized for them alone. A key's slot is its partition's first slot plus the number of set bits before its own within the partition. The reader lays every partition's bits back to back and builds one rank directory over them, with one count per 512 bits, so that count takes at most eight popcounts; a per-partition offset turns it into the slot. A lookup therefore costs O(levels) however many prefixes the index holds. `mph.bin` holds about 3.3 bits per prefix; with the in-memory rank directory the table is about 3.7 bits per prefix.

The build picks `k` from the key count: about 8K keys per partition up to 256 partitions, then more partitions while one would hold over 2^20 keys. Each partition is built on its own from its keys' spill file, so the build's workers each hold one partition and their number fits the memory budget (a quarter of `GOMEMLIMIT`, 256 MiB without one). The output depends only on the keys, not on the worker count or the order the keys arrive in.

### Lookup Algorithm

1. Hash the prefix with wyhash (final v4.3, `pkg/format/wyhash.go`) and seed 0
2. Take the partition from the key hash's top `k` bits and find the hash's slot in its levels. A hash that sets no bit on any level is looked up in the partition's fallback entries by (key hash, fingerprint) when the table is non-empty; a miss there means the prefix is not in the index
3. Read that slot from `mph_slots.bin`
4. Hash the prefix again with the fixed fingerprint seed (computed once, reused from step 2 on the fallback path); if it matches the slot's fingerprint, return the slot's position, otherwise the prefix doesn't exist

wyhash reads 8 bytes at a time; the byte-at-a-time FNV it replaced was
about 30% of a warm lookup. A non-member query is misreported only if
it lands on an occupied slot and its 64-bit fingerprint also matches
(~2⁻⁶⁴ per lookup). Checking the stored prefix as well would make hits
exact, but walking the prefix tree adds 51–90% LLC misses per lookup
(measured, #53), so lookups stay fingerprint-only.

### Fallback Table

BBHash cannot place two keys with equal 64-bit hashes: they take the same bit on every level. The chance that some two of n prefixes share a hash is 1 − e^(−n²/2⁶⁵), 39% at 4.3 billion prefixes and 93% at 10 billion, so the build expects it. A partition stops adding levels at the first level that places no key, and the keys still unplaced become its fallback entries, keyed by (key hash, fingerprint). That also happens to distinct keys that all collide on one small level, such as two keys sharing a bit of a 64-bit level, so with many partitions a large index often has a few. Keys that share a hash share a partition. The partition's levels own its first slots, and its fallback entry j owns the j-th slot after them. The fingerprint uses its own fixed seed, so prefixes that share a key hash still differ in it. Two prefixes equal in both 64-bit hashes cannot be told apart by a lookup, so the build fails with `ErrMPHFKeyCollision`.

Finding the entries costs one pass over the partition's keys, checking each hash against the sorted leftover hashes. It runs only when some key is left over. The table is empty or a handful of entries, and a lookup that hits a level never reads it.

## Prefix Strings

Every non-root prefix is its parent prefix, one segment, then a slash:
`data/2024/` is `data/` + `2024` + `/`. The prefix tree stores exactly
that, so naming a child is one row read and rebuilding a prefix is one
row read per level.

| File | Description |
|------|-------------|
| `prefix_dict.bin` | The segments, concatenated (no separators): each distinct one once, unless the build's interner budget could not hold them all |
| `prefix_dict.off.u64` | Byte offset for each segment in `prefix_dict.bin`; trailing sentinel marks the end |
| `prefix_tree.bin` | Per prefix in position order: its last segment's ID and the distance back to its parent's position (a row of the level above) |

`prefix_tree.bin` layout:

| Offset | Size | Content |
|--------|------|---------|
| 0 | 20 | Header (`Count` = prefixes, `Width` = row bytes) |
| 20 | 2 | Descriptor: segment ID width (1–4), parent distance width (1–8) |
| 22 | `Count × Width` | Rows: segment ID, then parent distance |
| end | 8 | Zero tail pad |

Both widths come from the largest value in this index. The root `""`
is position 0 and its row is zero; every other row has a distance of at
least 1. Segment IDs number the dictionary's entries in the order they
first appear in key order: the builder interns each prefix's segment as
it spools the prefix, so the spool holds an ID, not the name. The
interner remembers segments in two generations within 1/16 of
`GOMEMLIMIT` (64 MiB with no limit); a segment that comes back only
after a generation's worth of new ones is written again under a new ID.
Readers never look a segment up by name, so a repeat costs only its
bytes: the dictionary has at most one entry per prefix. A row's
distance is the size of the depth above plus its index within its depth
minus its parent's, so the builder keeps the largest such difference
per depth and knows the widest distance once the depths' sizes are
known.

To read the prefix at position `p`, walk to the root collecting segment
IDs (`p -= distance` until `p == 0`), then join their segments in
reverse, each followed by `/`. The listing name of `p` (its last
segment) is the segment of its own row.

Because the builder writes each prefix as its parent plus one segment,
it requires the root first and every prefix after its parent;
`IndexBuilder.Add` rejects a prefix that arrives without its parent
with `ErrMissingParent`. Prefixes must also arrive in strictly
increasing byte order, since readers rely on siblings sitting in byte
order of their full prefixes (compare merges two indexes' children by
it); `Add` rejects a duplicate or out-of-order prefix with
`ErrUnsortedInput`. The aggregator always emits every ancestor, in
sorted order.

Readers read segments in place from the mapped dictionary: one offset
pair and the segment's bytes per level, from the page cache. An open
index keeps nothing per segment on the heap, so a directory per object
(a segment per prefix) costs the server no more memory than a few
shared names (`BenchmarkOpenManySegments`), and Open checks only the
offsets file's shape. A name a reader returns is a copy, so it outlives
the index.

## Tier Statistics

Tier stats give each prefix's `(count, bytes)` per tier listed in
`tiers.json`; tier slot *i* is the *i*-th tier there (ascending tier
ID). The pipeline declares the present tiers (those with data anywhere
in the inventory) before the first row, so tiers with no data get no
slot. A builder that declares none records all 19 tiers.

An all-versions inventory with an `IsLatest` column has two slots per
tier: one for the current objects and, after every tier's, one for the
noncurrent versions, marked `"noncurrent": true` in `tiers.json`. Each
gets a slot only when it has data. A reader adds a tier's two slots up
and reports the noncurrent part beside the sum. In an index of an
inventory with `IsLatest` but no `StorageClass`, `tiers.json` has
`"classes_unknown": true` and two slots, current and noncurrent, that
name no real tier.

Every prefix's per-tier counts and bytes sum exactly to its
`object_count` and `total_bytes`; the builder checks this for every row
and fails the build otherwise. So the files store only what the core
row doesn't already give:

- `tier_old.bin` holds each prefix's noncurrent versions, all tiers
  together, so its current objects are its totals less those;
- a prefix with one tier needs nothing more: its current objects and
  its noncurrent versions are all in that tier;
- in a prefix with several, the highest current slot in the mask is the
  current objects minus the other current slots, and the highest
  noncurrent slot follows the same way from the noncurrent versions.

An index with one tier writes neither layout below. Otherwise
the builder computes the exact size of both layouts below from sums,
ORs and maxima it gathers as the rows are spooled, each with the core
`tier_mask` bytes it needs, and writes the smaller (dense on a tie)
straight to its final files. Each stored slot is a count
then bytes, little-endian, at the widths the layout's largest stored
values need (1–8 bytes each), recorded in a 2-byte descriptor (count
width, bytes width) after the header of `tier_dense.bin`,
`tier_multi.bin` and `tier_old.bin`. Each ends with an 8-byte zero tail
pad.

Tier IDs (0–18) map to S3 storage classes:

| ID | S3 name | Notes |
|----|---|---|
| 0 | `STANDARD` |  |
| 1 | `STANDARD_IA` | Objects of 128 KiB and more |
| 2 | `ONEZONE_IA` | Objects of 128 KiB and more |
| 3 | `GLACIER_IR` | Objects of 128 KiB and more |
| 4 | `GLACIER` | Per-object metadata overhead |
| 5 | `DEEP_ARCHIVE` | Per-object metadata overhead |
| 6 | `REDUCED_REDUNDANCY` | Deprecated by AWS |
| 7 | `INTELLIGENT_TIERING_FREQUENT` | Monitored |
| 8 | `INTELLIGENT_TIERING_INFREQUENT` | Monitored |
| 9 | `INTELLIGENT_TIERING_ARCHIVE_INSTANT` | Monitored |
| 10 | `INTELLIGENT_TIERING_ARCHIVE` | Monitored + Glacier overhead |
| 11 | `INTELLIGENT_TIERING_DEEP_ARCHIVE` | Monitored + Glacier overhead |
| 12 | `INTELLIGENT_TIERING_FREQUENT_SMALL` | Synthetic bucket for IT-Frequent objects < 128 KiB; billed at Frequent rate, excluded from the monitoring fee |
| 13 | `EXPRESS_ONEZONE` |  |
| 14 | `OUTPOSTS` | Capacity-priced: no per-GB price |
| 15 | `SNOW` | Capacity-priced: no per-GB price |
| 16 | `STANDARD_IA_SMALL` | Synthetic bucket for STANDARD_IA objects < 128 KiB, each billed as 128 KiB |
| 17 | `ONEZONE_IA_SMALL` | The same for ONEZONE_IA |
| 18 | `GLACIER_IR_SMALL` | The same for GLACIER_IR |

`pkg/tiers.FromS3` maps an inventory row's `StorageClass` and
`IntelligentTieringAccessTier` to these IDs; a value outside AWS's
documented list fails the build rather than being counted in another
tier.
`pkg/tiers.Resolve(id, size)` puts objects below 128 KiB of
IT-Frequent, STANDARD_IA, ONEZONE_IA and GLACIER_IR in their synthetic
small bucket at ingest time, so cost estimates apply the AWS
minimum-size rules exactly.

### Noncurrent versions (`tier_old.bin`, `tier_old.rows`)

Only an index with noncurrent versions has these files.

| File | Content |
|------|---------|
| `tier_old.rows` | A ranked bit vector (layout as in `tier_multi.rows`) with bit *pos* set for each prefix with noncurrent versions |
| `tier_old.bin` | Header (`Count` = those prefixes, `Width` = slot width), slot-width descriptor, then for the *k*-th of them a slot with the count and bytes of its noncurrent versions |

The slot widths are [patched](#patched-fields) as the core fields are,
within the same 0.5% cap: a value that doesn't fit is stored as all
ones, and `tier_old_patch.bin` (`Width` = 16: count, bytes) holds the
slot's exact values at the rank of *k* in `tier_old_patch.rows`. Without
exceptions there are no patch files. The top bit of the slot-width
descriptor's first byte says whether there are, and a reader refuses an
index that lacks the ones it names.

### Dense (`tier_dense.bin`)

Header (`Count` = prefixes, `Width` = stored slots × slot width), the
slot-width descriptor, then one row per prefix at its position holding
every slot but the last current and the last noncurrent one, zeros
included. Those two are derived. Readers check the row count and width against the
core stats and `tiers.json`. The slots give the mask (a slot holds data
when its count or bytes is nonzero), so the core rows' `tier_mask` has
width 0 and reads 1 for a prefix with data.

### Multi (`tier_multi.bin`, `tier_multi.rows`, `tier_multi.off.u64`, `tier_multi.mask`)

Only prefixes with two or more tiers store anything. With up to 8
slots the core `tier_mask` is the mask (1 byte). Past 8 the mask would
take 2 to 5 bytes in every row, so `tier_mask` is a 1-byte code instead: 0
for no data, *slot* + 1 for a prefix with one tier, `0xFF` for two or
more, whose mask is in `tier_multi.mask`. Either way a prefix with one
tier names that tier's first slot, whether it holds current objects,
noncurrent versions or both; `tier_old.bin` says which.

| File | Content |
|------|---------|
| `tier_multi.bin` | Header (`Count` = stored slots, `Width` = slot width), slot-width descriptor, then for each such prefix in position order the slots in its mask except the highest current and the highest noncurrent one, in slot order |
| `tier_multi.rows` | Header (`Count` = prefixes), a bit vector with bit *pos* set for each such prefix (little-endian `uint64` words), then a rank directory: for every 8 words, the set bits before them |
| `tier_multi.off.u64` | A variable-width array (see above): for the *k*-th such prefix, the index of its first slot in `tier_multi.bin`, plus a trailing sentinel |
| `tier_multi.mask` | Past 8 slots only: a 2-byte array (a byte more per 8 slots past 16) of the *k*-th such prefix's mask |

To read prefix *pos*: `rank(pos)` (a directory entry plus at most eight
popcounts) gives *k*; its slots start at `off[k]`, and past 8 slots its
mask is `mask[k]`.

## Manifest

`manifest.json` lists every index file with its size and checksum,
plus the prefix count and maximum depth. `verify` and
`format.VerifyManifest` check each file's size and checksum against it.

A file's checksum is the CRC-32C of the CRC-32Cs of its 64 MiB pieces,
each 4 bytes big-endian, concatenated in order (one empty piece for an
empty file), as 8 hex digits. It guards against accidental damage
only: the manifest travels with the files, so a cryptographic hash
would authenticate nothing, and CRC-32C runs on the CPU's CRC
instructions. A build hashes each file's bytes as it writes them, so
writing the manifest reads no index file back; a file written without
that, or changed since, is read. Verifying reads every file, hashing
the pieces of every file in parallel on every core.

```json
{
  "created_at": "2026-01-02T03:04:05Z",
  "files": {
    "core_stats.bin": {"checksum": "9f2c41d7", "size": 37988049},
    "tier_stats/tier_multi.bin": {"checksum": "…", "size": 2567019},
    "...": {"checksum": "…", "size": 0}
  },
  "source": {
    "bucket": "my-bucket",
    "scanned_at": "2026-01-01T00:00:00Z",
    "all_versions": true,
    "is_latest": true,
    "storage_class": true,
    "access_tier": false
  },
  "version": 4,
  "node_count": 2374251,
  "max_depth": 7
}
```

`source` is what the index was built from: the inventoried bucket, when
S3 made the inventory (its manifest's `creationTimestamp`; absent when
that doesn't say), whether it lists every version, and which optional
columns every one of its files has. It is what says that a prefix's
noncurrent part is zero rather than unknown.

`version` is the manifest's own version (`ManifestVersion`), separate
from the file-header format version.

`tiers.json` lists the tiers that have a slot in the tier-stats rows
(`id`, `name` and `file` for each, and `noncurrent` for a slot of
noncurrent versions), in slot order.

## Versioning

The format version in file headers lets a reader refuse files it would mis-decode. Version 18 is the current format; readers accept only that version, and an index written by any other version is rebuilt.
