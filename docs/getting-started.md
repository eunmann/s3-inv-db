# Getting started

Turn on S3 Inventory, install the binaries, build an index from one
inventory run, query it, then serve every run.

## Turn on S3 Inventory

Skip this if the bucket already has an inventory with the fields below.
AWS writes the reports of the bucket you want to measure (the *source*)
to a *destination* bucket in the same region. The first one
[can take up to 48 hours](https://docs.aws.amazon.com/AmazonS3/latest/userguide/configure-inventory.html).

| Setting | Choose | Why |
|---|---|---|
| Format | Parquet, or CSV | Parquet builds faster. ORC is refused. |
| `Size` | required | A build fails without it. |
| `StorageClass` | recommended | Without it there are no storage classes and no costs. |
| `IntelligentTieringAccessTier` | if you use Intelligent-Tiering | Without it, all of that class is priced as Frequent Access. |
| Versions | `Current`, or `All` | `All` also counts old versions, which you pay for too. AWS then adds `VersionId`, `IsLatest` and the delete marker flag itself: `IsLatest` tells old versions apart, and delete markers are not counted. |

Other fields are ignored; they only make the reports larger.

In the S3 console: source bucket → **Management** → **Create inventory
configuration**. The console also adds the policy that lets S3 write to
the destination bucket. With the AWS CLI, first
[add that policy](https://docs.aws.amazon.com/AmazonS3/latest/userguide/configure-inventory.html#configure-inventory-destination-bucket-policy)
yourself, then:

```bash
aws s3api put-bucket-inventory-configuration --bucket my-data-bucket --id daily \
  --inventory-configuration '{
    "Id": "daily",
    "IsEnabled": true,
    "IncludedObjectVersions": "Current",
    "Schedule": {"Frequency": "Daily"},
    "OptionalFields": ["Size", "StorageClass", "IntelligentTieringAccessTier"],
    "Destination": {"S3BucketDestination": {
      "Bucket": "arn:aws:s3:::my-inventory-bucket",
      "Prefix": "inventory",
      "Format": "Parquet"
    }}
  }'
```

## AWS permissions

The binaries use the standard AWS credential chain. To list, build and
serve they only read the destination bucket, never the source bucket:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {"Effect": "Allow", "Action": "s3:ListBucket", "Resource": "arn:aws:s3:::my-inventory-bucket"},
    {"Effect": "Allow", "Action": "s3:GetObject", "Resource": "arn:aws:s3:::my-inventory-bucket/inventory/*"},
    {"Effect": "Allow", "Action": "kms:Decrypt", "Resource": "arn:aws:kms:us-east-1:111122223333:key/my-key-id"}
  ]
}
```

`kms:Decrypt` is needed only when the reports are encrypted with a KMS
key (SSE-KMS); that key's policy must allow it too.

## Install

Each [release](https://github.com/eunmann/s3-inv-db/releases) ships,
for Linux and macOS on amd64 and arm64:

- `s3-inv-db`: the CLI ([reference](cli.md));
- `s3-inv-db-server`: the web UI and JSON API ([operations](operations.md));
- `s3-inv-db-seeder`: synthetic inventories for development
  ([seeding](seeding.md)).

```bash
REPO=https://github.com/eunmann/s3-inv-db
OS=linux ARCH=amd64   # OS: linux|darwin, ARCH: amd64|arm64
VERSION=$(basename "$(curl -fsSLI -o /dev/null -w '%{url_effective}' "$REPO/releases/latest")")
ARCHIVE="s3-inv-db_${VERSION}_${OS}_${ARCH}.tar.gz"
BASE="$REPO/releases/download/$VERSION"
curl -fL -O "$BASE/$ARCHIVE" -O "$BASE/SHA256SUMS"
grep " $ARCHIVE\$" SHA256SUMS | sha256sum --check   # macOS: shasum -a 256 --check
tar -xzf "$ARCHIVE"
```

`gh attestation verify "$ARCHIVE" --repo eunmann/s3-inv-db` checks the
archive's signed build provenance. The macOS binaries are not
notarized; one downloaded with a browser needs
`xattr -d com.apple.quarantine s3-inv-db*` first.

The server also ships as a container image. It runs as a non-root user
on `:8080` (health check: `/healthz`) and keeps indexes and its state
database in `/var/cache/s3inv`, so mount a volume there. `latest` is
the newest non-pre-release; pin a version tag to control upgrades.

**The server has no login**, and by default it listens on every network
interface: anyone who can reach the port can use it. Keep it on a
private network, or behind a proxy that authenticates
([operations](operations.md#behind-a-reverse-proxy)). The example below
publishes the port to this machine only; use `-p 8080:8080` once access
is controlled.

```bash
docker run -d -p 127.0.0.1:8080:8080 -v s3-inv-db-cache:/var/cache/s3inv \
  -e AWS_REGION=us-east-1 -e AWS_ACCESS_KEY_ID -e AWS_SECRET_ACCESS_KEY -e AWS_SESSION_TOKEN \
  ghcr.io/eunmann/s3-inv-db-server:latest --s3-source s3://my-inventory-bucket/inventory/
```

From source (Go 1.27+): `go install github.com/eunmann/s3-inv-db/cmd/s3-inv-db@latest`
(and `.../cmd/s3-inv-db-server@latest`), or `make all seeder` in a
clone.

## Build and query an index

AWS writes each inventory run to
`s3://<destination-bucket>/<destination-prefix>/<source-bucket>/<inventory-id>/<YYYY-MM-DDTHH-MMZ>/manifest.json`.
Set `AWS_REGION` to the destination bucket's region.

```bash
export AWS_REGION=us-east-1
aws s3 ls s3://my-inventory-bucket/inventory/my-data-bucket/daily/   # pick a run
./s3-inv-db build \
  --s3-manifest s3://my-inventory-bucket/inventory/my-data-bucket/daily/2026-10-24T01-00Z/manifest.json \
  --out ./my-index
./s3-inv-db query --index ./my-index --prefix "logs/" --show-tiers --estimate-cost
./s3-inv-db top --index ./my-index --depth 1 --limit 10 --by bytes
```

## Serve every run

```json
{
  "s3_source": "s3://my-inventory-bucket/inventory/",
  "cache_dir": "./s3inv-cache",
  "max_index_disk": "50GB"
}
```

```bash
./s3-inv-db config-check --config config.json
./s3-inv-db-server --config config.json --addr 127.0.0.1:8080   # http://localhost:8080
```

`--addr 127.0.0.1:8080` keeps it to this machine. Without it the server
listens on every interface, with no login: see the warning under
[Install](#install).

The server lists every inventory under `s3_source` and keeps the newest
two runs of each loaded, within the 50 GB budget. Set `"auto_load":
false` to load by hand only. Any older run loads from its inventory's
Runs page. Next: [configuration](configuration.md),
[operations](operations.md).
