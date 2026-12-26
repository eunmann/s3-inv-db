//go:build integration

// Package s3test provides shared helpers for integration tests that hit
// the local S3 server from docker compose's test profile. Every helper
// creates resources scoped to t and registers cleanup on t.Cleanup,
// except FixtureBucket, whose bucket outlives the test on purpose.
package s3test

import (
	"context"
	"net/url"
	"os"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/eunmann/s3-inv-db/pkg/s3fetch"
)

// localConfig pairs the resolved aws.Config with the local S3 endpoint URL
// loadLocalConfig discovered. Returned together because every caller
// needs both.
type localConfig struct {
	cfg      aws.Config
	endpoint string
}

// localEndpoint returns AWS_ENDPOINT_URL_S3, failing the test when it is
// unset or names a real AWS host. Clients built from the ambient AWS
// config would otherwise create buckets in whatever account the
// developer's credentials point at.
func localEndpoint(tb testing.TB) string {
	tb.Helper()
	endpoint := os.Getenv(s3fetch.EnvEndpointURL)
	if endpoint == "" {
		tb.Fatal("AWS_ENDPOINT_URL_S3 not set — run `make test`")
	}
	u, err := url.Parse(endpoint)
	if err != nil || u.Hostname() == "" {
		tb.Fatalf("AWS_ENDPOINT_URL_S3=%q is not a URL", endpoint)
	}
	if host := strings.ToLower(u.Hostname()); strings.HasSuffix(host, ".amazonaws.com") || strings.HasSuffix(host, ".amazonaws.com.cn") {
		tb.Fatalf("AWS_ENDPOINT_URL_S3=%q points at real AWS; integration tests only run against a local S3 server", endpoint)
	}

	return endpoint
}

// loadLocalConfig builds the aws.Config used by both clients: us-east-1
// region with the docker-compose dev credentials.
func loadLocalConfig(tb testing.TB) localConfig {
	tb.Helper()
	endpoint := localEndpoint(tb)
	cfg, err := config.LoadDefaultConfig(context.Background(),
		config.WithRegion("us-east-1"),
		config.WithCredentialsProvider(credentials.NewStaticCredentialsProvider("devaccess", "devsecret", "")),
	)
	if err != nil {
		tb.Fatalf("aws config: %v", err)
	}

	return localConfig{cfg: cfg, endpoint: endpoint}
}

// RawClient returns an aws-sdk-go-v2 S3 client wired to the local S3
// endpoint in AWS_ENDPOINT_URL_S3.
func RawClient(tb testing.TB) *s3.Client {
	tb.Helper()
	mc := loadLocalConfig(tb)

	return s3.NewFromConfig(mc.cfg, func(o *s3.Options) {
		o.UsePathStyle = true
		o.BaseEndpoint = aws.String(mc.endpoint)
	})
}

// FetchClient is the project's *s3fetch.Client wired to the local S3 server.
func FetchClient(tb testing.TB) *s3fetch.Client {
	tb.Helper()
	mc := loadLocalConfig(tb)

	return s3fetch.NewClientWithConfig(mc.cfg)
}

// Bucket creates a uniquely-named bucket and registers cleanup that
// empties and deletes it on test exit. Names are derived from tb.Name()
// so the bucket is identifiable mid-test, with a timestamp suffix to
// avoid collisions on re-runs. The client may come from the ambient AWS
// config (s3fetch.NewClient), so the endpoint guard runs here too.
func Bucket(tb testing.TB, c *s3.Client) string {
	tb.Helper()
	localEndpoint(tb)
	name := bucketName(tb.Name())
	if _, err := c.CreateBucket(context.Background(), &s3.CreateBucketInput{Bucket: aws.String(name)}); err != nil {
		tb.Fatalf("CreateBucket %s: %v", name, err)
	}
	tb.Cleanup(func() { empty(tb, c, name) })

	return name
}

// FixtureTagEnv names the env var scripts/bench-ab.sh sets to the side
// a benchmark runs as: head, or the start of the base commit. FixtureBucket appends
// it to the bucket name, so the two sides of a gate never share a
// fixture: each side's inventory comes from its own seeder.
const FixtureTagEnv = "S3INV_FIXTURE_TAG"

// FixtureBucket returns the bucket a benchmark keeps a seeded fixture
// in, named after key and FixtureTagEnv. Unlike Bucket it is created
// only when missing and never emptied, so later runs against the same
// server reuse what an earlier run uploaded instead of seeding it again.
// The A/B gate starts its own server unless AWS_ENDPOINT_URL_S3 is set,
// and deletes a suite entry's fixtures there once its rounds are done.
func FixtureBucket(tb testing.TB, c *s3.Client, key string) string {
	tb.Helper()
	localEndpoint(tb)
	name := fixtureBucketName(key, os.Getenv(FixtureTagEnv))
	if len(name) > maxBucketNameLen {
		tb.Fatalf("fixture bucket name %q is longer than %d", name, maxBucketNameLen)
	}
	if _, err := c.HeadBucket(context.Background(), &s3.HeadBucketInput{Bucket: aws.String(name)}); err == nil {
		return name
	}
	if _, err := c.CreateBucket(context.Background(), &s3.CreateBucketInput{Bucket: aws.String(name)}); err != nil {
		tb.Fatalf("CreateBucket %s: %v", name, err)
	}

	return name
}

// fixtureBucketName sanitises key, suffixed with tag when set, into a
// "fixture-" bucket name.
func fixtureBucketName(key, tag string) string {
	if tag != "" {
		key += "-" + tag
	}

	return "fixture-" + strings.Trim(bucketSanitizer.ReplaceAllString(strings.ToLower(key), "-"), "-")
}

// maxBucketNameLen is S3's limit on a bucket name.
const maxBucketNameLen = 63

func empty(tb testing.TB, c *s3.Client, bucket string) {
	tb.Helper()
	ctx := context.Background()
	pages := s3.NewListObjectsV2Paginator(c, &s3.ListObjectsV2Input{Bucket: aws.String(bucket)})
	for pages.HasMorePages() {
		page, err := pages.NextPage(ctx)
		if err != nil {
			tb.Logf("list for cleanup: %v", err)

			return
		}
		for _, obj := range page.Contents {
			_, _ = c.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String(bucket), Key: obj.Key})
		}
	}
	_, _ = c.DeleteBucket(ctx, &s3.DeleteBucketInput{Bucket: aws.String(bucket)})
}

var bucketSanitizer = regexp.MustCompile(`[^a-z0-9-]+`)

// maxBucketSlug bounds the sanitised test-name component so the full
// "t-<slug>-<timestamp>" bucket name stays within S3's 63-char limit.
const maxBucketSlug = 40

// bucketName sanitises a Go test name into a valid S3 bucket name:
// lowercase, 3-63 chars, ASCII alphanumeric + dash.
func bucketName(testName string) string {
	clean := bucketSanitizer.ReplaceAllString(strings.ToLower(testName), "-")
	clean = strings.Trim(clean, "-")
	if len(clean) > maxBucketSlug {
		clean = clean[:maxBucketSlug]
	}
	stamp := strings.ReplaceAll(time.Now().UTC().Format("20060102150405.000000"), ".", "")

	return "t-" + clean + "-" + stamp
}
