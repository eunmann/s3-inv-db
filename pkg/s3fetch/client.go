package s3fetch

import (
	"context"
	"fmt"
	"os"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// EnvEndpointURL is the env var used by the AWS SDK to override the S3
// endpoint URL. Exported so callers, tests, and infra glue all
// reference one source of truth.
const EnvEndpointURL = "AWS_ENDPOINT_URL_S3"

// s3ClientOptions forces path-style addressing when EnvEndpointURL is
// set. MinIO and most non-AWS S3 implementations reject the SDK
// default (virtual-host style).
func s3ClientOptions() []func(*s3.Options) {
	if os.Getenv(EnvEndpointURL) == "" {
		return nil
	}

	return []func(*s3.Options){
		func(o *s3.Options) { o.UsePathStyle = true },
	}
}

// Client provides S3 operations for fetching inventory files.
type Client struct {
	s3Client   *s3.Client
	downloader *Downloader
}

// NewClient creates a new S3 client using default AWS configuration.
func NewClient(ctx context.Context) (*Client, error) {
	cfg, err := config.LoadDefaultConfig(ctx)
	if err != nil {
		return nil, fmt.Errorf("load AWS config: %w", err)
	}

	return NewClientWithConfig(cfg), nil
}

// NewClientWithConfig creates a new S3 client from an explicit AWS
// config (test harnesses use it to point at a local S3 server).
func NewClientWithConfig(cfg aws.Config) *Client {
	s3Client := s3.NewFromConfig(cfg, s3ClientOptions()...)

	return &Client{
		s3Client:   s3Client,
		downloader: NewDownloader(s3Client, DefaultDownloaderConfig()),
	}
}

// FetchManifest fetches and parses an S3 inventory manifest.
func (c *Client) FetchManifest(ctx context.Context, bucket, key string) (*Manifest, error) {
	resp, err := c.s3Client.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		return nil, fmt.Errorf("get manifest from s3://%s/%s: %w", bucket, key, err)
	}
	defer resp.Body.Close()

	manifest, err := ParseManifest(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("parse manifest from s3://%s/%s: %w", bucket, key, err)
	}

	return manifest, nil
}

// DownloadObject downloads an S3 object using the S3 Download Manager
// for parallel range downloads. Returns a *DownloadedObject (ReadAt +
// Size + auto-cleanup on Close) so callers can pick streaming or
// random-access without re-buffering.
func (c *Client) DownloadObject(ctx context.Context, bucket, key string) (*DownloadedObject, *DownloadResult, error) {
	return c.downloader.DownloadToReader(ctx, bucket, key, "")
}

// DownloadObjectTo is DownloadObject with the temp file in dir instead
// of the downloader's configured TempDir.
func (c *Client) DownloadObjectTo(ctx context.Context, bucket, key, dir string) (*DownloadedObject, *DownloadResult, error) {
	return c.downloader.DownloadToReader(ctx, bucket, key, dir)
}

// OpenStream reads an object front to back as it downloads, with no
// temp file (Downloader.OpenStream).
func (c *Client) OpenStream(ctx context.Context, bucket, key string) (*ObjectStream, error) {
	return c.downloader.OpenStream(ctx, bucket, key)
}

// OpenRanges opens an object to read some of its bytes, with no temp
// file (Downloader.OpenRanges).
func (c *Client) OpenRanges(ctx context.Context, bucket, key string) (*RangeReader, error) {
	return c.downloader.OpenRanges(ctx, bucket, key)
}

// DownloaderConfig returns the current downloader configuration.
func (c *Client) DownloaderConfig() DownloaderConfig {
	return c.downloader.Config()
}

// Raw returns the underlying aws-sdk-go-v2 S3 client. Useful for callers
// that need List, Put, or other operations beyond the manifest/download
// surface that this package exposes.
func (c *Client) Raw() *s3.Client {
	return c.s3Client
}
