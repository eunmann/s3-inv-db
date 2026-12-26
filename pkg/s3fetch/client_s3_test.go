//go:build integration

package s3fetch_test

import (
	"bytes"
	"io"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/eunmann/s3-inv-db/internal/s3test"
	"github.com/eunmann/s3-inv-db/pkg/s3fetch"
)

func putObject(t *testing.T, c *s3.Client, bucket, key string, body []byte) {
	t.Helper()
	_, err := c.PutObject(t.Context(), &s3.PutObjectInput{
		Bucket: aws.String(bucket),
		Key:    aws.String(key),
		Body:   bytes.NewReader(body),
	})
	if err != nil {
		t.Fatalf("PutObject s3://%s/%s: %v", bucket, key, err)
	}
}

const validManifestJSON = `{
  "sourceBucket": "src-bucket",
  "destinationBucket": "arn:aws:s3:::dst-bucket",
  "version": "2016-11-30",
  "fileFormat": "CSV",
  "fileSchema": "Bucket, Key, Size, LastModifiedDate",
  "files": [{"key": "data/file1.csv.gz", "size": 1234, "MD5checksum": "abc"}]
}`

func TestFetchManifest_RoundTrip(t *testing.T) {
	c := s3test.FetchClient(t)
	bucket := s3test.Bucket(t, c.Raw())
	putObject(t, c.Raw(), bucket, "manifest.json", []byte(validManifestJSON))

	got, err := c.FetchManifest(t.Context(), bucket, "manifest.json")
	if err != nil {
		t.Fatalf("FetchManifest: %v", err)
	}
	if got.SourceBucket != "src-bucket" {
		t.Errorf("SourceBucket = %q, want %q", got.SourceBucket, "src-bucket")
	}
	if got.FileFormat != "CSV" {
		t.Errorf("FileFormat = %q, want %q", got.FileFormat, "CSV")
	}
	if len(got.Files) != 1 || got.Files[0].Key != "data/file1.csv.gz" {
		t.Errorf("Files = %+v, want one entry with key data/file1.csv.gz", got.Files)
	}
}

func TestFetchManifest_MissingObject(t *testing.T) {
	c := s3test.FetchClient(t)
	bucket := s3test.Bucket(t, c.Raw())

	_, err := c.FetchManifest(t.Context(), bucket, "absent.json")
	if err == nil {
		t.Fatal("FetchManifest on missing object returned nil error")
	}
	if !strings.Contains(err.Error(), bucket) {
		t.Errorf("error should mention bucket %q, got: %v", bucket, err)
	}
}

func TestFetchManifest_MalformedJSON(t *testing.T) {
	c := s3test.FetchClient(t)
	bucket := s3test.Bucket(t, c.Raw())
	putObject(t, c.Raw(), bucket, "manifest.json", []byte("not valid json"))

	_, err := c.FetchManifest(t.Context(), bucket, "manifest.json")
	if err == nil {
		t.Fatal("FetchManifest on garbage body returned nil error")
	}
}

// putParts writes an object of 5 MiB parts and a shorter last one.
func putParts(t *testing.T, c *s3.Client, bucket, key string, body []byte) {
	t.Helper()
	id := struct{ bucket, key *string }{aws.String(bucket), aws.String(key)}
	up, err := c.CreateMultipartUpload(t.Context(), &s3.CreateMultipartUploadInput{Bucket: id.bucket, Key: id.key})
	if err != nil {
		t.Fatal(err)
	}
	var parts []types.CompletedPart
	for part := range slices.Chunk(body, 5<<20) {
		num := aws.Int32(int32(len(parts) + 1))
		out, err := c.UploadPart(t.Context(), &s3.UploadPartInput{
			Bucket: id.bucket, Key: id.key, UploadId: up.UploadId, PartNumber: num, Body: bytes.NewReader(part),
		})
		if err != nil {
			t.Fatal(err)
		}
		parts = append(parts, types.CompletedPart{ETag: out.ETag, PartNumber: num})
	}
	if _, err := c.CompleteMultipartUpload(t.Context(), &s3.CompleteMultipartUploadInput{
		Bucket: id.bucket, Key: id.key, UploadId: up.UploadId, MultipartUpload: &types.CompletedMultipartUpload{Parts: parts},
	}); err != nil {
		t.Fatal(err)
	}
}

func TestOpenRanges_ReadsObjects(t *testing.T) {
	c := s3test.FetchClient(t)
	bucket := s3test.Bucket(t, c.Raw())
	body := make([]byte, 11<<20)
	rand.NewChaCha8([32]byte{}).Read(body)
	putObject(t, c.Raw(), bucket, "one", body)
	putParts(t, c.Raw(), bucket, "parts", body)
	putObject(t, c.Raw(), bucket, "tiny", body[:100])

	for key, spans := range map[string][]s3fetch.Span{
		"one":   {{Start: 4, End: 3 << 20}, {Start: 4 << 20, End: 4<<20 + 10}, {Start: 5<<20 - 1, End: 10<<20 + 1}},
		"parts": {{Start: 4, End: 3 << 20}, {Start: 4 << 20, End: 4<<20 + 10}, {Start: 5<<20 - 1, End: 10<<20 + 1}},
		"tiny":  {{Start: 0, End: 100}},
	} {
		t.Run(key, func(t *testing.T) {
			r, err := c.OpenRanges(t.Context(), bucket, key)
			if err != nil {
				t.Fatal(err)
			}
			defer r.Close()
			if err := r.SetSpans([][]s3fetch.Span{spans}); err != nil {
				t.Fatal(err)
			}
			for _, s := range spans {
				got, err := io.ReadAll(io.NewSectionReader(r, s.Start, s.End-s.Start))
				if err != nil {
					t.Fatal(err)
				}
				if !bytes.Equal(got, body[s.Start:s.End]) {
					t.Errorf("bytes %d to %d differ", s.Start, s.End)
				}
			}
		})
	}
}

func TestOpenRanges_MissingObject(t *testing.T) {
	c := s3test.FetchClient(t)
	bucket := s3test.Bucket(t, c.Raw())
	if _, err := c.OpenRanges(t.Context(), bucket, "absent"); err == nil {
		t.Fatal("OpenRanges on a missing object returned nil error")
	}
}

func TestNewClient_ReadsEnvEndpoint(t *testing.T) {
	c, err := s3fetch.NewClient(t.Context())
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	if c.Raw() == nil {
		t.Fatal("Raw() returned nil")
	}
	bucket := s3test.Bucket(t, c.Raw())
	putObject(t, c.Raw(), bucket, "manifest.json", []byte(validManifestJSON))
	if _, err := c.FetchManifest(t.Context(), bucket, "manifest.json"); err != nil {
		t.Errorf("env-configured client failed FetchManifest: %v", err)
	}
}
