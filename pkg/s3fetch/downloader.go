package s3fetch

import (
	"runtime"

	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// Downloader reads S3 objects without a temp file: front to back
// (OpenStream) or some of their bytes (OpenRanges). Its readers share a
// cap on GETs in flight, which a GET a reader is waiting for passes (see
// ObjectStream and RangeReader).
type Downloader struct {
	gets    *boundedGets
	streams streamConfig
	ranges  rangeSizes
}

// NewDownloader creates a Downloader that reads ahead with at most
// maxGETs GETs in flight, or DefaultMaxGETs when it isn't positive.
func NewDownloader(s3Client *s3.Client, maxGETs int) *Downloader {
	if maxGETs <= 0 {
		maxGETs = DefaultMaxGETs()
	}

	return &Downloader{
		gets:    newBoundedGets(s3Client, maxGETs),
		streams: newStreamConfig(defaultStreamSizes()),
		ranges:  defaultRangeSizes(),
	}
}

// DefaultMaxGETs is 4 GETs per CPU, 32 to 256. CPUs are GOMAXPROCS,
// which honours a container CPU quota where NumCPU does not.
func DefaultMaxGETs() int { return maxGETsFor(runtime.GOMAXPROCS(0)) }

func maxGETsFor(procs int) int { return min(max(4*procs, 32), 256) }
