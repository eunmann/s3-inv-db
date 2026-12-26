package s3fetch

import (
	"context"

	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// objectGetter is the S3 call this package reads objects with.
type objectGetter interface {
	GetObject(ctx context.Context, in *s3.GetObjectInput, optFns ...func(*s3.Options)) (*s3.GetObjectOutput, error)
}

// boundedGets caps the read-ahead GETs in flight across every reader
// that shares it. A slot is held from the request until the body closes.
type boundedGets struct {
	client objectGetter
	slots  chan struct{}
}

func newBoundedGets(client objectGetter, maxInFlight int) *boundedGets {
	return &boundedGets{client: client, slots: make(chan struct{}, maxInFlight)}
}

// tryAcquire takes a slot if one is free now, for a GET that is worth
// making only without waiting: a read-ahead.
func (b *boundedGets) tryAcquire() bool {
	select {
	case b.slots <- struct{}{}:
		return true
	default:
		return false
	}
}

// release frees a slot tryAcquire took.
func (b *boundedGets) release() { <-b.slots }
