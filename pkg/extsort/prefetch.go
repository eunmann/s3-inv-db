package extsort

import (
	"io"
	"sync"
	"sync/atomic"
)

// prefetchBatchRows, prefetchBatchClasses and prefetchBuffers size the
// prefetcher: four batches (one being filled, two queued, one being
// consumed) of 4096 rows, or fewer once those of several classes hold
// 8192, ~2.5 MiB in all.
const (
	prefetchBatchRows    = 4096
	prefetchBatchClasses = 8192
	prefetchBuffers      = 4
)

// prefetchIterator runs inner on its own goroutine, copying rows into
// batches a couple ahead of the consumer, so the final k-way merge's
// decoding overlaps the index build instead of alternating with it.
// A returned row is valid until the next call to Next. Call stop
// before closing whatever inner reads from.
type prefetchIterator struct {
	inner RowIterator
	// filler is inner when it can write rows into the batch itself.
	filler    rowFiller
	full      chan rowBatch
	free      chan rowBatch
	done      chan struct{}
	cur       rowBatch
	wg        sync.WaitGroup
	stopOnce  sync.Once
	remaining uint64
	// inputLeft is inner.Remaining() as of the last batch the prefetch
	// goroutine read, for progress reported from the consumer side.
	inputLeft atomic.Uint64
	idx       int
	started   bool
}

// rowFiller is a RowIterator that writes its next row into the
// caller's, saving a copy.
type rowFiller interface {
	nextInto(row *PrefixRow) error
}

// rowBatch is a run of rows and the error, possibly io.EOF, that ended
// the batch early.
type rowBatch struct {
	err     error
	rows    []PrefixRow
	classes classBuffer
}

// newPrefetchIterator wraps inner; nothing runs until the first Next.
func newPrefetchIterator(inner RowIterator) *prefetchIterator {
	p := &prefetchIterator{
		inner:     inner,
		full:      make(chan rowBatch, prefetchBuffers-2),
		free:      make(chan rowBatch, prefetchBuffers),
		done:      make(chan struct{}),
		remaining: inner.Remaining(),
	}
	p.inputLeft.Store(p.remaining)
	p.filler, _ = inner.(rowFiller)

	return p
}

// inputRemaining is inner's Remaining as of the last batch read ahead:
// how much of the merge's input is left, at most a few batches stale.
// Safe to call from any goroutine.
func (p *prefetchIterator) inputRemaining() uint64 { return p.inputLeft.Load() }

func (p *prefetchIterator) run() {
	defer close(p.full)
	for {
		var batch rowBatch
		select {
		case batch = <-p.free:
		case <-p.done:
			return
		}
		p.fill(&batch)
		p.inputLeft.Store(p.inner.Remaining())
		select {
		case p.full <- batch:
		case <-p.done:
			return
		}
		if batch.err != nil {
			return
		}
	}
}

// fill refills b from inner: fewer rows if the error that ends inner, or
// the classes b has room for, come first.
func (p *prefetchIterator) fill(b *rowBatch) {
	b.classes.reset()
	rows := b.rows[:cap(b.rows)]
	n := 0
	for ; n < len(rows) && b.classes.lend(&rows[n]); n++ {
		if p.filler != nil {
			b.err = p.filler.nextInto(&rows[n])
		} else {
			var row *PrefixRow
			if row, b.err = p.inner.Next(); b.err == nil {
				rows[n].copyFrom(row)
			}
		}
		if b.err != nil {
			break
		}
		b.classes.keep(&rows[n])
	}
	b.rows = rows[:n]
}

// Next returns the next row, or the error that ended inner (io.EOF at
// the end).
func (p *prefetchIterator) Next() (*PrefixRow, error) {
	if !p.started {
		p.started = true
		for range prefetchBuffers {
			p.free <- rowBatch{rows: make([]PrefixRow, 0, prefetchBatchRows), classes: newClassBuffer(prefetchBatchClasses)}
		}
		p.wg.Go(p.run)
	}
	for p.idx >= len(p.cur.rows) {
		if p.cur.err != nil {
			return nil, p.cur.err
		}
		if p.cur.rows != nil {
			p.free <- p.cur
		}
		batch, ok := <-p.full
		if !ok {
			return nil, io.EOF
		}
		p.cur, p.idx = batch, 0
	}
	row := &p.cur.rows[p.idx]
	p.idx++
	p.remaining -= min(p.remaining, 1)

	return row, nil
}

// Remaining is inner's upper bound, taken before prefetching started,
// less the rows returned since.
func (p *prefetchIterator) Remaining() uint64 { return p.remaining }

// stop ends the prefetch goroutine and waits for it, so inner is no
// longer in use. Safe to call more than once, and before any Next.
func (p *prefetchIterator) stop() {
	p.stopOnce.Do(func() { close(p.done) })
	p.wg.Wait()
}
