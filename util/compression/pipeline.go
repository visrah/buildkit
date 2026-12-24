package compression

import (
	"io"
	"runtime"
	"sync/atomic"

	"github.com/moby/buildkit/util/compression/go126flate"
)

const pipelineBlockSize = 256 * 1024

// compressingStreams counts the pipelines that have a block being compressed.
var compressingStreams atomic.Int32

// Pipeline returns a writer that compresses on separate goroutines, so that
// producing the input and compressing it can run at the same time. It only
// wraps the gzip writer; other writers are returned unchanged.
//
// The compressed bytes can depend on where one write ends and the next begins,
// so the wrapped writer receives exactly the writes made to the returned one.
//
// Errors from the underlying writer may only be reported by a later Write or by
// Close, so the caller must check the error returned by Close.
func Pipeline(w io.WriteCloser) io.WriteCloser {
	z, ok := w.(*go126GzipWriter)
	if !ok {
		return w
	}
	p := &pipelineWriter{w: w, depth: 1}
	if procs := runtime.GOMAXPROCS(0); procs > 1 && !z.wroteHeader {
		// Entropy coding can overlap with matching.
		z.concurrent = true
		// With CPUs to spare, matches can be found several blocks ahead.
		if procs > 2 {
			p.z, p.depth = z, min(procs, 4)
		}
	}
	return p
}

// pipelineBlock holds consecutive writes.
type pipelineBlock struct {
	data []byte
	ends []int // end offset in data of each write

	// set while the block is in flight
	offset  int64  // of data in the input
	history []byte // input preceding data
	matches *go126flate.Matches
	matched chan struct{} // closed when matches is ready, nil if not matching
	result  *blockResult
}

// blockResult is apart from the block, which is reused while the block after it
// may still be reading the result.
type blockResult struct {
	done chan struct{} // closed when the block has been written
	err  error         // valid once done is closed
}

func (b *pipelineBlock) writeTo(w io.Writer) error {
	start := 0
	for _, end := range b.ends {
		if _, err := w.Write(b.data[start:end]); err != nil {
			return err
		}
		start = end
	}
	return nil
}

// pipelineWriter has no long-running goroutine: the blocks in flight are
// finished by goroutines that then exit, so an abandoned writer does not leak
// anything.
type pipelineWriter struct {
	w        io.WriteCloser
	z        *go126GzipWriter // set if matches are found ahead
	depth    int              // most blocks in flight
	cur      *pipelineBlock   // being filled
	free     []*pipelineBlock
	inflight []*pipelineBlock // oldest first
	history  []byte           // end of the input dispatched so far
	offset   int64            // length of the input dispatched so far
	err      error
	closed   bool
}

func (p *pipelineWriter) Write(b []byte) (int, error) {
	if p.closed {
		return 0, io.ErrClosedPipe
	}
	if p.err != nil {
		return 0, p.err
	}
	if len(b) == 0 {
		return 0, nil
	}
	if p.cur != nil && len(p.cur.data)+len(b) > pipelineBlockSize {
		p.dispatch()
		if p.err != nil {
			return 0, p.err
		}
	}
	// A write that does not fit a block cannot be split, so it is not copied.
	if len(b) > pipelineBlockSize {
		p.drain()
		if p.err == nil {
			p.advance(b)
			p.useMatches(nil)
			_, p.err = p.w.Write(b)
		}
		if p.err != nil {
			return 0, p.err
		}
		return len(b), nil
	}
	if p.cur == nil {
		p.cur = p.newBlock()
	}
	p.cur.data = append(p.cur.data, b...)
	p.cur.ends = append(p.cur.ends, len(p.cur.data))
	return len(b), nil
}

func (p *pipelineWriter) newBlock() *pipelineBlock {
	if n := len(p.free); n > 0 {
		b := p.free[n-1]
		p.free = p.free[:n-1]
		return b
	}
	return &pipelineBlock{}
}

// advance records that data is about to be compressed.
func (p *pipelineWriter) advance(data []byte) {
	if p.z == nil {
		return
	}
	p.offset += int64(len(data))
	if len(data) >= go126flate.HistorySize {
		p.history = append(p.history[:0], data[len(data)-go126flate.HistorySize:]...)
		return
	}
	if drop := len(p.history) + len(data) - go126flate.HistorySize; drop > 0 {
		p.history = p.history[:copy(p.history, p.history[drop:])]
	}
	p.history = append(p.history, data...)
}

func (p *pipelineWriter) useMatches(m *go126flate.Matches) {
	if p.z != nil {
		p.z.useMatches(m)
	}
}

// dispatch starts compressing the current block in the background, after the
// blocks before it.
func (p *pipelineWriter) dispatch() {
	if p.err == nil && len(p.inflight) == p.depth {
		p.wait()
	}
	if p.err != nil || p.cur == nil {
		return
	}
	b := p.cur
	p.cur = nil
	res := &blockResult{done: make(chan struct{})}
	b.result, b.matched = res, nil

	// Matching ahead costs CPU time that other streams could use.
	if p.z != nil {
		b.offset = p.offset
		b.history = append(b.history[:0], p.history...)
		p.advance(b.data)
		if compressingStreams.Load() <= 1 {
			b.matched = make(chan struct{})
			level := p.z.level
			go func() {
				defer close(b.matched)
				b.matches = go126flate.FindMatches(b.matches, level, b.history, b.data, b.offset)
			}()
		}
	}

	var prev *blockResult
	if n := len(p.inflight); n > 0 {
		prev = p.inflight[n-1].result
	}
	p.inflight = append(p.inflight, b)
	go func() {
		defer close(res.done)
		if prev != nil {
			<-prev.done
			if res.err = prev.err; res.err != nil {
				return
			}
		}
		if b.matched != nil {
			<-b.matched
			p.useMatches(b.matches)
		} else {
			p.useMatches(nil)
		}
		compressingStreams.Add(1)
		defer compressingStreams.Add(-1)
		res.err = b.writeTo(p.w)
	}()
}

// wait waits for the oldest block in flight.
func (p *pipelineWriter) wait() {
	b := p.inflight[0]
	<-b.result.done
	if b.matched != nil {
		<-b.matched
	}
	if p.err == nil {
		p.err = b.result.err
	}
	p.inflight = append(p.inflight[:0], p.inflight[1:]...)
	b.data, b.ends = b.data[:0], b.ends[:0]
	p.free = append(p.free, b)
}

func (p *pipelineWriter) drain() {
	for len(p.inflight) > 0 {
		p.wait()
	}
}

func (p *pipelineWriter) Close() error {
	if p.closed {
		return p.err
	}
	p.closed = true
	p.drain()
	if p.err == nil && p.cur != nil {
		p.useMatches(nil)
		p.err = p.cur.writeTo(p.w)
	}
	if err := p.w.Close(); p.err == nil {
		p.err = err
	}
	return p.err
}
