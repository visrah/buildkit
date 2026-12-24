package compression

import (
	"io"
	"runtime"
)

const pipelineBlockSize = 256 * 1024

// Pipeline returns a writer that compresses on a separate goroutine, so that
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
	// Entropy coding can overlap with matching too, given a second CPU.
	z.concurrent = runtime.GOMAXPROCS(0) > 1 && !z.wroteHeader
	return &pipelineWriter{w: w}
}

// pipelineBlock holds consecutive writes.
type pipelineBlock struct {
	data []byte
	ends []int // end offset in data of each write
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

func (b *pipelineBlock) reset() {
	b.data, b.ends = b.data[:0], b.ends[:0]
}

// pipelineWriter has no long-running goroutine: at most one block is being
// written in the background, so an abandoned writer does not leak anything.
type pipelineWriter struct {
	w        io.WriteCloser
	cur      pipelineBlock // being filled
	spare    pipelineBlock // being written while inflight is non-nil
	inflight chan error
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
	if len(p.cur.data)+len(b) > pipelineBlockSize {
		p.dispatch()
		if p.err != nil {
			return 0, p.err
		}
	}
	// A write that does not fit a block cannot be split, so it is not copied.
	if len(b) > pipelineBlockSize {
		p.wait()
		if p.err == nil {
			_, p.err = p.w.Write(b)
		}
		if p.err != nil {
			return 0, p.err
		}
		return len(b), nil
	}
	p.cur.data = append(p.cur.data, b...)
	p.cur.ends = append(p.cur.ends, len(p.cur.data))
	return len(b), nil
}

// dispatch starts writing the current block in the background after the
// previous one has completed.
func (p *pipelineWriter) dispatch() {
	p.wait()
	if p.err != nil || len(p.cur.ends) == 0 {
		return
	}
	p.cur, p.spare = p.spare, p.cur
	p.cur.reset()
	block := p.spare
	done := make(chan error, 1)
	p.inflight = done
	go func() {
		done <- block.writeTo(p.w)
	}()
}

func (p *pipelineWriter) wait() {
	if p.inflight == nil {
		return
	}
	if err := <-p.inflight; err != nil && p.err == nil {
		p.err = err
	}
	p.inflight = nil
}

func (p *pipelineWriter) Close() error {
	if p.closed {
		return p.err
	}
	p.closed = true
	p.wait()
	if p.err == nil {
		p.err = p.cur.writeTo(p.w)
	}
	if err := p.w.Close(); p.err == nil {
		p.err = err
	}
	return p.err
}
