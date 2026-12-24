package compression

import "io"

const pipelineBlockSize = 256 * 1024

// Pipeline returns a writer that compresses on a separate goroutine, so that
// producing the input and compressing it can run at the same time. It only
// wraps writers for which the output does not depend on how the input is split
// into writes; other writers are returned unchanged.
//
// Errors from the underlying writer may only be reported by a later Write or by
// Close, so the caller must check the error returned by Close.
func Pipeline(w io.WriteCloser) io.WriteCloser {
	if _, ok := w.(*go126GzipWriter); !ok {
		return w
	}
	return &pipelineWriter{w: w}
}

// pipelineWriter has no long-running goroutine: at most one block is being
// written in the background, so an abandoned writer does not leak anything.
type pipelineWriter struct {
	w        io.WriteCloser
	buf      []byte // block being filled
	spare    []byte // block being written while inflight is non-nil
	inflight chan error
	err      error
	closed   bool
}

func (p *pipelineWriter) Write(b []byte) (n int, _ error) {
	if p.closed {
		return 0, io.ErrClosedPipe
	}
	for len(b) > 0 {
		if p.err != nil {
			return n, p.err
		}
		if len(p.buf) == pipelineBlockSize {
			p.dispatch()
			continue
		}
		c := min(len(b), pipelineBlockSize-len(p.buf))
		p.buf = append(p.buf, b[:c]...)
		b = b[c:]
		n += c
	}
	return n, p.err
}

// dispatch starts writing the filled block in the background after the previous
// one has completed.
func (p *pipelineWriter) dispatch() {
	p.wait()
	if p.err != nil {
		return
	}
	block := p.buf
	p.buf, p.spare = p.spare[:0], block
	done := make(chan error, 1)
	p.inflight = done
	go func() {
		_, err := p.w.Write(block)
		done <- err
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
	if p.err == nil && len(p.buf) > 0 {
		_, p.err = p.w.Write(p.buf)
	}
	if err := p.w.Close(); p.err == nil {
		p.err = err
	}
	return p.err
}
