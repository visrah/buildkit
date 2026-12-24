// Package applyahead decompresses layers on a separate goroutine while they are
// being applied, so that decompression runs in parallel with hashing the tar
// stream and writing its files.
package applyahead

import (
	"context"
	"io"
	"sync"

	"github.com/containerd/containerd/v2/core/diff"
	"github.com/containerd/containerd/v2/core/images"
	"github.com/containerd/containerd/v2/pkg/archive/compression"
	"github.com/containerd/typeurl/v2"
	ocispecs "github.com/opencontainers/image-spec/specs-go/v1"
)

const (
	blockSize = 256 * 1024
	// blocks bounds the decompressed data held in memory for one layer.
	blocks = 4
)

var blockPool = sync.Pool{
	New: func() any {
		b := make([]byte, blockSize)
		return &b
	},
}

// Register makes containerd appliers running in this process decompress gzip
// and zstd layers ahead of their consumer. It changes process-wide state, so it
// is meant to be called by daemons rather than libraries.
var Register = sync.OnceFunc(func() {
	diff.RegisterProcessor(handler)
})

func handler(ctx context.Context, mediaType string) (diff.StreamProcessorInit, bool) {
	compressed, err := images.DiffCompression(ctx, mediaType)
	if err != nil || (compressed != "gzip" && compressed != "zstd") {
		return nil, false
	}
	return func(_ context.Context, stream diff.StreamProcessor, _ map[string]typeurl.Any) (diff.StreamProcessor, error) {
		ds, err := compression.DecompressStream(stream)
		if err != nil {
			return nil, err
		}
		return &processor{reader: newReader(ds)}, nil
	}, true
}

type processor struct {
	*reader
}

func (p *processor) MediaType() string {
	return ocispecs.MediaTypeImageLayer
}

type block struct {
	buf *[]byte
	n   int
	err error
}

// reader reads its source on a goroutine, which starts on the first Read.
type reader struct {
	src io.ReadCloser

	ready chan block
	free  chan *[]byte
	stop  chan struct{}
	done  chan struct{}

	cur    block
	off    int
	closed bool
}

func newReader(src io.ReadCloser) *reader {
	return &reader{src: src}
}

func (r *reader) start() {
	r.ready = make(chan block, blocks)
	r.free = make(chan *[]byte, blocks)
	r.stop = make(chan struct{})
	r.done = make(chan struct{})
	for range blocks {
		r.free <- blockPool.Get().(*[]byte)
	}
	go r.fill()
}

func (r *reader) fill() {
	defer close(r.done)
	for {
		var b block
		select {
		case b.buf = <-r.free:
		case <-r.stop:
			return
		}
		// Not io.ReadFull: it would replace the source's error.
		for b.n < len(*b.buf) && b.err == nil {
			select {
			case <-r.stop:
				blockPool.Put(b.buf)
				return
			default:
			}
			var n int
			n, b.err = r.src.Read((*b.buf)[b.n:])
			b.n += n
		}
		// Never blocks: there are no more blocks than the channel holds.
		r.ready <- b
		if b.err != nil {
			return
		}
	}
}

func (r *reader) Read(p []byte) (int, error) {
	if r.closed {
		return 0, io.ErrClosedPipe
	}
	if r.ready == nil {
		r.start()
	}
	for r.off == r.cur.n {
		if r.cur.err != nil {
			return 0, r.cur.err
		}
		if r.cur.buf != nil {
			r.free <- r.cur.buf
		}
		r.cur, r.off = <-r.ready, 0
	}
	n := copy(p, (*r.cur.buf)[r.off:r.cur.n])
	r.off += n
	return n, nil
}

// Close stops the goroutine and waits for it, so the source of the compressed
// data is no longer in use when Close returns.
func (r *reader) Close() error {
	if r.closed {
		return nil
	}
	r.closed = true
	if r.ready != nil {
		close(r.stop)
		<-r.done
		if r.cur.buf != nil {
			blockPool.Put(r.cur.buf)
		}
		for {
			select {
			case b := <-r.ready:
				blockPool.Put(b.buf)
			case buf := <-r.free:
				blockPool.Put(buf)
			default:
				return r.src.Close()
			}
		}
	}
	return r.src.Close()
}
