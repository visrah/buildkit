package applyahead

import (
	"bytes"
	"compress/gzip"
	"io"
	"math/rand"
	"sync/atomic"
	"testing"
	"testing/iotest"

	"github.com/containerd/containerd/v2/core/diff"
	ocispecs "github.com/opencontainers/image-spec/specs-go/v1"
	"github.com/pkg/errors"
	"github.com/stretchr/testify/require"
)

type source struct {
	io.Reader
	closed atomic.Bool
}

func (s *source) Close() error {
	s.closed.Store(true)
	return nil
}

func randomBytes(n int) []byte {
	b := make([]byte, n)
	rnd := rand.New(rand.NewSource(1)) //nolint:gosec // deterministic test data
	_, _ = rnd.Read(b)
	return b
}

func TestReaderContent(t *testing.T) {
	for _, size := range []int{0, 1, blockSize - 1, blockSize, blockSize + 1, blocks * blockSize, 3*blocks*blockSize + 7} {
		data := randomBytes(size)
		src := &source{Reader: iotest.HalfReader(bytes.NewReader(data))}
		r := newReader(src)
		require.NoError(t, iotest.TestReader(r, data))
		require.NoError(t, r.Close())
		require.True(t, src.closed.Load())
	}
}

func TestReaderError(t *testing.T) {
	expected := errors.New("broken source")
	data := randomBytes(blockSize + 100)
	r := newReader(&source{Reader: io.MultiReader(bytes.NewReader(data), iotest.ErrReader(expected))})
	defer r.Close()

	got, err := io.ReadAll(r)
	require.ErrorIs(t, err, expected)
	require.Equal(t, data, got)

	_, err = r.Read(make([]byte, 1))
	require.ErrorIs(t, err, expected)
}

func TestReaderEarlyClose(t *testing.T) {
	for _, read := range []int{0, 1, 2 * blockSize} {
		src := &source{Reader: bytes.NewReader(randomBytes(32 * blockSize))}
		r := newReader(src)
		_, err := io.ReadFull(r, make([]byte, read))
		require.NoError(t, err)
		require.NoError(t, r.Close())
		require.NoError(t, r.Close())
		require.True(t, src.closed.Load())

		_, err = r.Read(make([]byte, 1))
		require.ErrorIs(t, err, io.ErrClosedPipe)
	}
}

type compressedStream struct {
	io.Reader
}

func (compressedStream) MediaType() string { return ocispecs.MediaTypeImageLayerGzip }
func (compressedStream) Close() error      { return nil }

func TestRegister(t *testing.T) {
	Register()

	data := randomBytes(5 * blockSize)
	var buf bytes.Buffer
	w := gzip.NewWriter(&buf)
	_, err := w.Write(data)
	require.NoError(t, err)
	require.NoError(t, w.Close())

	p, err := diff.GetProcessor(t.Context(), compressedStream{Reader: &buf}, nil)
	require.NoError(t, err)
	defer p.Close()
	require.IsType(t, &processor{}, p)
	require.Equal(t, ocispecs.MediaTypeImageLayer, p.MediaType())

	got, err := io.ReadAll(p)
	require.NoError(t, err)
	require.Equal(t, data, got)

	_, ok := handler(t.Context(), ocispecs.MediaTypeImageLayer)
	require.False(t, ok)
}
