package compression

import (
	"bytes"
	"io"
	"math/rand/v2"
	"testing"

	"github.com/pkg/errors"
	"github.com/stretchr/testify/require"
)

func pipelineTestData(n int) []byte {
	r := rand.New(rand.NewPCG(1, 2)) //nolint:gosec // reproducible test input
	b := make([]byte, n)
	for i := range b {
		b[i] = byte('a' + r.IntN(6))
	}
	return b
}

// gzipWrites compresses the writes, through a Pipeline if piped.
func gzipWrites(t *testing.T, level int, piped bool, writes [][]byte) []byte {
	var buf bytes.Buffer
	w, err := gzipWriter(Config{Level: &level})(&buf)
	require.NoError(t, err)
	if piped {
		w = Pipeline(w)
		require.IsType(t, &pipelineWriter{}, w)
	}
	for _, p := range writes {
		n, err := w.Write(p)
		require.NoError(t, err)
		require.Equal(t, len(p), n)
	}
	require.NoError(t, w.Close())
	require.NoError(t, w.Close())
	return buf.Bytes()
}

func TestPipelineMatchesDirectWrites(t *testing.T) {
	r := rand.New(rand.NewPCG(3, 4)) //nolint:gosec // reproducible test input
	for _, level := range []int{-2, -1, 0, 1, 6, 9} {
		for _, size := range []int{0, 1, pipelineBlockSize - 1, pipelineBlockSize, 3*pipelineBlockSize + 17} {
			var writes [][]byte
			for rest := pipelineTestData(size); len(rest) > 0; {
				n := min(len(rest), r.IntN(70000))
				writes = append(writes, rest[:n])
				rest = rest[n:]
			}
			require.Equal(t, gzipWrites(t, level, false, writes), gzipWrites(t, level, true, writes), "level %d size %d", level, size)
		}
		// Larger than a block, between smaller writes.
		data := pipelineTestData(3 * pipelineBlockSize)
		writes := [][]byte{data[:100], data[100 : pipelineBlockSize+200], data[pipelineBlockSize+200:]}
		require.Equal(t, gzipWrites(t, level, false, writes), gzipWrites(t, level, true, writes), "level %d", level)
	}
}

// The end of a write at this position changes which matches the compressor can
// find, so merging or splitting writes would change the output.
func TestPipelineKeepsWriteBoundaries(t *testing.T) {
	const boundary = 65535
	data := make([]byte, 100000)
	r := rand.NewChaCha8([32]byte{})
	_, _ = r.Read(data)
	copy(data[65274:65304], data[65274-32700:])

	split := [][]byte{data[:boundary], data[boundary:]}
	direct := gzipWrites(t, 6, false, split)
	require.NotEqual(t, gzipWrites(t, 6, false, [][]byte{data}), direct, "input no longer depends on the split")
	require.Equal(t, direct, gzipWrites(t, 6, true, split))
}

type failingWriter struct{ after int }

var errPipelineTest = errors.New("write failed")

func (f *failingWriter) Write(p []byte) (int, error) {
	if f.after -= len(p); f.after < 0 {
		return 0, errPipelineTest
	}
	return len(p), nil
}

func TestPipelineReportsErrors(t *testing.T) {
	data := pipelineTestData(4 * pipelineBlockSize)
	for _, after := range []int{0, 5, 100, 200 * 1024} {
		gz, err := gzipWriter(Config{})(&failingWriter{after: after})
		require.NoError(t, err)
		pw := Pipeline(gz)
		_, werr := io.Copy(pw, bytes.NewReader(data))
		cerr := pw.Close()
		require.ErrorIs(t, cerr, errPipelineTest, "after %d", after)
		if werr != nil {
			require.ErrorIs(t, werr, errPipelineTest)
		}
	}
}

func TestPipelineLeavesOtherWritersAlone(t *testing.T) {
	w := nopCloser{io.Discard}
	require.Equal(t, w, Pipeline(w))
}

type nopCloser struct{ io.Writer }

func (nopCloser) Close() error { return nil }

// Many blocks with repeats at all distances, so that matches found ahead are
// used across blocks and window shifts.
func TestPipelineMatchesDirectWritesLong(t *testing.T) {
	r := rand.New(rand.NewPCG(9, 10)) //nolint:gosec // reproducible test input
	for _, level := range []int{4, 6, 9} {
		data := pipelineTestData(1000)
		for len(data) < 12*pipelineBlockSize {
			if r.IntN(3) == 0 {
				data = append(data, pipelineTestData(1+r.IntN(2000))...)
				continue
			}
			start := max(0, len(data)-1-r.IntN(40000))
			data = append(data, data[start:min(len(data), start+1+r.IntN(5000))]...)
			data = append(data, byte(r.Uint32()))
		}
		var writes [][]byte
		for rest := data; len(rest) > 0; {
			n := min(len(rest), r.IntN(70000))
			if r.IntN(50) == 0 {
				n = min(len(rest), 2*pipelineBlockSize)
			}
			writes = append(writes, rest[:n])
			rest = rest[n:]
		}
		require.True(t, bytes.Equal(gzipWrites(t, level, false, writes), gzipWrites(t, level, true, writes)), "level %d", level)
	}
}
