package go126flate

import (
	"bytes"
	"errors"
	"math/rand/v2"
	"testing"

	"github.com/stretchr/testify/require"
)

// mixedData has compressible, incompressible and repetitive stretches, so that
// all block types occur and matches cross blocks and window shifts.
func mixedData(r *rand.Rand, n int) []byte {
	b := make([]byte, 0, n)
	for len(b) < n {
		size := 1 + r.IntN(100000)
		switch r.IntN(4) {
		case 0:
			for range size {
				b = append(b, byte(r.Uint32()))
			}
		case 1:
			for range size {
				b = append(b, byte('a'+r.IntN(8)))
			}
		case 2:
			b = append(b, make([]byte, size)...)
		default:
			if len(b) > 0 {
				start := r.IntN(len(b))
				b = append(b, b[start:min(len(b), start+size)]...)
			}
		}
	}
	return b[:n]
}

// compress writes data in pieces, flushing now and then.
func compress(t *testing.T, level int, concurrent bool, data []byte, seed uint64) []byte {
	var buf bytes.Buffer
	w, err := NewWriter(&buf, level)
	require.NoError(t, err)
	if concurrent {
		w.EncodeConcurrently()
	}
	r := rand.New(rand.NewPCG(seed, 1)) //nolint:gosec // reproducible test input
	for range 2 {
		buf.Reset()
		w.Reset(&buf)
		for rest := data; len(rest) > 0; {
			n := min(len(rest), r.IntN(80000))
			_, err := w.Write(rest[:n])
			require.NoError(t, err)
			rest = rest[n:]
			if r.IntN(40) == 0 {
				require.NoError(t, w.Flush())
			}
		}
		require.NoError(t, w.Close())
	}
	return buf.Bytes()
}

func TestEncodeConcurrentlyMatches(t *testing.T) {
	r := rand.New(rand.NewPCG(5, 6)) //nolint:gosec // reproducible test input
	sizes := []int{0, 1, 65535, 65536, 1 << 20}
	for range 8 {
		sizes = append(sizes, r.IntN(600000))
	}
	for i, size := range sizes {
		data := mixedData(r, size)
		for level := HuffmanOnly; level <= BestCompression; level++ {
			seed := uint64(i)
			require.True(t, bytes.Equal(compress(t, level, false, data, seed), compress(t, level, true, data, seed)), "level %d size %d", level, size)
		}
	}
}

type limitedWriter struct{ left int }

var errLimit = errors.New("limit reached")

func (w *limitedWriter) Write(p []byte) (int, error) {
	if w.left -= len(p); w.left < 0 {
		return 0, errLimit
	}
	return len(p), nil
}

func TestEncodeConcurrentlyReportsErrors(t *testing.T) {
	data := mixedData(rand.New(rand.NewPCG(7, 8)), 1<<20) //nolint:gosec // reproducible test input
	for _, limit := range []int{0, 1000, 100000, 300000} {
		w, err := NewWriter(&limitedWriter{left: limit}, DefaultCompression)
		require.NoError(t, err)
		w.EncodeConcurrently()
		_, werr := w.Write(data)
		require.ErrorIs(t, w.Close(), errLimit, "limit %d", limit)
		if werr != nil {
			require.ErrorIs(t, werr, errLimit)
		}
	}
}
