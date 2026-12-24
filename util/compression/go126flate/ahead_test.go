package go126flate

import (
	"bytes"
	"math/rand/v2"
	"testing"

	"github.com/stretchr/testify/require"
)

// compressAhead compresses data in blocks, using matches found ahead for each,
// with writes of random sizes. It also reports how many matches were found.
func compressAhead(t *testing.T, level int, data []byte, r *rand.Rand) (ahead, plain []byte, found int) {
	var a, p bytes.Buffer
	wa, err := NewWriter(&a, level)
	require.NoError(t, err)
	wa.EncodeConcurrently()
	wp, err := NewWriter(&p, level)
	require.NoError(t, err)

	var m *Matches
	maxWrite := 1 + r.IntN(100000)
	for off := 0; off < len(data); {
		end := min(len(data), off+1+r.IntN(300000))
		m = FindMatches(m, level, data[max(0, off-HistorySize):off], data[off:end], int64(off))
		if m != nil {
			for _, v := range m.found {
				if v != 0 {
					found++
				}
			}
		}
		wa.UseMatches(m)
		for off < end {
			n := min(end-off, 1+r.IntN(maxWrite))
			_, err := wa.Write(data[off : off+n])
			require.NoError(t, err)
			_, err = wp.Write(data[off : off+n])
			require.NoError(t, err)
			off += n
		}
	}
	require.NoError(t, wa.Close())
	require.NoError(t, wp.Close())
	return a.Bytes(), p.Bytes(), found
}

func TestMatchesAheadGiveSameOutput(t *testing.T) {
	r := rand.New(rand.NewPCG(11, 12)) //nolint:gosec // reproducible test input
	found := 0
	for range 60 {
		data := mixedData(r, r.IntN(1500000))
		level := 4 + r.IntN(6)
		a, p, n := compressAhead(t, level, data, r)
		require.True(t, bytes.Equal(a, p), "level %d size %d", level, len(data))
		found += n
	}
	require.Positive(t, found)
}

func FuzzMatchesAhead(f *testing.F) {
	f.Add(uint64(1), []byte("abcabcabcabd"), uint16(9000))
	f.Fuzz(func(t *testing.T, seed uint64, unit []byte, repeats uint16) {
		if len(unit) == 0 || len(unit) > 1000 {
			return
		}
		r := rand.New(rand.NewPCG(seed, 2)) //nolint:gosec // reproducible test input
		data := bytes.Repeat(unit, int(repeats%2000)+40)
		for range r.IntN(len(data)/20 + 1) {
			data[r.IntN(len(data))] = byte(r.Uint32())
		}
		a, p, _ := compressAhead(t, 4+r.IntN(6), data, r)
		require.True(t, bytes.Equal(a, p))
	})
}
