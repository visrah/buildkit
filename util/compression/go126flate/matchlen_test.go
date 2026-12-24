package go126flate

import (
	"bytes"
	"testing"
)

func TestMatchLen(t *testing.T) {
	for size := range 40 {
		a := bytes.Repeat([]byte{'a'}, size)
		for diff := range size + 1 {
			b := bytes.Clone(a)
			if diff < size {
				b[diff] = 'b'
			}
			for max := range size + 1 {
				if got, want := matchLen(a, b, max), min(diff, max); got != want {
					t.Fatalf("matchLen(size=%d, diff=%d, max=%d) = %d, want %d", size, diff, max, got, want)
				}
			}
		}
	}
}
