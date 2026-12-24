package go126flate

import (
	"io"
	"sync"
)

// Most of the time at levels 4 to 9 goes into finding matches. The match found
// at a position depends only on the input up to it and shortly after it, not on
// what was emitted before, so it can be computed on another goroutine before the
// Writer gets there. The Writer still makes every decision about the output and
// finds the matches it was not given itself.

// HistorySize is the number of bytes preceding a stretch of input that
// FindMatches needs to cover all of it.
const HistorySize = windowSize

// Matches holds the matches found for a stretch of input.
type Matches struct {
	start int64
	found []uint32 // per position: 0 if unknown, noMatch or length<<16|offset
}

const noMatch = 1

var matchers [BestCompression + 1]sync.Pool

// FindMatches finds matches in data, which begins at offset start of the input.
// history is the input preceding data, up to HistorySize bytes. m is reused if
// not nil. It returns nil for levels that cannot use matches found ahead.
func FindMatches(m *Matches, level int, history, data []byte, start int64) *Matches {
	if level == DefaultCompression {
		level = 6
	}
	if level < 4 || level > BestCompression {
		return nil
	}
	if m == nil {
		m = &Matches{}
	}
	m.start = start
	if cap(m.found) < len(data) {
		m.found = make([]uint32, len(data))
	}
	m.found = m.found[:len(data)]
	clear(m.found)

	d, _ := matchers[level].Get().(*compressor)
	if d == nil {
		d = &compressor{}
		if err := d.init(io.Discard, level); err != nil {
			return nil
		}
		d.recording = true
	} else {
		d.reset(io.Discard)
	}
	d.shifted = start - int64(len(history))
	d.ahead = m
	_, _ = d.write(history) // nothing is written, so there are no errors
	_, _ = d.write(data)
	d.step(d)
	d.ahead = nil
	matchers[level].Put(d)
	return m
}

// UseMatches makes the Writer use m, which may be nil, for the input that
// follows. m must have been found at the Writer's level on the same input, and
// must not be changed while the Writer may still be reading it.
func (w *Writer) UseMatches(m *Matches) {
	if !w.d.flushed {
		w.d.ahead = m
	}
}

// match returns the match at d.index, like findMatch.
func (d *compressor) match(lookahead int) (length, offset int, ok bool) {
	// Closer to the start of the window or the end of the input, findMatch
	// has fewer candidates to choose from.
	var i int64 = -1
	if m := d.ahead; m != nil && d.index >= windowSize && lookahead >= minMatchLength+maxMatchLength {
		if i = d.shifted + int64(d.index) - m.start; i >= int64(len(m.found)) {
			i = -1
		}
	}
	if i >= 0 && !d.recording {
		switch v := d.ahead.found[i]; v {
		case 0:
		case noMatch:
			return minMatchLength - 1, 0, false
		default:
			return int(v >> 16), int(v & 0xffff), true
		}
	}
	length, offset, ok = d.findMatch(d.index, d.chainHead-d.hashOffset, minMatchLength-1, lookahead)
	if i >= 0 && d.recording {
		v := uint32(noMatch)
		if ok {
			v = uint32(length)<<16 | uint32(offset)
		}
		d.ahead.found[i] = v
	}
	return length, offset, ok
}
