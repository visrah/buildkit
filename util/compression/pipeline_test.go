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

func TestPipelineMatchesDirectWrites(t *testing.T) {
	r := rand.New(rand.NewPCG(3, 4)) //nolint:gosec // reproducible test input
	for _, level := range []int{-2, -1, 0, 1, 6, 9} {
		for _, size := range []int{0, 1, pipelineBlockSize - 1, pipelineBlockSize, 3*pipelineBlockSize + 17} {
			data := pipelineTestData(size)

			var direct, piped bytes.Buffer
			dw, err := gzipWriter(Config{Level: &level})(&direct)
			require.NoError(t, err)
			_, err = dw.Write(data)
			require.NoError(t, err)
			require.NoError(t, dw.Close())

			gz, err := gzipWriter(Config{Level: &level})(&piped)
			require.NoError(t, err)
			pw := Pipeline(gz)
			require.IsType(t, &pipelineWriter{}, pw)
			for rest := data; len(rest) > 0; {
				n := min(len(rest), 1+r.IntN(70000))
				written, err := pw.Write(rest[:n])
				require.NoError(t, err)
				require.Equal(t, n, written)
				rest = rest[n:]
			}
			require.NoError(t, pw.Close())
			require.NoError(t, pw.Close())

			require.Equal(t, direct.Bytes(), piped.Bytes(), "level %d size %d", level, size)
		}
	}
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
