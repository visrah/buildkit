package proto

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// Sizes around the tiers of the buffer pool, including a file transfer chunk.
func TestCodecRoundTrip(t *testing.T) {
	for _, size := range []int{0, 100, 4 << 10, 32 << 10, 32<<10 + 16, 64 << 10, 64<<10 + 1, 1 << 20, 3 << 20} {
		for range 3 {
			in := wrapperspb.Bytes(bytes.Repeat([]byte{byte(size % 251)}, size))
			data, err := codec{}.Marshal(in)
			require.NoError(t, err)

			out := &wrapperspb.BytesValue{}
			require.NoError(t, codec{}.Unmarshal(data, out))
			data.Free()
			require.True(t, bytes.Equal(in.Value, out.Value), "size %d", size)
		}
	}
}

func TestBufferPoolTiers(t *testing.T) {
	buf := bufferPool.Get(32<<10 + 16)
	defer bufferPool.Put(buf)
	require.Equal(t, 64<<10, cap(*buf))
}
