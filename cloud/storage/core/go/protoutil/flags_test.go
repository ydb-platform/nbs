package protoutil

import (
	"testing"

	"github.com/stretchr/testify/require"
)

////////////////////////////////////////////////////////////////////////////////

type testFlag int32

func TestProtoFlag(t *testing.T) {
	require.Equal(t, uint32(0), ProtoFlag(testFlag(-1)))
	require.Equal(t, uint32(0), ProtoFlag(testFlag(0)))
	require.Equal(t, uint32(1), ProtoFlag(testFlag(1)))
	require.Equal(t, uint32(4), ProtoFlag(testFlag(3)))
	require.Equal(t, uint32(1<<31), ProtoFlag(testFlag(32)))
}
