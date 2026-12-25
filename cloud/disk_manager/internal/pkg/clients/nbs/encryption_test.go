package nbs

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/nbs/cloud/blockstore/public/api/protos"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/types"
)

////////////////////////////////////////////////////////////////////////////////

func TestEncryptionModeMapping(t *testing.T) {
	modes := []struct {
		dm  types.EncryptionMode
		nbs protos.EEncryptionMode
	}{
		{
			types.EncryptionMode_NO_ENCRYPTION,
			protos.EEncryptionMode_NO_ENCRYPTION,
		},
		{
			types.EncryptionMode_ENCRYPTION_AES_XTS,
			protos.EEncryptionMode_ENCRYPTION_AES_XTS,
		},
		{
			types.EncryptionMode_ENCRYPTION_WITH_ROOT_KMS_PROVIDED_KEY,
			protos.EEncryptionMode_ENCRYPTION_WITH_ROOT_KMS_PROVIDED_KEY,
		},
		{
			types.EncryptionMode_ENCRYPTION_AES_256_XTS,
			protos.EEncryptionMode_ENCRYPTION_AES_256_XTS,
		},
		{
			types.EncryptionMode_ENCRYPTION_WITH_ROOT_KMS_PROVIDED_KEY_AES_256,
			protos.EEncryptionMode_ENCRYPTION_WITH_ROOT_KMS_PROVIDED_KEY_AES_256,
		},
	}

	for _, m := range modes {
		nbsMode, err := toEncryptionMode(m.dm)
		require.NoError(t, err)
		require.Equal(t, m.nbs, nbsMode)

		dmMode, err := fromEncryptionMode(m.nbs)
		require.NoError(t, err)
		require.Equal(t, m.dm, dmMode)

		// Enum values must stay in sync between NBS and Disk Manager.
		require.Equal(t, int32(m.dm), int32(m.nbs))
	}

	_, err := toEncryptionMode(types.EncryptionMode(100))
	require.Error(t, err)

	_, err = fromEncryptionMode(protos.EEncryptionMode(100))
	require.Error(t, err)
}

func TestResetEncryptionIfNeeded(t *testing.T) {
	require.Nil(t, resetEncryptionIfNeeded(nil))

	cases := []struct {
		mode     types.EncryptionMode
		expected types.EncryptionMode
	}{
		{
			types.EncryptionMode_NO_ENCRYPTION,
			types.EncryptionMode_NO_ENCRYPTION,
		},
		{
			types.EncryptionMode_ENCRYPTION_AES_XTS,
			types.EncryptionMode_ENCRYPTION_AES_XTS,
		},
		{
			types.EncryptionMode_ENCRYPTION_AES_256_XTS,
			types.EncryptionMode_ENCRYPTION_AES_256_XTS,
		},
		// Root KMS disks are mounted without encryption: NBS handles it.
		{
			types.EncryptionMode_ENCRYPTION_WITH_ROOT_KMS_PROVIDED_KEY,
			types.EncryptionMode_NO_ENCRYPTION,
		},
		{
			types.EncryptionMode_ENCRYPTION_WITH_ROOT_KMS_PROVIDED_KEY_AES_256,
			types.EncryptionMode_NO_ENCRYPTION,
		},
	}

	for _, c := range cases {
		desc := &types.EncryptionDesc{Mode: c.mode}
		reset := resetEncryptionIfNeeded(desc)
		require.Equal(t, c.expected, reset.Mode)
		require.Equal(t, c.mode, desc.Mode)
	}
}
