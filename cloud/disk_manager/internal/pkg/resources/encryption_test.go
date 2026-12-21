package resources

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/types"
)

////////////////////////////////////////////////////////////////////////////////

func TestGetEncryptionModeAndKeyHash(t *testing.T) {
	keyHash := []byte("keyhash")

	cases := []struct {
		desc            *types.EncryptionDesc
		expectedMode    types.EncryptionMode
		expectedKeyHash []byte
	}{
		{nil, types.EncryptionMode_NO_ENCRYPTION, nil},
		{
			&types.EncryptionDesc{Mode: types.EncryptionMode_NO_ENCRYPTION},
			types.EncryptionMode_NO_ENCRYPTION,
			nil,
		},
		{
			&types.EncryptionDesc{
				Mode: types.EncryptionMode_ENCRYPTION_AES_XTS,
				Key:  &types.EncryptionDesc_KeyHash{KeyHash: keyHash},
			},
			types.EncryptionMode_ENCRYPTION_AES_XTS,
			keyHash,
		},
		{
			&types.EncryptionDesc{
				Mode: types.EncryptionMode_ENCRYPTION_AES_256_XTS,
				Key:  &types.EncryptionDesc_KeyHash{KeyHash: keyHash},
			},
			types.EncryptionMode_ENCRYPTION_AES_256_XTS,
			keyHash,
		},
		// Images/snapshots of Root KMS encrypted disks are not encrypted.
		{
			&types.EncryptionDesc{
				Mode: types.EncryptionMode_ENCRYPTION_WITH_ROOT_KMS_PROVIDED_KEY,
			},
			types.EncryptionMode_NO_ENCRYPTION,
			nil,
		},
		{
			&types.EncryptionDesc{
				Mode: types.EncryptionMode_ENCRYPTION_WITH_ROOT_KMS_PROVIDED_KEY_AES_256,
			},
			types.EncryptionMode_NO_ENCRYPTION,
			nil,
		},
	}

	for _, c := range cases {
		mode, hash, err := GetEncryptionModeAndKeyHash(c.desc)
		require.NoError(t, err)
		require.Equal(t, c.expectedMode, mode)
		require.Equal(t, c.expectedKeyHash, hash)
	}
}
