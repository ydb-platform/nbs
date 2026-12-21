package common

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/types"
)

////////////////////////////////////////////////////////////////////////////////

func TestIsRootKmsEncryptionMode(t *testing.T) {
	require.False(t, IsRootKmsEncryptionMode(types.EncryptionMode_NO_ENCRYPTION))
	require.False(t, IsRootKmsEncryptionMode(types.EncryptionMode_ENCRYPTION_AES_XTS))
	require.True(t, IsRootKmsEncryptionMode(types.EncryptionMode_ENCRYPTION_WITH_ROOT_KMS_PROVIDED_KEY))
	require.False(t, IsRootKmsEncryptionMode(types.EncryptionMode_ENCRYPTION_AES_256_XTS))
	require.True(t, IsRootKmsEncryptionMode(types.EncryptionMode_ENCRYPTION_WITH_ROOT_KMS_PROVIDED_KEY_AES_256))
}
