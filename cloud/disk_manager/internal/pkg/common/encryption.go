package common

import (
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/types"
)

////////////////////////////////////////////////////////////////////////////////

// IsRootKmsEncryptionMode reports whether NBS itself encrypts the disk with a
// Root KMS key. Such disks are mounted without encryption options, and their
// snapshots and images hold plaintext.
func IsRootKmsEncryptionMode(mode types.EncryptionMode) bool {
	switch mode {
	case types.EncryptionMode_ENCRYPTION_WITH_ROOT_KMS_PROVIDED_KEY,
		types.EncryptionMode_ENCRYPTION_WITH_ROOT_KMS_PROVIDED_KEY_AES_256:
		return true
	default:
		return false
	}
}
