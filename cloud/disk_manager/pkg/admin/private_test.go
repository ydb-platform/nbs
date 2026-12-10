package admin

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs"
	server_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/configs/server/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/backup"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/types"
)

////////////////////////////////////////////////////////////////////////////////

func TestScheduleTransferFromBackupToDiskTaskWithoutBackupConfig(t *testing.T) {
	cmd := newScheduleTransferFromBackupToDiskTaskCmd(
		nil, // clientConfig
		&server_config.ServerConfig{},
	)
	cmd.SilenceErrors = true
	cmd.SilenceUsage = true
	cmd.SetArgs([]string{"--zone-id=zone", "--id=disk", "--src-image-id=image"})
	require.ErrorContains(t, cmd.Execute(), "backup is not configured")
}

func TestScheduleTransferFromBackupToDiskTaskCheckRestore(t *testing.T) {
	blockSize := uint32(4096)
	backupSize := uint64(1024) * uint64(blockSize)

	newDisk := func(size uint64) nbs.DiskParams {
		return nbs.DiskParams{
			BlockSize:   blockSize,
			BlocksCount: size / uint64(blockSize),
		}
	}

	newKeyHash := func(
		mode types.EncryptionMode,
		keyHash string,
	) *types.EncryptionDesc {

		return &types.EncryptionDesc{
			Mode: mode,
			Key: &types.EncryptionDesc_KeyHash{
				KeyHash: []byte(keyHash),
			},
		}
	}

	// NBS encrypts the data written to a disk mounted with a key.
	kmsKey := &types.EncryptionDesc{
		Mode: types.EncryptionMode_ENCRYPTION_AES_XTS,
		Key: &types.EncryptionDesc_KmsKey{
			KmsKey: &types.KmsKey{
				KekId:        "kek",
				EncryptedDEK: []byte("dek"),
			},
		},
	}

	plainBackup := backup.Meta{Size: backupSize}
	encryptedBackup := backup.Meta{
		Size:              backupSize,
		EncryptionMode:    uint32(types.EncryptionMode_ENCRYPTION_AES_XTS),
		EncryptionKeyHash: []byte("key hash"),
	}

	testCases := []struct {
		name          string
		backupMeta    backup.Meta
		dstDiskSize   uint64
		dstEncryption *types.EncryptionDesc
		// Empty if the restore is allowed.
		expectedError string
	}{
		{
			name:        "disk of backup size",
			backupMeta:  plainBackup,
			dstDiskSize: backupSize,
		},
		{
			name:        "disk larger than backup",
			backupMeta:  plainBackup,
			dstDiskSize: 2 * backupSize,
		},
		{
			name:          "disk smaller than backup",
			backupMeta:    plainBackup,
			dstDiskSize:   backupSize - uint64(blockSize),
			expectedError: "is less than backup size",
		},
		{
			name:          "plain backup with key",
			backupMeta:    plainBackup,
			dstDiskSize:   backupSize,
			dstEncryption: kmsKey,
		},
		{
			name:        "plain backup with key hash",
			backupMeta:  plainBackup,
			dstDiskSize: backupSize,
			dstEncryption: newKeyHash(
				types.EncryptionMode_ENCRYPTION_AES_XTS,
				"key hash",
			),
			expectedError: "backup is not encrypted",
		},
		{
			name:        "encrypted backup with its key hash",
			backupMeta:  encryptedBackup,
			dstDiskSize: backupSize,
			dstEncryption: newKeyHash(
				types.EncryptionMode_ENCRYPTION_AES_XTS,
				"key hash",
			),
		},
		{
			name:          "encrypted backup without encryption",
			backupMeta:    encryptedBackup,
			dstDiskSize:   backupSize,
			expectedError: "backup is encrypted",
		},
		{
			name:        "encrypted backup with other key hash",
			backupMeta:  encryptedBackup,
			dstDiskSize: backupSize,
			dstEncryption: newKeyHash(
				types.EncryptionMode_ENCRYPTION_AES_XTS,
				"other key hash",
			),
			expectedError: "backup is encrypted",
		},
		{
			name:        "encrypted backup with other mode",
			backupMeta:  encryptedBackup,
			dstDiskSize: backupSize,
			dstEncryption: newKeyHash(
				types.EncryptionMode_ENCRYPTION_WITH_ROOT_KMS_PROVIDED_KEY,
				"key hash",
			),
			expectedError: "backup is encrypted",
		},
		{
			name:          "encrypted backup with key",
			backupMeta:    encryptedBackup,
			dstDiskSize:   backupSize,
			dstEncryption: kmsKey,
			expectedError: "backup is encrypted",
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			err := checkRestore(
				testCase.backupMeta,
				newDisk(testCase.dstDiskSize),
				testCase.dstEncryption,
			)
			if len(testCase.expectedError) == 0 {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, testCase.expectedError)
			}
		})
	}
}
