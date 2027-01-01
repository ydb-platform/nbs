package backup

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/monitoring/metrics"
	"github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/logging"
	tasks_metrics "github.com/ydb-platform/nbs/cloud/tasks/metrics/mocks"
	"github.com/ydb-platform/nbs/cloud/tasks/persistence"
)

////////////////////////////////////////////////////////////////////////////////

func newTestS3(keyPrefix string, kekID string, kek []byte) (*S3, error) {
	return NewS3(
		nil, // s3
		"bucket",
		keyPrefix,
		kekID,
		kek,
		0, // uploadBytesPerSecond
		metrics.NewEmptyRegistry(),
	)
}

func TestNewS3FailsOnWrongKekSize(t *testing.T) {
	_, err := newTestS3("", "kek1", make([]byte, 16))
	require.Error(t, err)
}

func TestNewS3FailsOnEmptyKekID(t *testing.T) {
	_, err := newTestS3("", "", make([]byte, keySize))
	require.Error(t, err)
}

func TestNewS3WithoutKek(t *testing.T) {
	backupS3, err := newTestS3("", "", nil)
	require.NoError(t, err)

	dek, err := backupS3.EnsureEncryptedDEK(nil)
	require.NoError(t, err)
	require.Empty(t, dek)
	require.NoError(t, backupS3.CheckEncryptedDEK(nil))

	_, err = backupS3.NewEncryptedDEK()
	require.Error(t, err)

	err = backupS3.CheckEncryptedDEK([]byte("dek"))
	require.True(t, errors.Is(err, errors.NewEmptyNonRetriableError()))

	_, err = backupS3.EnsureEncryptedDEK([]byte("dek"))
	require.True(t, errors.Is(err, errors.NewEmptyNonRetriableError()))

	err = backupS3.PutObject(
		context.Background(),
		"chunks/chunk1",
		[]byte("dek"),
		persistence.S3Object{Data: []byte("abc")},
	)
	require.True(t, errors.Is(err, errors.NewEmptyNonRetriableError()))
}

func TestNewS3FailsWhenOnlyKekIDIsSet(t *testing.T) {
	_, err := newTestS3("", "kek1", nil)
	require.Error(t, err)
}

func TestNewS3TrimsKekWhitespace(t *testing.T) {
	kek := make([]byte, keySize)
	kek[0] = 1
	kek[keySize-1] = '\n'

	_, err := newTestS3("", "kek1", kek)
	require.NoError(t, err)

	clean := make([]byte, keySize)
	clean[0] = 1
	padded := append(append([]byte{'\n'}, clean...), '\n')
	backupS3, err := newTestS3("", "kek1", padded)
	require.NoError(t, err)

	encryptedDEK, err := backupS3.NewEncryptedDEK()
	require.NoError(t, err)

	expected, err := newTestS3("", "kek1", clean)
	require.NoError(t, err)

	_, err = expected.decryptDEK(encryptedDEK)
	require.NoError(t, err)
}

func TestEncryptAndDecrypt(t *testing.T) {
	aead, err := newAEAD(make([]byte, keySize))
	require.NoError(t, err)

	data := []byte("chunk data")
	sealed, err := encrypt(aead, data, []byte("chunks/chunk1"))
	require.NoError(t, err)
	require.Len(t, sealed, aead.NonceSize()+len(data)+aead.Overhead())
	require.NotContains(t, string(sealed), string(data))

	opened, err := decrypt(aead, sealed, []byte("chunks/chunk1"))
	require.NoError(t, err)
	require.Equal(t, data, opened)

	resealed, err := encrypt(aead, data, []byte("chunks/chunk1"))
	require.NoError(t, err)
	require.NotEqual(t, sealed, resealed)

	_, err = decrypt(aead, sealed, []byte("chunks/chunk2"))
	require.Error(t, err)

	sealed[len(sealed)-1] ^= 1
	_, err = decrypt(aead, sealed, []byte("chunks/chunk1"))
	require.Error(t, err)

	_, err = decrypt(aead, sealed[:aead.NonceSize()], nil)
	require.Error(t, err)
}

func TestEncryptedDEK(t *testing.T) {
	kek := make([]byte, keySize)
	kek[0] = 1

	backupS3, err := newTestS3("", "kek1", kek)
	require.NoError(t, err)

	encryptedDEK, err := backupS3.NewEncryptedDEK()
	require.NoError(t, err)
	require.Len(t, encryptedDEK, 12+keySize+16)

	dek, err := backupS3.decryptDEK(encryptedDEK)
	require.NoError(t, err)

	sealed, err := encrypt(dek, []byte("data"), nil)
	require.NoError(t, err)

	opened, err := decrypt(dek, sealed, nil)
	require.NoError(t, err)
	require.Equal(t, []byte("data"), opened)

	otherKEK := make([]byte, keySize)
	other, err := newTestS3("", "kek2", otherKEK)
	require.NoError(t, err)

	_, err = other.decryptDEK(encryptedDEK)
	require.Error(t, err)

	sameKey, err := newTestS3("", "kek2", kek)
	require.NoError(t, err)

	_, err = sameKey.decryptDEK(encryptedDEK)
	require.Error(t, err)
}

func TestCheckEncryptedDEK(t *testing.T) {
	kek := make([]byte, keySize)
	kek[0] = 1

	backupS3, err := newTestS3("", "kek1", kek)
	require.NoError(t, err)

	encryptedDEK, err := backupS3.NewEncryptedDEK()
	require.NoError(t, err)
	require.NoError(t, backupS3.CheckEncryptedDEK(encryptedDEK))

	err = backupS3.CheckEncryptedDEK([]byte("bad"))
	require.True(t, errors.Is(err, errors.NewEmptyNonRetriableError()))
}

func TestGetBackupChunkMetadataUsesHead(t *testing.T) {
	for _, tc := range []struct {
		name        string
		checksum    string
		compression string
		status      int
		fails       bool
	}{
		{name: "compressed", checksum: "123", compression: "lz4"},
		{name: "uncompressed", checksum: "0"},
		{name: "missing checksum", fails: true},
		{name: "invalid checksum", checksum: "invalid", fails: true},
		{name: "checksum overflow", checksum: "4294967296", fails: true},
		{name: "missing object", status: http.StatusNotFound, fails: true},
		{name: "server error", status: http.StatusInternalServerError,
			fails: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(
				w http.ResponseWriter, r *http.Request,
			) {

				require.Equal(t, http.MethodHead, r.Method)
				require.Equal(t, "/bucket/backup/chunks/chunk", r.URL.Path)
				if tc.checksum != "" {
					w.Header().Set("X-Amz-Meta-Checksum", tc.checksum)
				}

				if tc.compression != "" {
					w.Header().Set("X-Amz-Meta-Compression", tc.compression)
				}

				if tc.status != 0 {
					w.WriteHeader(tc.status)
				}
			}))
			defer server.Close()

			client, err := persistence.NewS3Client(
				server.URL, "region",
				persistence.NewS3Credentials("id", "secret"),
				time.Second,
				tasks_metrics.NewIgnoreUnknownCallsRegistryMock(),
				0, nil, nil, 0,
			)
			require.NoError(t, err)
			store, err := NewS3(
				client, "bucket", "backup", "", nil, 0,
				metrics.NewEmptyRegistry(),
			)
			require.NoError(t, err)
			ctx := logging.SetLogger(
				context.Background(),
				logging.NewStderrLogger(logging.InfoLevel),
			)
			metadata, err := store.GetChunkMetadata(ctx, "chunk")
			if tc.fails {
				require.Error(t, err)
				return
			}

			require.NoError(t, err)
			require.Empty(t, metadata.Data)
			require.Equal(t, tc.compression, metadata.Compression)
			if tc.checksum == "123" {
				require.EqualValues(t, 123, metadata.Checksum)
			} else {
				require.Zero(t, metadata.Checksum)
			}
		})
	}
}
