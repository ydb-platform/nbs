package persistence

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/ydb-platform/nbs/cloud/tasks/metrics/empty"
	persistence_config "github.com/ydb-platform/nbs/cloud/tasks/persistence/config"

	"github.com/golang/protobuf/proto"
	"github.com/stretchr/testify/require"
)

func TestS3ListObjectsMaxKeys(t *testing.T) {
	for _, maxKeys := range []uint32{1, 17, 1000} {
		server := httptest.NewServer(http.HandlerFunc(func(
			writer http.ResponseWriter,
			request *http.Request,
		) {

			require.Equal(
				t,
				fmt.Sprint(maxKeys),
				request.URL.Query().Get("max-keys"),
			)
			writer.Header().Set("Content-Type", "application/xml")
			_, err := io.WriteString(
				writer,
				`<ListBucketResult><IsTruncated>false</IsTruncated>`+
					`<Contents><Key>chunks/a</Key></Contents></ListBucketResult>`,
			)
			require.NoError(t, err)
		}))
		credentialsFile := filepath.Join(t.TempDir(), "credentials.json")
		require.NoError(
			t,
			os.WriteFile(
				credentialsFile,
				[]byte(`{"id":"test","secret":"test"}`),
				0600,
			),
		)
		config := &persistence_config.S3Config{
			Endpoint:            proto.String(server.URL),
			Region:              proto.String("test"),
			CredentialsFilePath: proto.String(credentialsFile),
			ListObjectsMaxKeys:  proto.Uint32(maxKeys),
		}
		client, err := NewS3ClientFromConfig(
			config, empty.NewRegistry(), nil, nil,
		)
		require.NoError(t, err)
		keys, next, err := client.ListObjectKeys(
			newContext(), "bucket", "chunks/", "",
		)
		require.NoError(t, err)
		require.Equal(t, []string{"chunks/a"}, keys)
		require.Empty(t, next)
		server.Close()
	}

	for _, invalid := range []uint32{0, 1001} {
		_, err := NewS3ClientFromConfig(
			&persistence_config.S3Config{ListObjectsMaxKeys: proto.Uint32(invalid)},
			empty.NewRegistry(), nil, nil,
		)
		require.Error(t, err)
	}
}
