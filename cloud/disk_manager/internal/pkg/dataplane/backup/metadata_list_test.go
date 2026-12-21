package backup

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/monitoring/metrics"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/resources"
	tasks_metrics "github.com/ydb-platform/nbs/cloud/tasks/metrics/mocks"
	"github.com/ydb-platform/nbs/cloud/tasks/persistence"

	"github.com/stretchr/testify/require"
)

////////////////////////////////////////////////////////////////////////////////

func TestListResourceMetadataUsesOnlyItsPrefix(t *testing.T) {
	for _, image := range []bool{true, false} {
		name := "snapshots"
		if image {
			name = "images"
		}

		t.Run(
			name,
			func(t *testing.T) {
				prefix := "backup/" + name + "/"
				calls := 0
				server := httptest.NewServer(
					http.HandlerFunc(
						func(
							w http.ResponseWriter,
							r *http.Request,
						) {

							calls++
							require.Equal(
								t, prefix,
								r.URL.Query().Get("prefix"),
							)
							token := r.URL.Query().Get("continuation-token")
							id, next := "one", "next"
							if token != "" {
								require.Equal(t, "next", token)
								id, next = "two", ""
							}

							key := prefix + id + "/meta.json"
							if !image {
								key = prefix + "disk/" + id + "/meta.json"
							}

							w.Header().Set("Content-Type", "application/xml")
							_, _ = fmt.Fprintf(
								w,
								"<ListBucketResult>"+
									"<IsTruncated>%t</IsTruncated>",
								next != "",
							)
							if next != "" {
								_, _ = fmt.Fprintf(
									w,
									"<NextContinuationToken>%s"+
										"</NextContinuationToken>",
									next,
								)
							}

							_, _ = fmt.Fprintf(
								w,
								"<Contents><Key>%s</Key></Contents>",
								key,
							)
							_, _ = fmt.Fprintf(
								w,
								"<Contents><Key>%sunrelated</Key></Contents>",
								prefix,
							)
							_, _ = fmt.Fprint(w, "</ListBucketResult>")
						},
					),
				)
				defer server.Close()
				client, err := persistence.NewS3Client(
					server.URL,
					"region",
					persistence.NewS3Credentials("id", "secret"),
					time.Second,
					tasks_metrics.NewIgnoreUnknownCallsRegistryMock(),
					0,
					nil,
					nil,
					0,
				)
				require.NoError(t, err)
				store, err := NewS3(
					client,
					"bucket",
					"backup",
					"",
					nil,
					0,
					metrics.NewEmptyRegistry(),
				)
				require.NoError(t, err)
				ctx := restoreMetadataTestContext()
				if image {
					ids, err := store.ListImageMetadata(ctx)
					require.NoError(t, err)
					require.Equal(t, []string{"one", "two"}, ids)
				} else {
					ids, err := store.ListSnapshotMetadata(ctx)
					require.NoError(t, err)
					require.Equal(
						t,
						[]resources.SnapshotBackupID{
							{SnapshotID: "one", DiskID: "disk"},
							{SnapshotID: "two", DiskID: "disk"},
						},
						ids,
					)
				}

				require.Equal(t, 2, calls)
			},
		)
	}
}
