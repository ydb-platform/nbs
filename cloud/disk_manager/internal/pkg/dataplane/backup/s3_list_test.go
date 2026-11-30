package backup

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/monitoring/metrics"
	"github.com/ydb-platform/nbs/cloud/tasks/metrics/empty"
	"github.com/ydb-platform/nbs/cloud/tasks/persistence"
)

////////////////////////////////////////////////////////////////////////////////

// Answers every listing with the same two objects and keeps the last query.
type listingS3 struct {
	mutex sync.Mutex
	query url.Values
}

func (s *listingS3) lastQuery() url.Values {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	return s.query
}

func (s *listingS3) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mutex.Lock()
	s.query = r.URL.Query()
	s.mutex.Unlock()

	w.Header().Set("Content-Type", "application/xml")
	_, _ = w.Write([]byte(
		`<?xml version="1.0" encoding="UTF-8"?>` +
			`<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">` +
			`<IsTruncated>true</IsTruncated>` +
			`<Contents><Key>backups/chunks/a2</Key>` +
			`<LastModified>2026-11-02T10:00:00.000Z</LastModified>` +
			`<Size>20</Size></Contents>` +
			`<Contents><Key>backups/chunks/a3</Key>` +
			`<LastModified>2026-11-03T10:00:00.000Z</LastModified>` +
			`<Size>30</Size></Contents>` +
			`</ListBucketResult>`,
	))
}

func TestS3ListChunksListsUnderTheKeyPrefixAndReturnsChunkIDs(t *testing.T) {
	storage := &listingS3{}
	server := httptest.NewServer(storage)
	defer server.Close()

	s3Client, err := persistence.NewS3Client(
		server.URL,
		"region",
		persistence.NewS3Credentials("test", "test"),
		10*time.Second, // callTimeout
		empty.NewRegistry(),
		3,   // maxRetriableErrorCount
		nil, // availabilityMonitoring
		nil, // tokenProvider
		0,   // maxIdleConnsPerHost
	)
	require.NoError(t, err)

	backupS3, err := NewS3(
		s3Client,
		"bucket",
		"backups", // keyPrefix
		"",        // kekID
		nil,       // kek
		0,         // uploadBytesPerSecond
		metrics.NewEmptyRegistry(),
	)
	require.NoError(t, err)

	chunks, truncated, err := backupS3.ListChunks(
		newTestContext(),
		"a",  // idPrefix
		"a1", // afterChunkID
		2,    // limit
	)
	require.NoError(t, err)
	require.True(t, truncated)
	require.Equal(t, []ChunkObject{
		{
			ChunkID:      "a2",
			Size:         20,
			LastModified: time.Date(2026, 11, 2, 10, 0, 0, 0, time.UTC),
		},
		{
			ChunkID:      "a3",
			Size:         30,
			LastModified: time.Date(2026, 11, 3, 10, 0, 0, 0, time.UTC),
		},
	}, chunks)

	query := storage.lastQuery()
	require.Equal(t, "backups/chunks/a", query.Get("prefix"))
	require.Equal(t, "backups/chunks/a1", query.Get("start-after"))
	require.Equal(t, "2", query.Get("max-keys"))
}
