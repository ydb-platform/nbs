package admin

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/backup"
)

func TestBackupBucketReportWritesMissingAndExtraChunks(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "report")

	report, err := newBackupBucketReport(dir)
	require.NoError(t, err)

	report.Missing("chunk1")
	report.Missing("chunk2")
	report.Extra(backup.ChunkObject{
		ChunkID:      "chunk3",
		Size:         60,
		LastModified: time.Date(2026, 11, 27, 12, 0, 0, 0, time.UTC),
	})
	require.NoError(t, report.Close())

	missing, err := os.ReadFile(filepath.Join(dir, "missing_chunks.txt"))
	require.NoError(t, err)
	require.Equal(t, "chunk1\nchunk2\n", string(missing))

	extra, err := os.ReadFile(filepath.Join(dir, "extra_chunks.tsv"))
	require.NoError(t, err)
	require.Equal(t, "chunk3\t60\t2026-11-27T12:00:00Z\n", string(extra))
}

func TestBackupBucketReportFailsWhenTheDirectoryCannotBeCreated(t *testing.T) {
	file := filepath.Join(t.TempDir(), "file")
	require.NoError(t, os.WriteFile(file, nil, 0600))

	_, err := newBackupBucketReport(filepath.Join(file, "report"))
	require.Error(t, err)
}
