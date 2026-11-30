package admin

import (
	"bufio"
	"context"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"time"

	"github.com/spf13/cobra"

	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/auth"
	client_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/configs/client/config"
	server_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/configs/server/config"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/backup"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/scrub"
	snapshot_storage "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/storage"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/monitoring/metrics"
	"github.com/ydb-platform/nbs/cloud/tasks/persistence"
)

////////////////////////////////////////////////////////////////////////////////

const (
	missingChunksFileName = "missing_chunks.txt"
	extraChunksFileName   = "extra_chunks.tsv"
)

// Writes the chunks found by the follower bucket scrub to files: the IDs of
// the missing chunks, one per line, and the extra chunks as ID, size in bytes
// and modification time, tab separated.
type backupBucketReport struct {
	missingFile *os.File
	missing     *bufio.Writer
	extraFile   *os.File
	extra       *bufio.Writer
	err         error
}

func newBackupBucketReport(dir string) (*backupBucketReport, error) {
	err := os.MkdirAll(dir, 0755)
	if err != nil {
		return nil, err
	}

	missingFile, err := os.Create(filepath.Join(dir, missingChunksFileName))
	if err != nil {
		return nil, err
	}

	extraFile, err := os.Create(filepath.Join(dir, extraChunksFileName))
	if err != nil {
		_ = missingFile.Close()
		return nil, err
	}

	return &backupBucketReport{
		missingFile: missingFile,
		missing:     bufio.NewWriter(missingFile),
		extraFile:   extraFile,
		extra:       bufio.NewWriter(extraFile),
	}, nil
}

func (r *backupBucketReport) keepError(err error) {
	if r.err == nil {
		r.err = err
	}
}

func (r *backupBucketReport) Missing(chunkID string) {
	_, err := fmt.Fprintln(r.missing, chunkID)
	r.keepError(err)
}

func (r *backupBucketReport) Extra(chunk backup.ChunkObject) {
	_, err := fmt.Fprintf(
		r.extra,
		"%v\t%v\t%v\n",
		chunk.ChunkID,
		chunk.Size,
		chunk.LastModified.UTC().Format(time.RFC3339),
	)
	r.keepError(err)
}

// Returns the first error of the writes, if any.
func (r *backupBucketReport) Close() error {
	r.keepError(r.missing.Flush())
	r.keepError(r.missingFile.Close())
	r.keepError(r.extra.Flush())
	r.keepError(r.extraFile.Close())
	return r.err
}

////////////////////////////////////////////////////////////////////////////////

func newScrubBackupS3(
	ctx context.Context,
	serverConfig *server_config.ServerConfig,
) (*backup.S3, error) {

	config := serverConfig.GetSnapshotStorageBackupConfig()
	if config == nil || config.GetS3Config() == nil {
		return nil, fmt.Errorf("backup S3 config is missing")
	}

	if len(config.GetS3Bucket()) == 0 {
		return nil, fmt.Errorf("backup S3 bucket is missing")
	}

	var creds auth.Credentials
	if config.GetS3Config().GetUseIamToken() {
		var err error
		creds, err = auth.NewCredentials(ctx, serverConfig.GetAuthConfig())
		if err != nil {
			return nil, err
		}
	}

	s3, err := persistence.NewS3ClientFromConfig(
		config.GetS3Config(),
		metrics.NewEmptyRegistry(),
		nil, // availabilityMonitoring
		creds,
	)
	if err != nil {
		return nil, err
	}

	// The scrub lists the bucket and never reads the objects, so the KEK is
	// not needed.
	return backup.NewS3(
		s3,
		config.GetS3Bucket(),
		config.GetS3KeyPrefix(),
		"",  // kekID
		nil, // kek
		0,   // uploadBytesPerSecond
		metrics.NewEmptyRegistry(),
	)
}

// The storage reads the tables of the snapshot database only: it gets no S3
// client.
func newScrubSnapshotStorage(
	ctx context.Context,
	serverConfig *server_config.ServerConfig,
) (snapshot_storage.Storage, *persistence.YDBClient, error) {

	config := serverConfig.GetDataplaneConfig().GetSnapshotConfig()
	if config == nil || config.GetPersistenceConfig() == nil {
		return nil, nil, fmt.Errorf(
			"dataplane snapshot config is missing in the server config file",
		)
	}

	creds, err := auth.NewCredentials(ctx, serverConfig.GetAuthConfig())
	if err != nil {
		return nil, nil, err
	}

	db, err := persistence.NewYDBClient(
		ctx,
		config.GetPersistenceConfig(),
		metrics.NewEmptyRegistry(),
		persistence.WithCredentials(creds),
	)
	if err != nil {
		return nil, nil, err
	}

	storage, err := snapshot_storage.NewStorage(
		config,
		metrics.NewEmptyRegistry(),
		db,
		nil,  // s3
		true, // backupEnabled
	)
	if err != nil {
		_ = db.Close(ctx)
		return nil, nil, err
	}

	return storage, db, nil
}

////////////////////////////////////////////////////////////////////////////////

type scrubBackupBucket struct {
	clientConfig *client_config.ClientConfig
	serverConfig *server_config.ServerConfig
	outputDir    string
	minAge       time.Duration
	parallelism  int
	idPrefix     string
}

func (c *scrubBackupBucket) run() error {
	if c.parallelism <= 0 {
		return fmt.Errorf("--parallelism must be positive")
	}
	if c.minAge < 0 {
		return fmt.Errorf("--min-age must not be negative")
	}

	ctx := newContext(c.clientConfig)

	backupS3, err := newScrubBackupS3(ctx, c.serverConfig)
	if err != nil {
		return err
	}

	storage, db, err := newScrubSnapshotStorage(ctx, c.serverConfig)
	if err != nil {
		return err
	}
	defer db.Close(ctx)

	report, err := newBackupBucketReport(c.outputDir)
	if err != nil {
		return err
	}

	idPrefixes := scrub.ChunkIDPrefixes()
	if len(c.idPrefix) != 0 {
		idPrefixes = []string{c.idPrefix}
	}

	stats, err := scrub.ScrubBackupBucket(
		ctx,
		backupS3,
		storage,
		idPrefixes,
		c.parallelism,
		c.minAge,
		time.Now(),
		report,
		func(idPrefix string, stats scrub.BackupBucketStats) {
			// A run takes hours: if it fails later, the finished prefixes
			// are not lost and only the rest is run again with --id-prefix.
			fmt.Fprintf(os.Stderr, "prefix %q done: %+v\n", idPrefix, stats)
		},
	)
	closeErr := report.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}

	fmt.Printf(
		"ok:                 %v chunks, %v bytes\n"+
			"missing:            %v chunks, IDs in %v\n"+
			"pending copy:       %v chunks\n"+
			"awaiting deletion:  %v chunks, %v bytes\n"+
			"extra:              %v chunks, %v bytes, listed in %v\n"+
			"too young to judge: %v chunks, %v bytes\n",
		stats.OK, stats.OKBytes,
		stats.Missing, filepath.Join(c.outputDir, missingChunksFileName),
		stats.Pending,
		stats.AwaitingDeletion, stats.AwaitingDeletionBytes,
		stats.Extra, stats.ExtraBytes,
		filepath.Join(c.outputDir, extraChunksFileName),
		stats.Young, stats.YoungBytes,
	)
	return nil
}

func newScrubBackupBucketCmd(
	clientConfig *client_config.ClientConfig,
	serverConfig *server_config.ServerConfig,
) *cobra.Command {

	c := &scrubBackupBucket{
		clientConfig: clientConfig,
		serverConfig: serverConfig,
	}

	cmd := &cobra.Command{
		Use:   "backup-bucket",
		Short: "Compare the follower bucket with the follower chunks table",
		Long: "Lists the chunks of the follower bucket and reads the follower " +
			"chunks table, both in chunk ID order, and reports the chunks " +
			"marked as copied that are absent from the bucket and the " +
			"objects of the bucket that are neither in the table nor queued " +
			"for deletion. Reads only: nothing is deleted or fixed.",
		RunE: func(cmd *cobra.Command, args []string) error {
			return c.run()
		},
	}

	cmd.Flags().StringVar(
		&c.outputDir,
		"output-dir",
		"",
		"Directory for the lists of missing and extra chunks; required",
	)
	if err := cmd.MarkFlagRequired("output-dir"); err != nil {
		log.Fatalf("Error setting flag output-dir as required: %v", err)
	}

	cmd.Flags().DurationVar(
		&c.minAge,
		"min-age",
		24*time.Hour,
		"Objects younger than this are not reported as extra",
	)
	cmd.Flags().IntVar(
		&c.parallelism,
		"parallelism",
		4,
		"Number of chunk ID prefixes compared at the same time",
	)
	cmd.Flags().StringVar(
		&c.idPrefix,
		"id-prefix",
		"",
		"Compare only the chunks whose IDs start with this prefix; "+
			"by default all chunks are compared",
	)

	return cmd
}

////////////////////////////////////////////////////////////////////////////////

func newScrubCmd(
	clientConfig *client_config.ClientConfig,
	serverConfig *server_config.ServerConfig,
) *cobra.Command {

	cmd := &cobra.Command{
		Use:   "scrub",
		Short: "Compare the storage with the database; reads only",
	}

	cmd.AddCommand(
		newScrubBackupBucketCmd(clientConfig, serverConfig),
	)

	return cmd
}
