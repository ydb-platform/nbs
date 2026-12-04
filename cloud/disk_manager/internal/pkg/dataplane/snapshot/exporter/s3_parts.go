package exporter

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/semaphore"

	common "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/common"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/snapshot/storage"
	task_errors "github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/logging"
	"github.com/ydb-platform/nbs/cloud/tasks/persistence"
)

type s3PartBuffer struct {
	data []byte
}

type s3PartUpload struct {
	buffer   *s3PartBuffer
	part     S3ManifestPart
	started  time.Time
	ready    time.Time
	finished time.Time
}

type s3ReadSource struct {
	Source
	slots      *semaphore.Weighted
	progress   *s3ExportProgress
	maxRetries int
}

func newS3ReadSource(
	source Source,
	readWorkerCount int,
	progress *s3ExportProgress,
	maxRetries int,
) Source {

	reader := &s3ReadSource{
		Source:     source,
		slots:      semaphore.NewWeighted(int64(readWorkerCount)),
		progress:   progress,
		maxRetries: maxRetries,
	}

	if rangeReader, ok := source.(storage.ChunkMapRangeReader); ok {
		return &s3RangeReadSource{
			s3ReadSource:        reader,
			ChunkMapRangeReader: rangeReader,
		}
	}

	return reader
}

// Preserve the optional range capability through the shared read limiter.
type s3RangeReadSource struct {
	*s3ReadSource
	storage.ChunkMapRangeReader
}

func (s *s3ReadSource) ReadChunk(
	ctx context.Context,
	chunk *common.Chunk,
) error {

	waitStarted := time.Now()
	s.progress.metrics.addActive(s3StageReadWait, 1)
	err := s.slots.Acquire(ctx, 1)
	s.progress.metrics.addActive(s3StageReadWait, -1)
	s.progress.metrics.recordStage(ctx, s3StageReadWait, waitStarted, err)
	if err != nil {
		return err
	}
	defer s.slots.Release(1)

	s.progress.startRead()
	defer s.progress.finishRead()
	started := time.Now()
	err = retryS3Call(ctx, s.maxRetries, func() error {
		return s.Source.ReadChunk(ctx, chunk)
	})
	s.progress.metrics.recordStage(ctx, s3StageRead, started, err)
	return err
}

func readS3Part(
	ctx context.Context,
	source Source,
	meta storage.SnapshotMeta,
	manifest *S3Manifest,
	options S3ExportOptions,
	number uint32,
	buffer *s3PartBuffer,
	progress *s3ExportProgress,
) (s3PartUpload, error) {

	if err := ctx.Err(); err != nil {
		return s3PartUpload{}, err
	}

	start, end, err := partitionChunkRange(
		meta.ChunkCount,
		number,
		manifest.PartCount,
	)
	if err != nil {
		return s3PartUpload{}, err
	}

	length, err := partitionSize(meta.Size, start, end)
	if err != nil {
		return s3PartUpload{}, err
	}

	if length > options.PartSize {
		return s3PartUpload{}, fmt.Errorf(
			"part length %v exceeds %v",
			length,
			options.PartSize,
		)
	}

	started := time.Now()
	progress.startPart(uint64(number))
	defer progress.finishPart()
	if uint64(cap(buffer.data)) < length {
		buffer.data = make([]byte, int(length))
	} else {
		buffer.data = buffer.data[:int(length)]
	}

	err = readS3PartChunks(
		ctx,
		source,
		manifest.SnapshotID,
		meta,
		start,
		end,
		buffer.data,
		options.ReadWorkerCount,
		progress,
		options.MaxRetries,
	)
	if err == nil {
		err = retryS3Call(ctx, options.MaxRetries, func() error {
			return checkS3ExportSource(ctx, source, manifest.SnapshotID, meta)
		})
	} else if ctx.Err() == nil {
		// Deletion of the snapshot data can fail a read before a check
		// notices that the snapshot is deleted. Report the deletion then, so
		// the cause does not depend on which of them comes first.
		checkErr := checkS3ExportSource(ctx, source, manifest.SnapshotID, meta)
		if isS3ExportSourceGone(checkErr) {
			err = checkErr
		}
	}

	progress.metrics.recordStage(ctx, s3StageAssemble, started, err)
	if err != nil {
		return s3PartUpload{}, err
	}

	return s3PartUpload{
		buffer: buffer,
		part: S3ManifestPart{
			Number: number,
			Key:    s3PartKey(number, options.Compression),
			Offset: uint64(start) * chunkSize,
			Length: length,
		},
		started: started,
		ready:   time.Now(),
	}, nil
}

// The snapshot can be deleted during the export, and then created again with
// the same ID. Its data is deleted only after it stops being ready, so a part
// read before this check passes is intact.
func checkS3ExportSource(
	ctx context.Context,
	source Source,
	snapshotID string,
	meta storage.SnapshotMeta,
) error {

	checked, err := source.CheckSnapshotReady(ctx, snapshotID)
	if err != nil {
		return err
	}

	if !checked.CreatingAt.Equal(meta.CreatingAt) {
		return task_errors.NewNonRetriableError(errS3ExportSourceRecreated)
	}

	return nil
}

var errS3ExportSourceRecreated = task_errors.New(
	"source snapshot was created again during export",
)

// Reports whether a source check failed because the snapshot is deleted or
// was created again, not because the check itself failed.
func isS3ExportSourceGone(err error) bool {
	var notReady *storage.SnapshotNotReadyError
	return task_errors.As(err, &notReady) ||
		task_errors.Is(err, errS3ExportSourceRecreated)
}

// Workers decode and verify full chunks directly in disjoint part slices.
// All workers are joined before returning so the buffer can be uploaded or
// returned to the pool without racing a canceled read.
func readS3PartChunks(
	ctx context.Context,
	source Source,
	snapshotID string,
	meta storage.SnapshotMeta,
	start uint32,
	end uint32,
	data []byte,
	readWorkerCount int,
	progress *s3ExportProgress,
	maxRetries int,
) error {

	var entries []storage.ChunkMapEntry
	var hasEntry []bool
	err := retryS3Call(ctx, maxRetries, func() error {
		var err error
		entries, hasEntry, err = readStreamChunkMap(
			ctx, source, snapshotID, start, end, meta.ChunkCount,
		)
		return err
	})
	if err != nil {
		return err
	}

	workerCount := readWorkerCount
	if uint64(workerCount) > uint64(end-start) {
		workerCount = int(end - start)
	}

	jobs := make(chan storage.ChunkMapEntry)
	group, groupCtx := errgroup.WithContext(ctx)
	group.Go(
		func() error {
			defer close(jobs)
			for index := start; index < end; index++ {
				if err := groupCtx.Err(); err != nil {
					return err
				}

				localIndex := index - start
				if hasEntry[localIndex] && entries[localIndex].ChunkID != "" {
					select {
					case jobs <- entries[localIndex]:
					case <-groupCtx.Done():
						return groupCtx.Err()
					}

					continue
				}

				// A reused part can contain data from a previous upload. Clear
				// both explicit zero chunks and gaps in the chunk map.
				offset := int(localIndex) * chunkSize
				limit := offset + chunkSize
				if limit > len(data) {
					limit = len(data)
				}

				clear(data[offset:limit])
				progress.addRead(uint64(limit - offset))
			}

			return nil
		},
	)
	for i := 0; i < workerCount; i++ {
		group.Go(
			func() error {
				for entry := range jobs {
					if err := groupCtx.Err(); err != nil {
						return err
					}

					offset := int(entry.ChunkIndex-start) * chunkSize
					limit := offset + chunkSize
					if limit > len(data) {
						limit = len(data)
					}

					chunkData := data[offset:limit:limit]
					partial := len(chunkData) != chunkSize
					if partial {
						// The checksum covers the whole stored chunk, including
						// bytes beyond the logical end of the snapshot.
						chunkData = make([]byte, chunkSize)
					}

					chunk := common.Chunk{
						ID:         entry.ChunkID,
						Index:      entry.ChunkIndex,
						StoredInS3: entry.StoredInS3,
						Data:       chunkData,
					}

					if err := source.ReadChunk(groupCtx, &chunk); err != nil {
						return err
					}

					if partial {
						copy(data[offset:limit], chunkData[:limit-offset])
					}

					progress.addRead(uint64(limit - offset))
				}

				return nil
			},
		)
	}

	if err := group.Wait(); err != nil {
		return err
	}

	return ctx.Err()
}

func exportS3Parts(
	ctx context.Context,
	source Source,
	destination S3Destination,
	meta storage.SnapshotMeta,
	options S3ExportOptions,
	prefix string,
	manifest *S3Manifest,
	state *S3ExportState,
	partCheckpoint S3ExportCheckpoint,
	progress *s3ExportProgress,
	started time.Time,
	saveState func(context.Context, []S3ManifestPart) error,
) error {

	if state.UploadedPartCount == manifest.PartCount {
		return ctx.Err()
	}

	payloadSize := options.PartSize
	if meta.Size < payloadSize {
		payloadSize = meta.Size
	}

	uri := "s3://" + options.Bucket + "/" + prefix
	workerCount := options.UploadWorkerCount
	if uint64(workerCount) > uint64(manifest.PartCount) {
		workerCount = int(manifest.PartCount)
	}

	// Assemblers and upload workers share this bounded pool. A buffer is
	// returned only after its readers or synchronous upload and retries end.
	buffers := make(chan *s3PartBuffer, workerCount+1)
	for i := 0; i < cap(buffers); i++ {
		buffers <- &s3PartBuffer{data: make([]byte, 0, int(payloadSize))}
	}

	jobs := make(chan s3PartUpload)
	completed := make(chan s3PartUpload)
	copyCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	group, groupCtx := errgroup.WithContext(copyCtx)
	source = newS3ReadSource(
		source,
		options.ReadWorkerCount,
		progress,
		options.MaxRetries,
	)
	group.Go(
		func() error {
			defer close(jobs)
			var readers sync.WaitGroup
			// Keep the producer alive while it adds and joins assemblers.
			// No assembler can send a ready part after jobs is closed.
			defer readers.Wait()
			iterator := s3PartIterator{checkpoint: partCheckpoint}
			uploaded, err := iterator.next(groupCtx)
			if err != nil {
				return err
			}
			for number := uint64(1); number <= uint64(manifest.PartCount); number++ {
				if uploaded != nil && uploaded.Number == uint32(number) {
					uploaded, err = iterator.next(groupCtx)
					if err != nil {
						return err
					}
					continue
				}
				progress.setStage("waiting for buffer")
				var buffer *s3PartBuffer
				waitStarted := time.Now()
				progress.metrics.addActive(s3StageBufferWait, 1)
				select {
				case buffer = <-buffers:
				case <-groupCtx.Done():
					progress.metrics.addActive(s3StageBufferWait, -1)
					progress.metrics.recordStage(
						groupCtx, s3StageBufferWait, waitStarted, groupCtx.Err(),
					)
					return fmt.Errorf(
						"backup %v stopped before part %v/%v: %w",
						uri,
						number,
						manifest.PartCount,
						groupCtx.Err(),
					)
				}

				progress.metrics.addActive(s3StageBufferWait, -1)
				progress.metrics.recordStage(
					groupCtx, s3StageBufferWait, waitStarted, nil,
				)

				partNumber := uint32(number)
				readers.Add(1)
				group.Go(
					func() error {
						defer readers.Done()
						part, err := readS3Part(
							groupCtx,
							source,
							meta,
							manifest,
							options,
							partNumber,
							buffer,
							progress,
						)
						if err != nil {
							buffers <- buffer
							return fmt.Errorf(
								"backup %v reading part %v/%v: %w",
								uri,
								partNumber,
								manifest.PartCount,
								err,
							)
						}

						progress.addReadyPart()
						select {
						case jobs <- part:
							return nil
						case <-groupCtx.Done():
							progress.removeReadyPart()
							progress.metrics.recordStage(
								groupCtx, s3StageUploadWait, part.ready, groupCtx.Err(),
							)
							buffers <- buffer
							return fmt.Errorf(
								"backup %v stopped before uploading part %v/%v: %w",
								uri,
								partNumber,
								manifest.PartCount,
								groupCtx.Err(),
							)
						}
					},
				)
			}

			progress.setStage("waiting for uploads")
			return nil
		},
	)

	for i := 0; i < workerCount; i++ {
		group.Go(
			func() error {
				var encoder *s3PartEncoder
				for {
					var part s3PartUpload
					select {
					case <-groupCtx.Done():
						return fmt.Errorf(
							"backup %v upload worker stopped: %w",
							uri,
							groupCtx.Err(),
						)
					case job, ok := <-jobs:
						if !ok {
							return nil
						}

						part = job
					}

					progress.removeReadyPart()
					progress.metrics.recordStage(
						groupCtx, s3StageUploadWait, part.ready, nil,
					)
					if err := groupCtx.Err(); err != nil {
						buffers <- part.buffer
						return fmt.Errorf(
							"backup %v upload worker stopped: %w",
							uri,
							err,
						)
					}

					payload := part.buffer.data
					if options.Compression == "lz4" {
						started := time.Now()
						progress.startCompression()
						var err error
						if encoder == nil {
							encoder, err = newS3PartEncoder(payloadSize)
						}

						if err == nil {
							payload, err = encoder.encode(groupCtx, payload)
						}

						progress.finishCompression()
						progress.metrics.recordStage(
							groupCtx, s3StageCompress, started, err,
						)
						if err != nil {
							buffers <- part.buffer
							return fmt.Errorf(
								"backup %v compressing part %v/%v: %w",
								uri,
								part.part.Number,
								manifest.PartCount,
								err,
							)
						}
					}

					part.part.StoredLength = uint64(len(payload))
					sum := sha256.Sum256(payload)
					part.part.SHA256 = hex.EncodeToString(sum[:])
					progress.startUpload()
					uploadStarted := time.Now()
					err := destination.PutObjectWithOptions(
						groupCtx,
						options.Bucket,
						prefix+part.part.Key,
						persistence.S3Object{Data: payload},
						persistence.S3PutObjectOptions{
							ContentType:   "application/octet-stream",
							ContentMD5:    true,
							ContentSHA256: part.part.SHA256,
						},
					)
					progress.finishUpload()
					progress.metrics.recordStage(
						groupCtx, s3StageUpload, uploadStarted, err,
					)
					part.finished = time.Now()
					buffers <- part.buffer
					part.buffer = nil
					if err != nil {
						return fmt.Errorf(
							"backup %v uploading part %v/%v: %w",
							uri,
							part.part.Number,
							manifest.PartCount,
							err,
						)
					}

					progress.addCompleted(
						part.part.Length,
						part.part.StoredLength,
					)
					// The collector drains until all workers have joined, including
					// successful PUTs that finish concurrently with cancellation.
					completed <- part
				}
			},
		)
	}

	done := make(chan error, 1)
	go func() {
		err := group.Wait()
		close(completed)
		done <- err
	}()

	uploaded := state.UploadedBytes
	stored := state.StoredBytes

	initialStored := stored
	checkpointPartCount := options.CheckpointPartCount
	if checkpointPartCount <= 0 {
		checkpointPartCount = 1
	}
	completedCount := state.UploadedPartCount
	var pending []S3ManifestPart
	var saveError error
	flush := func() {
		if saveError != nil || len(pending) == 0 {
			return
		}
		oldCount := state.UploadedPartCount
		oldBytes := state.UploadedBytes
		oldStored := state.StoredBytes
		for _, part := range pending {
			state.UploadedPartCount++
			state.UploadedBytes += part.Length
			state.StoredBytes += part.StoredLength
		}
		if err := saveState(ctx, pending); err != nil {
			state.UploadedPartCount = oldCount
			state.UploadedBytes = oldBytes
			state.StoredBytes = oldStored
			saveError = err
			cancel()
		}
		pending = nil
	}
	checkpointInterval := options.CheckpointInterval
	if checkpointInterval == 0 {
		checkpointInterval = time.Second
	}
	ticker := time.NewTicker(checkpointInterval)
	defer ticker.Stop()
	for completed != nil {
		select {
		case part, ok := <-completed:
			if !ok {
				completed = nil
				flush()
				continue
			}
			if saveError == nil {
				pending = append(pending, part.part)
				if len(pending) >= checkpointPartCount {
					flush()
				}
			}
			uploaded += part.part.Length
			stored += part.part.StoredLength
			completedCount++
			now := time.Now()
			logging.Info(ctx,
				"backup %v: completed %v/%v logical bytes, stored %v bytes, "+
					"completed parts %v/%v, last part %v, "+
					"stored speed %.2f MiB/s, average %.2f MiB/s, ratio %.3f",
				uri, uploaded, meta.Size, stored, completedCount,
				manifest.PartCount, part.part.Number,
				copySpeedMiBPerSecond(
					part.part.StoredLength, part.finished.Sub(part.started),
				),
				copySpeedMiBPerSecond(stored-initialStored, now.Sub(started)),
				s3CompressionRatio(uploaded, stored),
			)
		case <-ticker.C:
			flush()
		}
	}

	err := <-done
	if saveError != nil {
		return saveError
	}

	return err
}
