package nbs

import (
	"context"

	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/clients/nbs"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/common"
	dataplane_common "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/dataplane/common"
	"github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/types"
	task_errors "github.com/ydb-platform/nbs/cloud/tasks/errors"
	"github.com/ydb-platform/nbs/cloud/tasks/logging"
)

////////////////////////////////////////////////////////////////////////////////

const (
	maxChangedByteCountPerIteration = uint64((1 << 20) * 4096)
)

////////////////////////////////////////////////////////////////////////////////

type diskSource struct {
	client           nbs.Client
	session          nbs.Session
	diskID           string
	baseCheckpointID string
	checkpointID     string
	blockSize        uint32
	blocksInChunk    uint64
	blockCount       uint64
	chunkCount       uint32
	encryptionDesc   *types.EncryptionDesc

	maxChangedBlockCountPerIteration uint64
	duplicateChunkIndices            bool

	chunkIndices           common.ChannelWithInflightQueue
	duplicatedChunkIndices common.ChannelWithCancellation

	ignoreBaseDisk                 bool
	dontReadFromCheckpoint         bool
	useLowPriorityBlobStorageReads bool
}

func (s *diskSource) sendChunkIndex(
	ctx context.Context,
	chunkIndex uint32,
) error {

	_, err := s.chunkIndices.Send(ctx, chunkIndex)
	if err != nil {
		return err
	}

	if !s.duplicatedChunkIndices.Empty() {
		_, err = s.duplicatedChunkIndices.Send(ctx, chunkIndex)
		return err
	}

	return nil
}

func (s *diskSource) generateChunkIndicesDefault(
	ctx context.Context,
	milestoneChunkIndex uint32,
) error {

	for chunkIndex := milestoneChunkIndex; chunkIndex < s.chunkCount; chunkIndex++ {
		err := s.sendChunkIndex(ctx, chunkIndex)
		if err != nil {
			return err
		}
	}

	return nil
}

func (s *diskSource) generateChunkIndicesUsingGetChangedBlocks(
	ctx context.Context,
	milestoneChunkIndex uint32,
) error {

	totalBlockCount := s.blockCount

	blockIndex := uint64(milestoneChunkIndex) * s.blocksInChunk
	for blockIndex < totalBlockCount {
		blockCount := uint32(s.maxChangedBlockCountPerIteration)
		if uint64(blockCount) > totalBlockCount-blockIndex {
			blockCount = uint32(totalBlockCount - blockIndex)
		}

		blockMask, err := s.client.GetChangedBlocks(
			ctx,
			s.diskID,
			blockIndex,
			blockCount,
			s.baseCheckpointID,
			s.checkpointID,
			s.ignoreBaseDisk,
		)
		if err != nil {
			return err
		}

		chunkIndex := uint32(blockIndex / s.blocksInChunk)

		i := 0
		for i < len(blockMask) {
			// blocksInChunk should be multiple of 8.
			chunkEnd := i + int(s.blocksInChunk/8)

			for i < len(blockMask) && i < chunkEnd {
				if blockMask[i] != 0 {
					err := s.sendChunkIndex(ctx, chunkIndex)
					if err != nil {
						return err
					}

					i = chunkEnd
					break
				}

				i++
			}

			chunkIndex++
		}

		s.chunkIndices.UpdateMilestoneHint(chunkIndex)
		blockIndex += s.maxChangedBlockCountPerIteration
	}

	return nil
}

func (s *diskSource) ChunkIndices(
	ctx context.Context,
	milestone dataplane_common.Milestone,
	processedChunkIndices <-chan uint32,
	holeChunkIndices common.ChannelWithCancellation,
) (<-chan uint32, common.ChannelWithCancellation, <-chan error) {

	common.Assert(s.chunkIndices.Empty(), "should be called once")

	inflightLimit := cap(processedChunkIndices)

	s.chunkIndices = common.NewChannelWithInflightQueue(
		common.Milestone{
			Value:               milestone.ChunkIndex,
			ProcessedValueCount: milestone.TransferredChunkCount,
		},
		processedChunkIndices,
		holeChunkIndices,
		inflightLimit,
	)

	if s.duplicateChunkIndices {
		s.duplicatedChunkIndices = common.NewChannelWithCancellation(
			inflightLimit,
		)
	}

	errors := make(chan error, 1)

	go func() {
		defer close(errors)

		defer func() {
			if r := recover(); r != nil {
				errors <- task_errors.NewPanicError(r)
			}
		}()

		defer s.chunkIndices.Close()
		defer s.duplicatedChunkIndices.Close()

		err := s.generateChunkIndicesUsingGetChangedBlocks(
			ctx,
			milestone.ChunkIndex,
		)
		if err != nil && nbs.IsNotImplementedError(err) {
			logging.Info(
				ctx,
				"falling back to generateChunkIndicesDefault for disk %v: %v",
				s.diskID,
				err,
			)
			err = s.generateChunkIndicesDefault(ctx, milestone.ChunkIndex)
		}
		if err != nil {
			errors <- err
		}
	}()

	return s.chunkIndices.Channel(), s.duplicatedChunkIndices, errors
}

func (s *diskSource) Read(
	ctx context.Context,
	chunk *dataplane_common.Chunk,
) error {

	logging.Debug(ctx, "reading chunk %v", chunk.Index)

	startIndex := uint64(chunk.Index) * s.blocksInChunk
	// blockCount should be multiple of blocksInChunk.

	checkpointID := s.checkpointID
	if s.dontReadFromCheckpoint {
		// Use the flag to handle checkpoints without data.
		// Reading from an empty checkpoint retrieves the latest data.
		checkpointID = ""
	}

	if s.useLowPriorityBlobStorageReads {
		ctx = nbs.WithLowPriorityBlobStorageIO(ctx)
	}

	return s.session.Read(
		ctx,
		startIndex,
		uint32(s.blocksInChunk),
		checkpointID,
		chunk.Data,
		&chunk.Zero,
	)
}

func (s *diskSource) Milestone() dataplane_common.Milestone {
	common.Assert(!s.chunkIndices.Empty(), "should not be empty")

	milestone := s.chunkIndices.Milestone()
	return dataplane_common.Milestone{
		ChunkIndex:            milestone.Value,
		TransferredChunkCount: milestone.ProcessedValueCount,
	}
}

func (s *diskSource) ChunkCount(ctx context.Context) (uint32, error) {
	return s.chunkCount, nil
}

func (s *diskSource) EstimatedBytesToRead(ctx context.Context) (uint64, error) {
	diff, err := s.client.GetChangedBytes(
		ctx,
		s.diskID,
		s.baseCheckpointID,
		s.checkpointID,
		s.ignoreBaseDisk,
		s.blockCount*uint64(s.blockSize), // maxSizeBytes
	)
	if err != nil && nbs.IsNotImplementedError(err) {
		// Worst case estimate
		return s.blockCount * uint64(s.blockSize), nil
	}

	return diff, err
}

func (s *diskSource) Close(ctx context.Context) {
	s.session.Close(ctx)
}

////////////////////////////////////////////////////////////////////////////////

// |diskID| is used to compute changed blocks. The data is read from
// |proxyDiskID| if it is set, otherwise from |diskID| itself. The disk the data
// is read from is mounted locally if |mountLocally| is set: local mount moves
// the disk tablet to the NBS node serving the session, so it should be used for
// one-shot disks (e.g. proxy overlay disks) only, not for user disks.
//
// The source covers the first min(|maxSizeBytes|, disk size) bytes of the disk
// (rounded up to |chunkSize|), zero |maxSizeBytes| means the whole disk.
func NewDiskSource(
	ctx context.Context,
	client nbs.Client,
	diskID string,
	proxyDiskID string,
	mountLocally bool,
	baseCheckpointID string,
	checkpointID string,
	encryption *types.EncryptionDesc,
	chunkSize uint32,
	duplicateChunkIndices bool,
	ignoreBaseDisk bool,
	dontReadFromCheckpoint bool,
	maxSizeBytes uint64,
	useLowPriorityBlobStorageReads bool,
) (dataplane_common.Source, error) {

	dataDiskID := diskID
	if len(proxyDiskID) != 0 {
		dataDiskID = proxyDiskID
	}

	var session nbs.Session
	var err error
	if mountLocally {
		session, err = client.MountLocalRO(ctx, dataDiskID, encryption)
	} else {
		session, err = client.MountRO(ctx, dataDiskID, encryption)
	}

	if err != nil {
		return nil, err
	}

	blockSize := session.BlockSize()
	blockCount := session.BlockCount()

	err = validate(blockCount, chunkSize, blockSize)
	if err != nil {
		session.Close(ctx)
		return nil, err
	}

	blocksInChunk := uint64(chunkSize / blockSize)
	if blocksInChunk%8 != 0 {
		session.Close(ctx)

		return nil, task_errors.NewNonRetriableErrorf(
			"blocksInChunk should be multiple of 8, blocksInChunk=%v",
			blocksInChunk,
		)
	}

	if maxSizeBytes != 0 {
		// Rounded up to the chunk size: the source reads whole chunks (and the
		// target of a transfer is chunk aligned as well, see NewDiskTarget).
		// Clamped to the disk, so the result stays valid (see validate).
		maxChunkCount := common.DivideWithRoundingUp(
			maxSizeBytes,
			uint64(chunkSize),
		)
		maxBlockCount := maxChunkCount * blocksInChunk
		if maxBlockCount < blockCount {
			blockCount = maxBlockCount
		}
	}

	maxChangedBlockCountPerIteration :=
		maxChangedByteCountPerIteration / uint64(blockSize)

	if maxChangedBlockCountPerIteration%blocksInChunk != 0 {
		session.Close(ctx)

		return nil, task_errors.NewNonRetriableErrorf(
			"maxChangedBlockCountPerIteration should be multiple of blocksInChunk, maxChangedBlockCountPerIteration=%v, blocksInChunk=%v",
			maxChangedBlockCountPerIteration,
			blocksInChunk,
		)
	}

	chunkCount := uint32(blockCount / blocksInChunk)

	return &diskSource{
		client:           client,
		session:          session,
		diskID:           diskID,
		baseCheckpointID: baseCheckpointID,
		checkpointID:     checkpointID,
		blockSize:        blockSize,
		blocksInChunk:    blocksInChunk,
		blockCount:       blockCount,
		chunkCount:       chunkCount,
		encryptionDesc:   encryption,

		maxChangedBlockCountPerIteration: maxChangedBlockCountPerIteration,
		duplicateChunkIndices:            duplicateChunkIndices,

		ignoreBaseDisk:                 ignoreBaseDisk,
		dontReadFromCheckpoint:         dontReadFromCheckpoint,
		useLowPriorityBlobStorageReads: useLowPriorityBlobStorageReads,
	}, nil
}
