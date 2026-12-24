#pragma once

#include "model/blob_compression_metadata.h"
#include "part_counters_wrapper.h"

#include <cloud/blockstore/libs/common/block_range.h>
#include <cloud/blockstore/libs/storage/core/public.h>

#include <cloud/storage/core/libs/common/error.h>
#include <cloud/storage/core/libs/common/sglist.h>
#include <cloud/storage/core/libs/compression/blob_compression.h>
#include <cloud/storage/core/libs/tablet/model/partial_blob_id.h>

#include <contrib/ydb/core/base/blobstorage.h>
#include <contrib/ydb/library/actors/util/rope.h>

#include <library/cpp/blockcodecs/codecs.h>

#include <util/generic/hash.h>
#include <util/generic/strbuf.h>
#include <util/generic/string.h>
#include <util/generic/vector.h>

#include <memory>
#include <optional>
#include <span>
#include <utility>

namespace NCloud::NBlockStore::NStorage {

////////////////////////////////////////////////////////////////////////////////

using TPartialBlobId2CompressionMetadataMap =
    THashMap<TPartialBlobId, TBlobCompressionMetadata, TPartialBlobIdHash>;
using TBlobId2CompressionMetadataMap =
    THashMap<NKikimr::TLogoBlobID, TBlobCompressionMetadata>;

////////////////////////////////////////////////////////////////////////////////

/**
 * Checks whether the reader knows the blob's compression status.
 *
 * @param verify - Require a metadata entry for the blob.
 * @param readerTabletId - ID of the tablet reading the blob.
 * @param blobId - ID of the blob to read.
 * @param metadataKnown - True if the entry contains compression metadata or
 *  an explicit marker for an uncompressed blob.
 *
 * @return - @c E_REJECTED if verification is enabled and the entry is
 *  missing, or success otherwise.
 */
NProto::TError ValidateBlobCompressionMetadataPresence(
    bool verify,
    ui64 readerTabletId,
    const NKikimr::TLogoBlobID& blobId,
    bool metadataKnown);

/**
 * Checks the codec and chunk layout against the compressed blob size in bytes
 * and the exact number of blocks in the original payload.
 *
 * @param blockSize - Size of one uncompressed block in bytes.
 * @param compression - Metadata describing the compressed blob.
 * @param blobSize - Total compressed blob size in bytes.
 * @param expectedBlockCount - Exact number of blocks in the original payload.
 *
 * @return - Success if the metadata matches the payload, or an error.
 */
[[nodiscard]] NProto::TError ValidateCompressionMetadata(
    ui32 blockSize,
    const NProto::TBlobCompressionInfo& compression,
    ui32 blobSize,
    ui32 expectedBlockCount);

struct TValidatedBlobRead
{
    ui32 BlockSize;
    TBlobChunkLayout Layout;
    /** Coalesced ranges of the requested bytes in the uncompressed blob. */
    TVector<TBlobRange> BlobRanges;
    /** One entry per query, in stored byte order. */
    TVector<TStoredRead> StoredReads;
};

/**
 * Validates the codec, chunk layout and block offsets, then plans the stored
 * byte ranges needed to read the requested blocks.
 *
 * @param blockSize - Block size used for compression.
 * @param compression - Metadata describing the compressed blob.
 * @param blobSize - Total compressed blob size in bytes.
 * @param blockOffsets - Requested block positions, sorted in strictly
 *  increasing order.
 * @param maxGapBlocks - Maximum gap between stored ranges in units of
 *  blockSize bytes.
 *
 * @return - Validated layout, coalesced ranges and planned reads, or an error.
 */
[[nodiscard]] TResultOrError<TValidatedBlobRead> ValidateAndPlanBlobRead(
    ui32 blockSize,
    const NProto::TBlobCompressionInfo& compression,
    ui32 blobSize,
    std::span<const ui16> blockOffsets,
    ui32 maxGapBlocks);

struct TCompressedBlob
{
    /** Stored chunks concatenated in their original order. */
    TString Content;

    /** Codec and layout of the stored and uncompressed chunks. */
    NProto::TBlobCompressionInfo Info;

    /** Optional checksums of the uncompressed blocks in blob order. */
    TVector<ui32> BlockChecksums;
};

struct TReadPlan
{
    /** Queries after deduplication and coalescing. */
    TVector<NKikimr::TEvBlobStorage::TEvGet::TQuery> Queries;

    /**
     * Closed ranges of requested block offsets depending on each query.
     * Ranges are sorted and disjoint; unrequested offsets may lie within them.
     */
    TVector<TBlockRange32> QueryBlockRanges;
};

/**
 * Restores requested blocks using the blob's codec and chunk size. Each
 * requested chunk is decoded once, even if several blocks refer to it.
 * Returns an error for invalid inputs or decoding failures.
 * Output buffers may already have been written and checksums appended when a
 * failure occurs.
 *
 * @param blockSize - Block size used for compression.
 * @param compressedData - Exact bytes selected by PlanReadBlob for these
 *  block offsets, concatenated in query order. Compressed chunks are included
 *  in full; raw chunks contribute only the requested block bytes. Unrequested
 *  raw prefixes, suffixes and gaps must be omitted. Compressed chunks may span
 *  rope segments and are copied into a reusable buffer when needed for
 * decoding.
 * @param compression - Metadata describing the compressed blob.
 * @param blobSize - Total compressed blob size, including unread chunks.
 * @param blockOffsets - Block positions within the original blob, sorted
 *  in strictly increasing order (no duplicates). Every offset must refer
 *  to an existing block.
 * @param outputBuffers - One buffer of exactly blockSize bytes
 *  per requested block, in blockOffsets order.
 *  Buffers must be non-null, writable and must not overlap input.
 * @param blockChecksums - Optional output; appends one checksum per block
 *  in blockOffsets order.
 *
 * @return - Success, E_ARGUMENT for invalid settings, metadata, offsets or
 *  output buffers, or E_REJECTED for invalid compressed data or decoding
 *  failures. Codec lookup failures return E_FAIL.
 */
[[nodiscard]] NProto::TError DecompressBlob(
    ui32 blockSize,
    const TRope& compressedData,
    const NProto::TBlobCompressionInfo& compression,
    ui32 blobSize,
    std::span<const ui16> blockOffsets,
    std::span<const TBlockDataRef> outputBuffers,
    TVector<ui32>* blockChecksums);

/**
 * Plans stored byte ranges for the requested blocks using the blob's chunk
 * metadata. Compressed chunks are read in full and deduplicated. Raw chunks
 * contribute only the requested block bytes, with gaps omitted. Adjacent
 * stored byte ranges are coalesced. A raw chunk can require several queries,
 * and queries may start or end inside a raw chunk.
 * Returns E_ARGUMENT for invalid chunk metadata, unsupported or unavailable
 * codecs, offsets outside the uncompressed blob or read ranges extending beyond
 * the compressed blob. Codec lookup failures return E_FAIL.
 *
 * @param blockSize - Block size used for compression.
 * @param blobId - ID of the compressed blob to read.
 * @param compression - Metadata describing the compressed blob.
 * @param blockOffsets - Block positions within the original blob, sorted
 *  in strictly increasing order (no duplicates).
 *
 * @return - A read plan or an error. Queries are for blobId, sorted by byte
 *  offset (Shift), and cover disjoint stored byte ranges. Concatenate exactly
 *  each query's Shift/Size bytes in query order for DecompressBlob.
 *  An empty block list returns an empty query vector without validating the
 *  blob ID or metadata.
 */
[[nodiscard]] TResultOrError<TReadPlan> PlanReadBlob(
    ui32 blockSize,
    const NKikimr::TLogoBlobID& blobId,
    const NProto::TBlobCompressionInfo& compression,
    std::span<const ui16> blockOffsets);

/**
 * Builds one query per stored read and records which blocks depend on each
 * query for repair mode.
 *
 * @param read - Result of ValidateAndPlanBlobRead for the same blob.
 * @param blobId - ID of the compressed blob to read.
 *
 * @return - Queries in stored byte order and the range from the first to
 *  the last requested block covered by each query.
 */
[[nodiscard]] TReadPlan MakeReadBlobQueries(
    const TValidatedBlobRead& read,
    const NKikimr::TLogoBlobID& blobId);

/**
 * Restores the requested blocks from the planned reads.
 *
 * @param read - Validated layout, requested ranges and matching stored reads.
 *  In repair mode, include only successful reads and their ranges.
 * @param data - Responses for read.StoredReads concatenated in query order,
 *  including any gaps within each read.
 * @param outputBuffers - One writable buffer of exactly read.BlockSize bytes
 *  per requested block, in read.BlobRanges order.
 * @param blockChecksums - If non-null, appends one checksum per block in
 *  output buffer order.
 *
 * @return - Success, E_ARGUMENT for invalid output buffers or E_REJECTED
 *  for decoding failures. Output buffers and blockChecksums may already
 *  have been modified on failure.
 */
[[nodiscard]] NProto::TError DecompressBlob(
    const TValidatedBlobRead& read,
    const TRope& data,
    std::span<const TBlockDataRef> outputBuffers,
    TVector<ui32>* blockChecksums);

////////////////////////////////////////////////////////////////////////////////

/** Compresses write payloads according to the configured storage policy. */
class TBlobCompressor
{
private:
    struct TChannel
    {
        bool IsSsd;
        NKikimr::TBlobStorageGroupType GroupType;
    };

    const TBlobCompressionConfig CompressionConfig;
    const TVector<TChannel> Channels;
    const TThreadSafePartCountersPtr PartCounters;

    TBlobCompressor(
        TBlobCompressionConfig compressionConfig,
        TVector<TChannel> channels,
        TThreadSafePartCountersPtr partCounters);

public:
    /**
     * Compresses independently decodable chunks using the configured codec
     * and chunk size. Non-shrinking chunks stay raw. Compression stops before
     * accepting a chunk would make a huge blob non-huge; remaining chunks stay
     * raw. Returns the result before checking total savings and huge slots.
     *
     * @param blobPayload - Nonempty list of blocks in blob order, each exactly
     *  BlockSize bytes. Null data represents a zero block.
     * @param isSsd - Selects the SSD or HDD huge blob threshold.
     * @param groupType - Erasure scheme of the destination pool.
     * @param crcMode - CRC mode used for the encoded blob parts.
     * @param calculateChecksums - Include checksums of the copied
     *  uncompressed blocks in blob order.
     *
     * @return - Concatenated chunks and metadata, E_ARGUMENT for invalid inputs
     *  or E_FAIL for codec failures.
     */
    [[nodiscard]] TResultOrError<TCompressedBlob> CompressBlob(
        std::span<const TBlockDataRef> blobPayload,
        bool isSsd,
        const NKikimr::TBlobStorageGroupType& groupType,
        NKikimr::TErasureType::ECrcMode crcMode,
        bool calculateChecksums) const;

    /**
     * Validates the codec, normalizes chunk and slot sizes, and resolves
     * the erasure scheme and media kind for every channel.
     *
     * @param codec - Codec used to compress write payloads.
     * @param storageConfig - Compression policy and pool mappings.
     * @param partitionConfig - Partition block size and channel profiles
     *  indexed by channel number.
     * @param hugeBlobHeaderSize - On-disk header size in bytes per part.
     * @param partCounters - Shared counters for compression time.
     *
     * @return - A compressor or an error. Creation failures do not report
     *  critical events.
     */
    [[nodiscard]] static TResultOrError<std::shared_ptr<TBlobCompressor>>
    Create(
        NCloud::NProto::ECompressionCodec codec,
        const TStorageConfig& storageConfig,
        const NProto::TPartitionConfig& partitionConfig,
        ui32 hugeBlobHeaderSize,
        TThreadSafePartCountersPtr partCounters);

    /**
     * Classifies blobs by the original largest encoded part size, accounting
     * for the target group's erasure alignment, the blob's CRC and the on-disk
     * header. Non-huge blobs must save strictly more than MinSavingsPercent of
     * the payload bytes. Huge blobs must remain huge and fit into a strictly
     * smaller huge slot. A missing fitting slot rejects compression for huge
     * blobs. Metadata size is not included. Compression stops before accepting
     * a chunk would make a huge blob non-huge; the remaining chunks stay raw.
     *
     * @param blobPayload - Uncompressed blocks in blob order, with one buffer
     *  per block.
     * @param channel - Destination channel whose media kind and erasure
     *  scheme determine the encoded part size and huge blob threshold.
     * @param crcMode - CRC mode used for the encoded blob parts.
     * @param calculateChecksums - Include checksums of the copied
     *  uncompressed blocks in blob order.
     *
     * @return - A compressed blob or an error. An unknown channel returns
     *  @c E_ARGUMENT. If the policy rejects compression, the result is
     *  @c S_ALREADY without a payload. Check for this success status before
     *  extracting the blob.
     */
    [[nodiscard]] TResultOrError<TCompressedBlob> CompressBlobIfNeeded(
        std::span<const TBlockDataRef> blobPayload,
        ui32 channel,
        NKikimr::TErasureType::ECrcMode crcMode,
        bool calculateChecksums) const;

    /**
     * Applies the compression policy and validates the metadata of accepted
     * blobs. Records elapsed compression time separately for accepted and
     * policy-rejected blobs. Errors trigger critical events and contribute
     * no time to either counter.
     *
     * @param blobPayload - Uncompressed blocks in blob order, one per buffer.
     * @param tabletId - ID of the writing tablet for error reporting.
     * @param blobId - Original blob ID identifying the destination channel.
     * @param expectedBlockCount - Number of blocks the metadata must cover.
     * @param calculateChecksums - Include checksums of the uncompressed blocks.
     *
     * @return - A validated compressed blob, @c S_ALREADY without a payload
     *  if the policy rejects compression, or an error.
     */
    [[nodiscard]] TResultOrError<TCompressedBlob> CompressBlobForWrite(
        std::span<const TBlockDataRef> blobPayload,
        ui64 tabletId,
        const TPartialBlobId& blobId,
        ui32 expectedBlockCount,
        bool calculateChecksums) const;
};

using TBlobCompressorPtr = std::shared_ptr<TBlobCompressor>;

////////////////////////////////////////////////////////////////////////////////

/** Estimates compression for sampled blobs and updates partition counters. */
class TBlobCompressionMetrics
{
public:
    struct TConfig
    {
        /** Sample every Nth blob; zero disables estimation. */
        ui32 CompressionRate;

        /** Logical block size in bytes for counting zero-filled blocks. */
        ui32 BlockSize;

        /** Uncompressed chunk sizes to estimate; zero means the whole blob. */
        TVector<ui64> ChunkSizes;

        /** Required when estimation is enabled. */
        TThreadSafePartCountersPtr PartCounters;
    };

private:
    const NBlockCodecs::ICodec* const BlobCodec;
    const TConfig MetricsConfig;

    TBlobCompressionMetrics(
        const NBlockCodecs::ICodec* blobCodec,
        TConfig metricsConfig);

public:
    /**
     * Validates the codec, block size and counters and deduplicates chunk
     * sizes.
     *
     * @param codec - Compression codec used for size estimation.
     * @param metricsConfig - Sampling settings, chunk sizes and counters.
     *
     * @return - A metrics collector or an error. Creation failures do not
     *  report critical events.
     */
    [[nodiscard]] static TResultOrError<
        std::shared_ptr<TBlobCompressionMetrics>>
    Create(NCloud::NProto::ECompressionCodec codec, TConfig metricsConfig);

    /**
     * Calculates compression metrics for the given blob.
     *
     * @param blobId - ID used to select sampled blobs.
     * @param blobContent - Uncompressed content of the blob.
     */
    void CalculateCompressionMetrics(
        const TPartialBlobId& blobId,
        TStringBuf blobContent) const;
};

using TBlobCompressionMetricsPtr = std::shared_ptr<TBlobCompressionMetrics>;

}   // namespace NCloud::NBlockStore::NStorage
