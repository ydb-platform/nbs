## Problem

Data on our disks is very compressible. We already have some metrics in the partition that show significant potential for data compression. The compressed/original ratio of 0.30–0.40 implies 60–70% fewer payload bytes. Actual SSD space savings also depend on allocation overhead.

![Compressed bytes written relative to uncompressed bytes written on SSD](media/compressed_bytes_written_relative_to_uncompressed_bytes_written.png)

*Compressed bytes written relative to uncompressed bytes written on SSD. The ratio stays near 0.30–0.40.*



## Goal

Save a significant amount of SSD disk space.

## Solution

Compress blobs in chunks of K consecutive blob bytes. After compression, we can store the offset of each chunk and the chunk size in a compression metadata struct.

```
message TCompressionMetadata
{
    // Codec families provided by library/cpp/blockcodecs.
    enum ECompressionType
    {
        ...
    }
    ECompressionType Codec = 1;

    // Uncompressed chunk size in bytes used when writing this blob.
    uint32 ChunkSize = 2;

    message TPlainChunks
    {
        // Cumulative compressed end offsets of all chunks except the last.
        // N chunks have N-1 offsets; the last chunk ends at the blob size.
        repeated uint32 ChunkOffset = 1;
    }

    oneof Chunks
    {
        TPlainChunks PlainChunks = 3;
    }
}
```

![image](media/plain_and_compressed_blob.png)

Candidates are new merged blobs from direct merged writes and ordinary compaction.
Fresh logs, fresh/mixed blobs, and deletion markers retain their existing formats.
Existing blobs may be replaced through ordinary compaction. We can perform full compaction across the entire cluster to compress all data.

We want to compress merged data because it's already very dense: the vast majority of the information stored on disk is in the merged table. The merged index is also organized well: when we look up blocks in the merged index, we already get all the information needed about the blobs that contain them.

### Codec

For the initial approach, we will use the LZ4 codec and will not experiment with other codecs.

### Index modifications

This compression metadata struct can be placed in the MergedIndex table alongside other fields and in blobmeta in the BlobIndex table.

`MergedBlocksIndex` (`part_schema.h`). Key: `RangeEnd`, `CommitId`.

| Column | Id | Type | Notes |
| --- | --- | --- | --- |
| RangeStart | 1 | Uint32 | |
| RangeEnd | 2 | Uint32 | key |
| CommitId | 3 | Uint64 | key |
| BlobId | 4 | Uint64 | |
| HoleMask | 5 | String (`THoleMask`) | deprecated |
| SkipMask | 6 | String (`TBlockMask`) | |
| CompressionMetadata | 7 | protobuf `NProto::TCompressionMetadata` | **new** |

We use the merged table to serve user reads, so getting compression metadata from it should be cheap. The only downside is that storing compression metadata will decrease the number of blobs that can fit in the blob cache, so using a chunk size of one block may not be very effective. Looking up every required blob in BlobIndex is very expensive, which is why we duplicate the information in two tables.

BlobIndex is used for metadata rebuilding and other operations and contains complete information about blobs, so let's keep compression metadata there too.

Each request to the readblob actor should carry explicit compression information for each blob: either its compression metadata or a special marker meaning no compression. The actor uses this information to correctly plan and execute BlobStorage requests. Legacy uncompressed blobs have no compression metadata in their index entries. When constructing a read request from such an entry, we should pass the no-compression marker. We should also pass this marker for newly written uncompressed blobs. Compressed blobs must have compression metadata stored in both MergedIndex and BlobIndex.

Verification in the readblob actor should be controlled by a separate feature flag. When enabled, it should check that every blob in the request has either all required compression metadata or the explicit no-compression marker. If neither is present or the metadata is incomplete, we should report an impossible event and reject the request. The legacy-data exception applies when reading index entries; missing compression information in a readblob request must not be interpreted as meaning no compression once verification is enabled.

We must first roll out support for passing compression metadata and the no-compression marker on all read paths, then enable the verification feature while compressed blob writes are still disabled. Only after verification is enabled can we enable writing compressed blobs.

For data integrity, we already have a mechanism that works on top of this reading logic to ensure read correctness.

### Rollout and rollback

First, we must fully roll out a binary that supports the new compression metadata fields in BlobIndex and MergedIndex and can read compressed blobs, while keeping compressed blob writes disabled. Only after this rollout is complete and the compression-information verification feature is enabled can we enable writing compressed blobs. Once compressed blobs have been written, rolling back two versions to a binary that lacks these fields and cannot read compressed data is not supported, as it will lead to data corruption. Disabling compressed blob writes does not remove this restriction, because existing compressed blobs still need to be read. The only way to roll back to a binary that cannot read compressed blobs is to perform full compaction across the cluster using a version that supports compressed reads, with compressed writes disabled, and delete all checkpoints with data in NBS. After these operations, we can safely downgrade to a version without support for compressed reads.

Before enabling compressed blob writes in NBS, we must raise the minimum supported version to one that supports reading compressed blobs, preventing incompatible binaries from joining the cluster and potentially corrupting data. This can be done by updating these files:
```contrib/ydb/apps/version/version_definition.cpp```
```cloud/storage/core/libs/version_ydb/version.cpp```

### Chunk sizes

For the initial approach, we will use chunks of a constant size per blob, for example, 32 KiB. To find the most effective chunk size, we will add new CompressedBytesWritten metrics for each size. We will compress a blob using different chunk sizes and, for each size, report the number of compressed bytes written.

The chunk size can't be too small, because this will increase the index size and fewer blobs will fit in the blob cache. But increasing the chunk size also increases read amplification. After deploying in preproduction, we should carefully examine BlobStorage performance and tune the chunk size. Greater read amplification will increase CPU usage on the BlobStorage side because of erasure coding and encryption. SSD time should increase by only 4% for each requested chunk with a maximum size of 32 KiB relative to 4 KiB requests, according to the following model with latency = 100 µs and Bandwidth = 7 GB/s:

```T = latency + RequestSize / Bandwidth```

### Compression metrics

The partition reports cumulative counters for merged writes, compaction and blob reads.
To calculate read amplification, sum the counter deltas over the same interval
and skip intervals with no requested bytes.

| Metric | Calculation |
| --- | --- |
| Blob read amplification | `ReadBlob.RequestBytes / RequestedBytes` |
| Compression time for accepted blobs, in microseconds | `CompressionAcceptedCpuTimeUs` |
| Compression time for policy-rejected blobs, in microseconds | `CompressionRejectedCpuTimeUs` |
| Decompression time for reads, in microseconds | `DecompressionCpuTimeUs` |

The timing counters convert elapsed cycles to microseconds and can include time
when the thread was descheduled. Sum the two compression counters for total
compression time. Both include input preparation, optional checksums, chunk
compression and the policy decision. Attempts that fail compression or metadata
validation contribute no time.
The sampled estimates `CompressedBytesWritten` and `UncompressedBytesWritten`
remain independent.

`ReadBlob.RequestBytes` is the `RequestBytes` counter in the `request=ReadBlob`
group. It counts bytes requested from BlobStorage. `RequestedBytes` counts
the logical size of all requested blocks. Both counters include failed reads
and blocks replaced with repair markers. Requests rejected before a BlobStorage
query is issued contribute no bytes to either counter.

Reads of uncompressed blocks contribute equally to both counters.
Reading even one block from a compressed chunk requires the entire chunk, so
the ratio can fall below or rise above one.

`DecompressionCpuTimeUs` measures time inside `DecompressBlob` for
successful reads with compression metadata. It includes copying blocks and
computing requested checksums. Waiting for BlobStorage, reading plain blobs
and filling repair markers contribute no time.

### Incompressible data

We can keep some blobs compressed and others uncompressed. If a blob is not compressible, we discard the compression result and keep the original blob. We can use different metrics for this: look at the difference in blob sizes or keep a blob compressed if it fits into a smaller huge slot after compression.

Huge blobs are stored in huge slots of fixed sizes. Adjacent huge slot sizes differ by approximately 12%. So if a blob's size is reduced by 12% or more, it is almost guaranteed to fit into a smaller huge slot and consume less SSD space. But even a reduction of 1 byte can save up to 12% of SSD space: if a blob is only a few bytes larger than a huge slot size, even modest compression can put it into a smaller huge slot category.

So we should implement different ways to classify incompressible data and compare them in an experiment in a production cluster. If classification based on huge slot sizes does not provide significant savings, there is no need to spend developers' time implementing and maintaining this complex algorithm.

We should also create a way to stop compressing data if a disk contains mostly incompressible data, to avoid wasting CPU on ineffective compression. There are large clusters of ClickHouse and other OLAP systems that contain already compressed data. We can track metrics such as compressed bytes and uncompressed bytes for the last N compression attempts. If there is little difference between these metrics, we can disable compression for the whole disk until the metrics show that compressing data is worthwhile. While compression is disabled for the whole disk, we can monitor compressibility by sampling: try to compress every nth blob and retain metrics for a number of these attempts.

### Compressing huge blobs into non-huge blobs

Compression may turn a huge blob into a non-huge blob, which can cause additional CPU usage during BlobStorage compaction. But it is difficult to estimate the number of such blobs, so it is better to wait until the feature is enabled in preproduction and then examine BlobStorage performance. If the number of small blobs stays the same and CPU usage during compaction does not increase, we can keep such blobs even if they are no longer huge. Otherwise, we can disallow compression that is too successful (turning huge blobs into non-huge blobs) or stop compressing a blob if compressing another chunk would make it too small.

We can also modify the BlobStorage API to force blobs to be stored as huge blobs. If we are sure that a blob will live for a long time, let's store it as a huge blob to avoid the CPU and WA costs of storing it.

### Caching or different compression for ranges with different temperatures

For now, we are not adding other features, such as caching or different compression for different ranges based on the user workload.

### Encrypted disks

For the initial approach, we will disable compression for encrypted disks. For now, it seems that there are not enough encrypted disks to justify adding specific logic.

If we also want to compress encrypted disks, we should pass the encryption key to the partition and allow it to encrypt and decrypt data for compression purposes. Alternatively, we could rework the entire encryption mechanism and apply it at the blob read/write layer.
