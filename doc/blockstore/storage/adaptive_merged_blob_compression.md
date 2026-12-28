# RFC — Adaptive compression of merged blobs

The [per-blob policy](https://github.com/ydb-platform/nbs/pull/8163) decides whether to keep a compressed blob. By then, NBS has already paid the CPU cost. We propose letting **each partition independently decide which blobs to try compressing**. This refines the sampling proposal in the [compression RFC](https://github.com/ydb-platform/nbs/blob/main/doc/blockstore/storage/merged_blobs_compression.md#incompressible-data) for [#7690](https://github.com/ydb-platform/nbs/issues/7690).

## Decision scope and fixed epochs

Each partition maintains its own mode, epoch and counters. Partitions of the same disk can run in different modes. In a later version, each partition can apply the same criterion independently to ranges of a configurable size. Each range inherits its partition's mode until it completes its first epoch.

Per-range decisions motivate fixed epochs. An exact sliding window tracks each result in the window. Fixed epochs need only an attempt count and two running totals per range, regardless of epoch size.

If the disk is encrypted or compression is disabled, all partitions skip compression, including sampling. Otherwise, each partition starts in **Full** mode. The policy covers merged blobs from user writes and compaction.

| Mode | Which eligible blobs to compress |
| --- | --- |
| Full | Every blob |
| Sampling | Select each blob with probability `SamplingProbability` by hashing the tablet ID and blob ID |

Apply the existing acceptance policy to every attempt. Keep accepted samples compressed. Only accepted and policy-rejected attempts count toward the epoch. Exclude skips, diagnostic estimates, codec errors and invalid metadata.

After `AttemptsPerEpoch` results, choose the mode for the next epoch and reset the totals. Ignore late results from previous epochs. A sampling epoch needs about `AttemptsPerEpoch / SamplingProbability` eligible blobs.

### Range size and memory

Smaller ranges capture local differences in compressibility and overwrite rates. Larger ranges use less memory and can complete epochs faster. The sizes below are candidates for evaluation.

| Range size | Ranges per 1 TiB partition | Policy state per 1 TiB partition |
| ---: | ---: | ---: |
| 4 MiB | 262,144 | 8 MiB |
| 16 MiB | 65,536 | 2 MiB |
| 64 MiB | 16,384 | 512 KiB |
| 128 MiB | 8,192 | 256 KiB |
| 256 MiB | 4,096 | 128 KiB |
| 512 MiB | 2,048 | 64 KiB |

These estimates assume a dense array with 32 bytes per range for two 64-bit totals, a 64-bit epoch ID, a 32-bit attempt count, the mode and padding. Each partition needs `ceil(partition size / range size) × 32 bytes`.

## Candidate metrics

Compute the selected metric from one epoch's totals for the partition or range. Estimate physical sizes using the destination pool's erasure scheme and huge slot sizes.

| Input | Definition | Example |
| --- | --- | ---: |
| `UncompressedPhysicalBytes` | Space all attempted blobs would occupy uncompressed | 64 MiB |
| `SavedPhysicalBytes` | Sum of original minus compressed physical sizes for accepted blobs. Rejections save zero bytes. | 8 MiB |
| `CompressionAcceptedCpuTimeUs` | Compression time for accepted attempts | 3,000 µs |
| `CompressionRejectedCpuTimeUs` | Compression time for policy-rejected attempts | 5,000 µs |
| `AvgBlobLifetimeSeconds` | Estimated mean blob lifetime | 600 s |

```text
CompressionCpuTimeUs = CompressionAcceptedCpuTimeUs + CompressionRejectedCpuTimeUs
```

| Metric | Formula | Choose Full when | Limitation |
| --- | --- | --- | --- |
| Space saved (%) | `100 × SavedPhysicalBytes / UncompressedPhysicalBytes` | Above threshold | Ignores CPU cost. |
| CPU spent on rejected attempts (%) | `100 × CompressionRejectedCpuTimeUs / CompressionCpuTimeUs` | Below threshold | Costlier accepted attempts improve the score even if savings stay flat. |
| Bytes saved per CPU second | `1,000,000 × SavedPhysicalBytes / CompressionCpuTimeUs` | Above threshold | Ignores how long savings last. |
| Net savings | `StorageSavings − CompressionCost` | Positive | Requires lifetime and cost estimates. |

Choose Sampling on the other side of the threshold. Retain the current mode on a tie or zero denominator. At a 50% rejection threshold, switch to Sampling if rejected attempts consume more CPU time than accepted attempts.

[PR #8674](https://github.com/ydb-platform/nbs/blob/e4eed2ed5a66e6e6002faf1bd3e7ace1c53eff51/cloud/blockstore/libs/storage/partition_common/blob_compressor.cpp#L476-L521) uses elapsed cycles for `CompressionAcceptedCpuTimeUs` and `CompressionRejectedCpuTimeUs`. Descheduling can inflate both. Validate them against thread CPU time before estimating cost.

## Economic criterion

Use the same currency for storage on the target medium and CPU time.

```text
StorageSavings = SavedPhysicalBytes × AvgBlobLifetimeSeconds × StorageCostPerByteSecond
CompressionCost = CompressionCpuTimeUs × CpuCostPerMicrosecond
NetSavings = StorageSavings − CompressionCost
```

The equivalent threshold in bytes saved per CPU second depends on blob lifetime.

```text
ByteSecondsPerCpuMicrosecond = CpuCostPerMicrosecond / StorageCostPerByteSecond
BreakEvenBytesPerCpuSecond = 1,000,000 × ByteSecondsPerCpuMicrosecond / AvgBlobLifetimeSeconds
```

Estimate lifetime from the rate at which existing merged blobs are replaced. First writes to unused space increase occupancy without shortening the lifetime of existing blobs.

```text
AvgBlobLifetimeSeconds ≈ mean(StoredBlobBytes) / ReplacedBlobBytesPerSecond
```

Use **uncompressed sizes** over the same interval for all merged blobs in the partition or range, including unsampled writes. Count each old blob once when NBS reclaims it after an overwrite or compaction. Until then, include it in `StoredBlobBytes`, even if only a checkpoint retains it. Partial overwrites do not free a fraction of a blob.

During initial fill, the replacement rate can be zero. In that case, use the bytes-saved-per-CPU-second threshold until replacements are observed. Average over multiple cleanup cycles to smooth bursts of reclamation.

## Example

The example inputs above give `CompressionCpuTimeUs = 8,000 µs`. Thresholds and costs are illustrative.

| Metric | Result | Next mode |
| --- | --- | --- |
| Space saved | 12.5% > 10% | Full |
| Rejected CPU | 62.5% > 50% | Sampling |
| Bytes saved per CPU second | 1,000 MiB/s > 800 MiB/s | Full |
| Net savings | At `ByteSecondsPerCpuMicrosecond = 1 MiB·s/µs`, the estimated lifetime of 600 s falls below the break-even lifetime of 1,000 s. | Sampling |

## Evaluation

Replay one Full-mode trace with the same `AttemptsPerEpoch`, `SamplingProbability` and sampling hash for all four metrics. Cover initial fill, steady overwrites, checkpoint release and transitions between compressible and already compressed data. Verify that changing the workload on one partition leaves other partitions' epochs and modes unchanged. Use observed lifetimes only to score past decisions.

Compare CPU saved versus Full, physical byte-seconds lost on skipped blobs and the number of eligible blobs until Full resumes. Choose the largest CPU reduction within agreed limits on lost savings and recovery time.
