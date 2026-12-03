# Utility checkrange (check the specified range of blocks)

## Description
This is a part of the blockstore-client application and is launched in the standard way for it: `blockstore-client checkrange`. The utility calculates the checksums of each requested range's block and checks the integrity of the data for the specified blocks for each supported disk type:
- non replicated disk (data reading):
  - calculate checksums;
  - check the possibility of reading.
- mirror2 / mirror3 (data reading + replica checksums verification):
  - check data reading from each replica;
  - compare and display checksums of data between replicas.
-  ydb-based disks:
  - check the integrity of every blob that holds the range (YDB BlobStorage `TEvCheckIntegrity`);
  - check data reading, including the block checksums stored in blobs;
  - partition2 disks only check data reading.

## Features
The utility supports the following options:

### Always performed
- a request to calculate the checksum of each specified block. For example, for a range of 1024 blocks, 1024 checksums will be returned.

### Mandatory parameters
- ```--disk-id``` — disk identifier specification.

### Standard launch options
- ```--start-index``` — starting block index. Default: 0.
- ```--blocks-count``` — number of blocks. Default: the number of blocks to the end of the disk, starting from start-index.
- ```--blocks-per-request``` — the number of blocks in 1 request. Default: 1024.
- ```--output``` — file to save the results. Default: stdout.

### Base client options
- there is possibility to set retry options through blockstore-client config
  - ```--config filename```  with example content "ClientConfig {    RetryTimeout: 2000.   }"

## Basic use cases
- data migration and checksum comparison:
  - stop writing to the disk;
  - calculate checksums;
  - migrate data to another disk (maybe even of a different type);
  - compare checksums.

## Example parser
 - example Python parser can be found in load tests: cloud/blockstore/tests/loadtest/local-checkrange/test.py

## Response format
```json
{
  "Ranges": [
    {
      "Start": 0,
      "End": 1023,
      "Error": {}, // if there was an error
      "DiskChecksums": [1, 2, 3, 4, 5], // if they were obtained
      "InconsistentChecksums": [ // for mirror disks in case of checksum difference for at least 2 replicas
        {
          "Data": [1, 2, 3, 4, 5]
        }
      ],
      "FailedBlobs": [ // ydb-based disks (partition v1 only), if some blobs failed
        {
          "BlobId": "[72075186224037888:2:1:1:0:1048576:0]",
          "BSGroupId": 2181038080, // missing for base disk blobs
          "Stage": "CHECK_RANGE_STAGE_INTEGRITY_CHECK", // or CHECK_RANGE_STAGE_READ
          "Status": "OK", // integrity check only
          "PlacementStatus": "PS_BLOB_IS_LOST", // integrity check only, when Status is OK
          "DataStatus": "DS_OK", // integrity check only, when Status is OK
          "ErrorReason": "..." // integrity check: why the check didn't run; read: the read error
        }
      ],
      "IntegrityCheckedBlobCount": 4, // ydb-based disks (partition v1 only), 0 otherwise
      "IntegrityCheckedBlockCount": 1024
    }
  ],
  "Summary": {
    "RequestsNum": 1,
    "ErrorsNum": 0,
    "IntegrityCheckedBlobCount": 4, // sums over all ranges
    "IntegrityCheckedBlockCount": 1024,
    "ProblemRanges": [ // if there were errors in 2+ consecutive ranges, they are merged into 1 large one
      {
        "Start": 0,
        "End": 2046
      }
    ],
    "GlobalError": {
      "Code": int,
      "CodeString": string,
      "Message": string,
      "Flags": int
    }
  }
}
```

### Failed blobs and integrity check counters
These fields are filled for ydb-based disks with partition v1 only. Other disks leave `FailedBlobs` out and have zero counters.

- `IntegrityCheckedBlobCount` and `IntegrityCheckedBlockCount` count the partition's own blobs that hold the range and the blocks they hold. Blocks outside them weren't integrity-checked, only read: fresh blocks, base disk blocks of an overlay disk, and zeroed or never written blocks. Unchecked blocks of a range are `End - Start + 1 - IntegrityCheckedBlockCount`.
- The counters are set once the integrity stage has run, whether the range passes or fails. A describe error leaves them zero.
- A `CHECK_RANGE_STAGE_INTEGRITY_CHECK` entry is a blob the range still references that failed its integrity check. `PlacementStatus` and `DataStatus` are set only when `Status` is `OK`: when the check didn't run, they mean nothing.
- A `CHECK_RANGE_STAGE_READ` entry is a blob whose read failed after a clean integrity check. The read response carries one error, the last failed blob's, so every read entry of a range has the same `ErrorReason`.
- `FailedBlobs` doesn't list the blocks of each blob. A compacted blob holds up to 1024 blocks, as many as the default request, so the range is already as precise. To narrow a problem range, rerun on it with a smaller `--blocks-per-request`.
- `ProblemRanges` doesn't depend on `FailedBlobs`: it lists the ranges with an `Error`, as before.

## Internal structure / logic of work
### Utility's side
* getting disk information:
  * based on the disk size and the initially requested number of blocks, the required number of blocks is set;
* for each range of blocks, a checkRange request is sequentially executed. It will be processed by the corresponding actor on the server (for example, the starting point of processing may be part_mirror_actor_checkrange.cpp: HandleCheckRange);
* response processing:
  * checking «high-level» argument processing errors;
  * checking read errors;
  * writing checksums or errors for each required range via TResultManager object;
    * TResultManager builds result in JSON format;
    * each intermediate result is written on the flight without keeping it in memory;
    * result contains checksums for each replica in case of inconsistent mirror checksums;
  * all sequential ProblemRanges are merged into the 1 large for a summary block;

### Server's side

#### Nonreplicated disk
* TNonreplicatedPartitionActor::HandleCheckRange:
  * checks that the requested number of blocks is less than the maximum allowed size;
  * registers the actor TNonreplCheckRangeActor, which works through the methods of the parent actor (in partition_common).

#### Mirror disks
* TMirrorPartitionActor::HandleCheckRange:
  * checks that the requested number of blocks is less than the maximum allowed size;
  * registers the actor TMirrorCheckRangeActor, passes the number of replicas to it;
  * TMirrorCheckRangeActor:
    * SendReadBlocksRequest: sends read requests for the specified blocks for each replica of the mirror (TEvReadBlocksRequest).
      * TMirrorPartitionActor::HandleReadBlocks (part_mirror_actor_readblocks.cpp): request processing for reading -> TMirrorPartitionActor::ReadBlocks:
      * the TRequestActor<TReadBlocksMethod> is created to read from the desired replica;
        * SendRequests is called from the actor created on the previous step:
          * response processing occurs in HandleResponse, eventually we set the checksum and return the response;
    * the response processing (TMirrorCheckRangeActor::HandleReadBlocksResponse):
      * check read errors from the replica;
      * calculate the checksums of the range;
      * prepare the response with 1 general checksum or a set of checksums if there were discrepancies.

#### ydb-based disks
* multi-partition disks, in the volume (multi_partition_requests.cpp):
  * the range is split by stripes, and each partition checks only its own blocks. A range inside one stripe goes straight to its partition;
  * TMultiPartitionRequestActor waits for every partition and puts their checksums back in volume order;
  * if any partition fails, the reply has no checksums. It has the highest error code and the failed ranges of every failed partition;
  * FailedBlobs of every partition are concatenated, and the integrity check counters are summed.

* TPartitionActor::HandleCheckRange (part_actor_checkrange.cpp):
  * checks that the requested number of blocks is less than the maximum allowed size;
  * registers the actor TPartitionCheckRangeActor, a subclass of TCheckRangeActor. partition2 registers TCheckRangeActor itself and runs only the read stage.

  * describe stage: sends TEvDescribeBlocksRequest with IndexOnly and IgnoreBaseDisk to the partition to get the blobs that hold the range. A describe error is returned as is.
    * IntegrityCheckedBlobCount and IntegrityCheckedBlockCount come from this describe: its blob count and the sum of its blob pieces' block counts. They are set in every response that comes after the integrity stage.
  * integrity stage: sends TEvCheckIntegrity for each blob to its group proxy, one request at a time, with the AsyncRead handle class and a BlobStorageAsyncRequestTimeoutSSD/HDD deadline.
    * a blob is healthy when the status is OK, PlacementStatus is PS_OK or PS_REPLICATION_IN_PROGRESS, and DataStatus is DS_OK;
    * the DataInfo of failed blobs is logged at error level.
  * if some blobs failed, the range is described again and only the failed blobs it still references are reported. Garbage collection may delete a blob after its blocks were overwritten, and such a blob looks lost.
    * nothing left: E_REJECTED "range changed during check"; the client retry checks the range again;
    * otherwise the reply comes without reading, in the same format as read failures: `blob integrity check failed, Fail in ranges:\n [<blob>, ...]`. A `<blob>` is `<blobId> <placement> <data> OK` when the check ran, and `<blobId> <status>[: <reason>]` when it didn't: the placement and data statuses mean nothing then.
    * each reported blob is also a CHECK_RANGE_STAGE_INTEGRITY_CHECK entry of FailedBlobs, with the same statuses.

    | Integrity check result | CheckRange response |
    |---|---|
    | all blobs healthy | read stage |
    | a referenced blob is PS_BLOB_IS_LOST or DS_ERROR | E_IO |
    | other failures: PS_UNKNOWN, PS_BLOB_IS_RECOVERABLE, DS_UNKNOWN, request errors | E_REJECTED |
    | no failed blob is referenced anymore | E_REJECTED "range changed during check" |

  * not integrity-checked:
    * the base disk of an overlay disk: only the overlay's own blobs are checked, base disk data is only read. Check the base disk separately;
    * fresh blocks: they are only read.

  * read stage, TCheckRangeActor::SendReadBlocksRequest:
    * sends the read request to the Partition (TEvReadBlocksLocalRequest) for a specified blocks.
      * TPartitionActor::HandleReadBlocksLocal -> HandleReadBlocksRequest:
        * reading blocks request is created;
        * TReadBlocksLocalHandler is registered through CreateReadHandler for the subsequent response's returning
        * blocks are read via the CreateTx<TReadBlocks> transaction with the TReadBlocksLocalHandler handler with start in the TPartitionActor::ReadBlocks;
        * TPartitionActor::CompleteReadBlocks is called at the end of the transaction:
          * the TReadBlocksActor actor is registered;
            * the work will be done with TReadBlocksLocalHandler::GetGuardedSgList, called from TReadBlocksActor::ReadBlocks;
            * TEvReadBlobRequest is sent;
            * TReadBlocksActor::HandleReadBlobResponse:
              * check checksums in VerifyChecksums for each response;
              * wait for all responses;
              * generate the response through CreateReadBlocksResponse, or an error with the ids of all failed blobs if any blob read failed;
    * errors are checked and the received checksums are calculated and set in response processing (TCheckRangeActor::HandleReadBlocksResponse)
    * TPartitionCheckRangeActor::OnReadBlocksResponse, called before the reply, sets the counters and adds a CHECK_RANGE_STAGE_READ entry to FailedBlobs for each failed blob of the read response. The group id comes from the describe, so base disk blobs get none. The base TCheckRangeActor hook does nothing.
  * the read request has the IsBackgroundRequest header. In partition v1 this header:
    * enables the verification of block checksums stored in blobs even when CheckBlockChecksumsInBlobsUponRead is off; a mismatch fails the check with E_REJECTED "block digest mismatch";
    * makes blob reads use the AsyncRead handle class;
    * keeps blob read errors out of the MaxReadBlobErrorsBeforeSuicide count, so check range doesn't restart the tablet.

    Other background reads of partition v1, such as linked-disk migration reads from a YDB-based leader, behave the same way.

## Unit tests
### Volume
It contains common logic for all types of partitioning. The disk type is received as a parameter.

#### Positive tests:
- DoTestShouldCommonCheckRange: getting one general response for checkRange + checksum check;
- DoTestShouldSuccessfullyCheckRangeIfDiskIsEmpty: checkRange check for an empty disk;
- DoTestShouldGetSameChecksumsWhileCheckRangeEqualBlocks: we compare checksums of the same data from different blocks;
- DoTEstShouldGetDifferentChecksumsWhileCheckRange: we check the difference in checksums of different blocks;
- DoTestShouldCheckRangeChecksumAlgorithm: we check the algorithm of checksums computing

#### Negative tests:
- DoTestShouldCheckRangeWithBrokenBlocks: we check the «block is broken» error by substituting the intercepted internal response;
- DoTestShouldntCheckRangeWithBigBlockCount: we check the processing of a parameter for a block size that is too large.

### Nonreplicated disk
All tests are implemented as «common» in volume.

### ydb-based disk
Many tests are implemented as «common» in volume. Partition v1 tests are in partition/part_ut_checkrange.cpp.

### Mirror disk
Many tests are implemented as «common» in volume.
#### Positive tests:
- ShouldMirrorCheckRangeRepliesFromAllReplicas: receiving intermediate responses from each of the 3 replicas. This is necessary to check the participation of each replica;

#### Negative tests:
- ShouldMirrorCheckRangeOneReplicaBroken: checking the «block is broken» error on 1 replica by substituting the intercepted internal response;
- ShouldMirrorCheckRangeOneReplicaDifferent: checking the case of a checksum's difference on a 1 replica;
- ShouldMirrorCheckRangeOneReadUndelivered: checking the case of undilevered ReadBlocks request.

### Utility tests
All tests are implemented in apps/client/lib/command_ut.cpp
- ShouldSplitLargeCheckRangeRequestIntoSeveralRequests: execution with block_count bigger than MaxBlocksPerRequest is splitted into several internal requests;
- ShouldUseZeroAsDefaultStartIndexInCheckRange: 0 as default start block;
- ShouldPerformCheckRangeForEntireDiskWhenBlocksCountIsNotSpecified: check entire disk if there is no blocks-count parameter;
- ShouldWriteFailedBlobsAndIntegrityCheckedCountsOfCheckRange: FailedBlobs and the counters of each range are written, the summary has the total counters, and ProblemRanges is unchanged;

## Load tests
Load tests are implemented in cloud/blockstore/tests/loadtest/local-checkrange/test.py.
It provides tests for replicas inconsistence and result's parsing.
