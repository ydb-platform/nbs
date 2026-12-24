# Destroying FileStore shards not published in the topology

Status: draft for discussion.

The new path is controlled by the **DestroyUnpublishedShardsEnabled** feature
flag (working name). The flag is disabled by default.

## Context and problem

During create and resize, a shard filesystem is first created in
**SchemeShard** and then added to the main **Tablet** topology. The operation
may fail between these steps, leaving created shards outside the topology.

Currently, **TDestroyFileStoreActor** obtains the shard list only from
**GetFileSystemTopology**. As a result, it misses these shards in two places:

1. **DeallocateFastShards** does not release the devices of a **FastShard**
   absent from the topology.
2. **DestroyShards** does not delete its object from **SchemeShard**.

The main FS may then be deleted while the shard and its devices remain orphaned.

## Existing persistent state

The main **Tablet** stores **TFileSystemShardCreationState**:

- **TopologyShardCount** is the topology size when the plan started;
- **TargetShardCount** is the exclusive upper bound of the plan's shard indices;
- **CreatedShardBitmap** contains indices whose shard filesystem creation
  received a successful response and whose bit was persisted.

The bitmap may have gaps because parallel create requests can complete out of
order. A set bit confirms that the object was created in **SchemeShard**, but
does not confirm that **FastShard** device allocation or shard topology
publication has completed. An unset bit does not prove that the object is
absent: the response or state update may still be pending.

## Proposed change

### Persist the plan before creating shards

When persistent state is supported, **TMultiShardCreateActor** should persist
the existing plan, including **TopologyShardCount**, **TargetShardCount**,
**TargetShardConfigHash**, and the current bitmap, before the first shard
**CreateFileStore** request. Shard creation starts only after this write
succeeds. No new persistent state field is needed.

Retries retain the existing plan compatibility check and CAS on **Version**.
If the **Tablet** does not support persistent state, create and destroy use
their existing legacy paths.

### Collect deletion candidates

If the feature flag is disabled or **ShardCreationState** is absent, use the
current legacy destroy path: consider only shards in the published topology.
When the flag is enabled and state is available, read it together with the
topology before deleting the main **Tablet**, and build one list of unique
shard IDs:

1. All shards in the published topology.
2. Every index from the topology size up to **TargetShardCount** in the
   persisted plan. Derive each shard ID using the same rule as create.

**TargetShardCount** is **CandidateShardEnd**. Do not limit candidates using
`highest persisted bit + MaxShardManagementRequestsInFlight`: the create worker
can finish more shards while a bitmap update is still pending. Extra checks
for absent objects are acceptable; limit concurrent requests using the
existing **MaxShardManagementRequestsInFlight** setting.

#### Optional bitmap diagnostics for shard creation

Note: This diagnostic information seems unnecessary. Avoid adding complexity
to the implementation solely for it.

Persisted bits could distinguish:

- **ConfirmedCreated**: the bit is set. The object is expected to exist, but
  `not found` is possible after partial deletion or external intervention.
- **UnconfirmedCandidate**: the bit is unset. The object may be absent, but it
  must still be checked and deleted if present.

These categories do not change the scope of the scan: check the entire range
up to **TargetShardCount**. If the persisted plan is already fully included in
the topology, there are no additional candidates.

### Delete candidates and release devices

Keep the current behavior when building the list for shards in the topology:
take their shard ID, type, and **TabletId** from the topology.

For each candidate outside the topology, call **DescribeFileStore**. `not found`
means the candidate need not be added to the list. If it exists, add its ID
and the returned **TabletId**. The bitmap does not contain the shard type, so
pass such candidates to **DeallocateFastShards** regardless of type. At the
**MarkForCleanup** step, `E_NOT_FOUND` means there are no devices to release.
A separate **DescribeDevices** request is unnecessary.

Once the combined list is ready, run the existing **DeallocateFastShards** and
**DestroyShards** stages for every discovered shard: first those from the
topology, then discovered candidates outside it. Delete the main FS after both
stages complete. A candidate check or deletion error other than `not found`
stops the operation so a retry can resume cleanup.

### Stop concurrent creation

Before scanning candidates, destroy writes a special marker to the same
persistent state using CAS: **TargetShardConfigHash = 0**. It preserves
**TargetShardCount** and the bitmap needed for cleanup. Reserve a zero hash
for destroy and prevent it from being used as a regular create/resize plan
hash.

On its next bitmap write response, the create worker sees a plan mismatch and
stops. **InitShardCreationState** must explicitly reject new create/resize
requests when the marker is present, regardless of how many bits are set:
currently it permits replacing the plan when there are no unfinished bits.
If destroy loses a CAS race to a concurrent bitmap update, it rereads the
state and retries writing the marker before starting cleanup.

The marker alone does not cancel create requests already sent to
**SchemeShard**. Such requests could complete after their candidate has been
checked and leave an orphan again. Before deleting the main FS, destroy must
either wait for these requests to finish or check candidates again after the
create worker stops. The exact mechanism remains to be decided.

## Proposed new tests

- Ordinary shards: the FS has published shards and a persisted plan whose
  **TargetShardCount** exceeds the topology size. Some bits are set, while
  some shards in the plan have not been created. After destroy, no shard
  filesystem from the plan remains, and the main FS is deleted.
- **FastShard**: the same partially completed plan, but some created shards
  include a **FastShard** with allocated devices. After destroy, neither the
  shard filesystem nor its devices remain, and the main FS is deleted.
- With the feature flag disabled or persistent state absent, the existing
  legacy destroy path is used.

## Open question

How should destroy wait for create requests sent before the destroy marker was
written? CAS alone does not close this window.

## Implementation references

- `cloud/filestore/libs/storage/service/service_actor_destroyfs.cpp`:
  current **GetFileSystemTopology**, **DeallocateFastShards**, and
  **DestroyShards** behavior.
- `cloud/filestore/libs/storage/service/service_actor_multishard_create.cpp`:
  create worker and bitmap persistence.
- `cloud/filestore/libs/storage/service/service_actor_fastshard.cpp`:
  device cleanup.
- `cloud/filestore/private/api/protos/tablet.proto`:
  **TFileSystemShardCreationState**.
