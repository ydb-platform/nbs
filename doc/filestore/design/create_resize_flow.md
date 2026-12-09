# Filestore Create and Resize Flow

This document describes how the storage service creates and resizes a
filesystem. `TCreateFileStoreActor` creates it, `TResizeFileStoreActor`
resizes it.

Implementation references:

* [Create actor](../../../cloud/filestore/libs/storage/service/service_actor_createfs.cpp)
* [Resize actor](../../../cloud/filestore/libs/storage/service/service_actor_resizefs.cpp)
* Step actors: [describe](../../../cloud/filestore/libs/storage/service/service_actor_multishard_describe.cpp),
  [alter](../../../cloud/filestore/libs/storage/service/service_actor_multishard_alter.cpp),
  [create](../../../cloud/filestore/libs/storage/service/service_actor_multishard_create.cpp),
  [configure](../../../cloud/filestore/libs/storage/service/service_actor_multishard_configure.cpp)
* [Tablet state transaction](../../../cloud/filestore/libs/storage/tablet/tablet_actor_unsafe_node_ops.cpp)

## Terms

* **Main filesystem** - the filesystem that clients address. Its tablet is the
  **main tablet**.
* **Shard** - a filesystem that holds a part of the nodes of the main
  filesystem.
* **Ordinary shard** - a shard that keeps data and metadata in YDB
  BlobStorage.
* **Fast shard** - a shard that keeps data and metadata on hardware disks.
* **Topology** - the ordered list of the shards. The main tablet stores it.

## Prerequisites

The filestore servers are independent and interchangeable. A server keeps no
state except its config. The storage service of a server is the entry point
for all filesystem operations. The tablets of a filesystem can run on other
servers.

Storage services do not know about each other. They share state only through
common components: SchemeShard, DiskRegistry and filesystem tablets.

A request can be sent again after any failure, to any server. So create and
resize must be idempotent.

## Create

`TCreateFileStoreActor` creates the main filesystem and its shards, then
configures them.

| Step | Actor | What it does |
| --- | --- | --- |
| Create main filesystem | `TCreateFileStoreActor` | Builds the configs from the request. Creates the main filesystem through SchemeShard. Reads the saved creation state if checkpoints are on. |
| Create | `TMultiShardCreateActor` | Creates the shards through SchemeShard. Allocates the disks of the fast shards. |
| Configure | `TMultiShardConfigureActor` | Configures the shards, then the main tablet. |

![create_flow_steps](create_flow_steps.svg)

## Resize

`TResizeFileStoreActor` resizes a filesystem. A resize is more complex than a
create: the actor must read the current state and merge the request into it.
The actor makes a plan and runs the steps.

There is no rollback. After the first change the caller must retry the
request until it succeeds, or repair the filesystem by any other means.

| Step | Actor | What it does |
| --- | --- | --- |
| Describe | `TMultiShardDescribeActor` | Reads the configs of the main filesystem and the shards, the topology and the saved creation state. Changes nothing. |
| Plan | `TResizeFileStoreActor` | Validates the request. Calculates the new configs, the shards to create and the topology to configure. An invalid request is rejected here, before any change. |
| Alter | `TMultiShardAlterActor` | Resizes the main filesystem through SchemeShard. Resizes the shards too if the filesystem is strict. |
| Create | `TMultiShardCreateActor` | Creates the missing shards through SchemeShard. Allocates the disks of the fast shards. Skipped if no shards are missing. |
| Configure | `TMultiShardConfigureActor` | Configures the new shards, then the old shards, then the main tablet. Skipped if the topology and the flags do not change. |

![resize_flow_steps](resize_flow_steps.svg)

## Pacing and Checkpoints

SchemeShard is the bottleneck. A create of thousands of shards can overload
it. Then the request times out, the caller retries it, and one more actor
sends create requests to SchemeShard.

`MaxShardManagementRequestsInFlight` limits the shards that a step works on
at one time. With this limit set, the create step also saves the created
shards as a bitmap in the main tablet. It updates the bitmap after each
successful reply from SchemeShard.

The create and resize actors read the saved state before they create shards.
The state has two uses:

* A retry skips the shards that are already created.
* A request that plans other shards is rejected while a creation is not
  complete. This is a basic guard against concurrent changes.

A retry allocates the disks of each fast shard again to get their current
config. DiskRegistry returns the disks that the shard already has. We do
not expect this to be a bottleneck.

## Configure

A shard gets its shard number, its main filesystem and the filesystem flags.
It also gets the topology if the filesystem is strict or creates directories
in shards. A fast shard gets its disks.

The new shards are configured first. An old shard can place nodes in the new
shards as soon as it gets the new topology, so the new shards must be ready
by then.

The main tablet is configured last. It stores the new topology and starts to
place nodes in the new shards.

## Failures and Retries

Nothing is rolled back. After a failure:

* past Alter, the main filesystem has the new size;
* past Create, there are shards and disks outside the topology. They stay
  until a retry uses them or somebody removes them;
* inside Configure, the main tablet has the old topology. The old shards that
  are already configured can place nodes in the new shards.

Each step is safe to repeat. The caller retries the request.
