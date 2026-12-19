# Fastshard

Fastshard is a filesystem shard implementation that does not use YDB
BlobStorage. It is file-only - it stores:
* regular inodes (files)
* handles to these files
* flat name to inode id mapping
* file data
* block allocation metadata
* file xattrs and file locks
* client sessions

Shards that host directories and other inode types keep the existing
`TIndexTabletActor` implementation on top of BlobStorage. Shards that host
files can be implemented via fastshard.

This directory documents the prospective design. The version present in the repo
at `cloud/fastshard/libs/filesystem/impl/hash_table_index` is the V1 version.
The V2 version will most probably differ in the way we work with multiple groups
per shard and in the way we index file pages (if we ever need to reimplement
page index in the V2 version).

## Motivation

Our current file storage architecture stores the data in YDB BlobStorage as
immutable blobs up to 4MiB each. The inode table and block index are stored in
the same storage layer as an LSM database. The blobs comprising this LSM
database are stored in channels 0, 1 and 2 of the tablet and the data blobs are
stored in the remaining channels. Actor system is used as the async framework on
which everything is built. This architecture works more or less okay for some
workloads (preferably highly parallel, preferably large requests) but doesn't
work well enough for the other important workloads - mostly the workloads for
which low latency for small requests is critical.

The main issues are:
* the blobs are immutable which leads to the need to modify both the index and
 the data every time we need to rewrite a portion of a file even if that
 portion is already allocated
* even though we have some complex features that allow us to do index updates
 and data blob writing in parallel it's still not 100% parallel - there is still
 an extra round-trip between the client and the shard which happens after the
 parallel index + data update
* it's impossible to implement true direct client<->storage group writes because
 the index needs to be updated every time
* the blobs are pretty small (up to several MiBs max) which leads to the need
 for a large index - it's different from what most filesystems do which is being
 able to allocate large consecutive extents and indexing each extent with a
 single index entry (the index is usually implemented as some kind of a tree
 with large fanout - e.g. extent b-tree, radix tree) - a large index doesn't fit
 into RAM which drastically increases both read and write latency
* at the same time, YDB BlobStorage doesn't work well with lots of small blobs
 so we have to continuously merge small writes into larger blobs in background
 which increases IO amplification
* the inode, index and data are scattered across multiple storage groups which
 makes tail latency upon each read and write worse
* actor system is pretty expensive because a lot of calls which could've been
 implemented via a lock-free op or a very short-term spinlock require creating
 an actor and sending messages (and these things are very expensive)
* and also at the VDisk level we have yet another LSM - an LSM or LSM-like
 structure at this layer of the system is also an overkill

All of these issues make it hard (I would personally say "impossible") to
achieve the latency goals that we want to achieve (and that are possible with
modern commodity hardware):
* average single-block read/write latency in the 100-200us range
* open/close latency in the same range
* hundreds of thousands (200-300k) read/write/open/close IOPS per shard

And since we have 2 complex layers (Tablet and VDisk) instead of 1 (a "smart"
shard and a "dumb" storage node) we need more CPU and RAM in total and,
importantly, we need a lot of CPU and RAM on the storage nodes.

By "modern" hardware I mean:
* NVMe SSD devices capable of providing around 20us avg latency for single
 physical page (around 16KiB) write operations and 30-100us avg latency for
 single page read operations
* Ethernet-based network capable of providing 20-30us RTT between any two
 healthy nodes within a DC

The latency is given as a range because the place in the stack where we measure
it matters:
* for the `filestore-vhost <-> shard <-> storage-group` data path I would expect
 a value closer to 100us
* for the whole e2e stack - `fio <-> virtio-fs-driver <-> filestore-vhost <-> shard <-> storage-group` -
 I would expect a value somewhere in the 150-200us range

## Fastshard position in the current architecture

We want to be able to plug in the new solution right into the current
architecture and would like to deliver the first version as soon as possible.
That's why we strive to reuse most of the current components that are not 100%
critical for achieving our latency goals for the most latency-critical
operations:
* `getattr(inode_id) -> inode attributes`
* `open(inode_id) -> handle_id`
* `write(handle_id, offset, data)`
* `read(handle_id, offset, len) -> data`
* `close(handle_id)`

Fastshard replaces the storage backend of a file shard. Everything around it
stays as it is now:

* **Bootstrap** - fastshard code is bootstrapped via the tablet
  infrastructure. The tablet actor creates the `IFileSystemShard` instance
  when it loads its state (`tablet_actor_loadstate.cpp`). Tablet `Generation`
  can be reused for storage group locking.
* **Integration point** - `TIndexTabletActor`'s Adapter mode
  (`StateAdapter`). In this mode the tablet does not execute local
  transactions against BlobStorage; it forwards session requests to the
  `IFileSystemShard` interface and keeps handling configuration and counters
  itself.
* **Inter-shard communication** - unchanged, via the tablet infrastructure
  (interconnect events between tablets).
* **Configuration distribution** - unchanged. `TConfigureAsShardRequest`
  carries `IsFastShard` and `TFastShardConfig`; the per-filesystem config
  reaches the tablet through the regular config pipeline.
* **Devices** - storage devices are hosted by blockstore-disk-agent with a
  journalled device layer on top (`journalled_device_tcp_server`). Devices are
  allocated and monitored via `DiskRegistry` (same as for
  `network-ssd-nonreplicated` and `network-ssd-io-m3` disks).

In addition to the actor-system path there is an optional TCP side channel: the
tablet registers its shard in `NFastShard::IFileSystemServer`, which serves the
same `IFileSystemShard` methods over a length-prefixed protobuf protocol
(`server/protos/fastshard.proto`). The host and port are published through
the filestore backend info. This optional side channel can be used to bypass
actor system and interconnect for `ReadData` and `WriteData` requests
potentially improving read/write latency.

## What fastshard implements

1. Filesystem data structures: superblock, inode table, name table, handle
   table, lock table, session table, page index, page allocator.
2. Storage groups: quorum on top of multiple devices, crash recovery,
   replication.
3. A journalling layer on top of block devices, exposed to storage groups via
   TCP and RoCEv2 endpoints.

## Layers

```
       shard              filesystem data structures
         |
     page store           page cache, dirty pages, request forwarding
         |
  [storage groups]        quorum, recovery, LSN advancement
         |
   storage nodes          journalled devices in blockstore-disk-agent
```

Each shard works on top of multiple storage groups. The data and metadata of
a single inode are co-located inside one storage group. A file that does not
fit into a single group spans several groups; writes to multiple groups are
coordinated by the shard.

## High-level diagram

![fastshard_main](../../../excalidraw/fastshard_main.svg)

## Reused and new components

| Component | Status |
|-----------|--------|
| `TIndexTabletActor` bootstrap, config pipeline | reused |
| Interconnect between shards | reused |
| blockstore-disk-agent | reused, extended with the journalled device layer |
| journalled device TCP server (`cloud/fastshard/libs/journal/server`) | new |
| `IFileSystemShard` and its data structures | new |
| `IPageStore` | new |
| `IStorageGroup` | new |
| `IStorageNode` client/server stack (`sn/`) | new |
| silk fiber runtime (`contrib/libs/silk`) | new dependency |

## Per-layer documents

* [storage-node.md](storage-node.md) - journalled storage node.
* [storage-group.md](storage-group.md) - quorum, crash recovery, LSN
  advancement.
* [page-store.md](page-store.md) - page cache and dirty page tracking.
* [shard.md](shard.md) - shard data structures and on-disk layout.
* [silk.md](silk.md) - the async framework.

## Not covered (but can be implemented within the proposed architecture)

* Snapshots - can be implemented via adding an integer snapshot-id counter to
  the keys in the shard data structures or via copy-on-write whenever an active
  snapshot exists.
* Erasure coding - can be implemented either directly at the storage group layer
  or via tiering (eviction of cold data into another distributed storage which
  supports erasure coding)
* Encryption - can be implemented at the shard level - we can simply encrypt
  each page or each page cluster if needed.
* Compression - there're multiple techniques, no obvious contradictions with the
  proposed architecture.

## Literature
* [original Aurora whitepaper](https://homepages.cwi.nl/~boncz/lsde/papers/aurora.pdf) - describes how you can define the boundary between compute and storage and how you can design LSN advancement and checkpointing
* [ext4 layout and design](https://metebalci.com/blog/a-minimum-complete-tutorial-of-linux-ext4-file-system/) - a good source of information about the data structures that can be used for filesystem implementation
* [HashFS whitepaper](https://www.usenix.org/system/files/fast21-neal.pdf) - although this paper talks about filesystems that use persistent memory as the underlying storage medium, it has some interesting ideas about file mapping structure design (based on hash tables)
* [pNFS Flexible File Layout](https://datatracker.ietf.org/doc/html/rfc8435) - contains some useful ideas regarding the design of the direct client <-> storage-group communication (but the NFS protocol specifics are not relevant for us)
* [original ZFS whitepaper](https://users.soe.ucsc.edu/~scott/courses/Fall04/221/zfs_overview.pdf) - a bit less relevant but still a nice source of ideas regarding the separation of concerns among the layers

## Tracking
* https://github.com/ydb-platform/nbs/issues/5895
* https://github.com/ydb-platform/nbs/issues/5894
