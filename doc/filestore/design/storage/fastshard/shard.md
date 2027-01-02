# Shard data structures

The shard (`IFileSystemShard`) owns eight persistent data structures
(components): the superblock, the node, name, handle, lock and session tables,
the page index and the page allocator. All of them live in pages managed by
the page store and are updated through the page store's LSN/commit logic, so
every filesystem operation is applied atomically.

Each component starts with a format page which holds its component id (see
`EComponentId`), its layout version and its layout: the page count of the
component, the first page of the next component and a 256-byte
component-specific part. Each component stores there its own layout struct
(e.g. `THandleTableLayout`) with the page ranges of its persistent structures
and parses it by copying the bytes back into the same struct. `Init` checks
the format pages before the shard gets ready: a page with another component id
or an unsupported version fails the check. The layout is not checked yet.

## Tables

### Persistent hash table

The main building block for the key-value structures in the shard, implemented
in the `TPersistentHashTable` class. It is an open-addressed hash table with
linear probing and batch tombstone cleanup upon element deletion.

### Superblock

One slot with the last allocated `NodeId`, `Handle` and session key and the
numbers of the used entries of the other tables. The counters are updated
within the same log records as the tables, so the basic stats are reported
without scanning the tables.

### Node table

Stores the `NodeId -> NodeAttr` mapping and allocates `NodeId`s. The shard
number occupies the high bits of every allocated `NodeId`. Implemented via
`TPersistentHashTable`.

The implementation of the node table can stay almost the same in the production
version of the shard implementation.

### Name table

Stores the flat `Name -> NodeId` mapping. Implemented via `TPersistentHashTable`
with fixed-size buffers for `Name`.

The implementation of the name table can stay almost the same in the production
version of the shard implementation.

### Handle table

Stores the `Handle -> (NodeId, SessionKey, SessionGeneration, Flags)` mapping
and allocates `Handle`s (shard number in the high bits as well). A second hash
table stores the `NodeId -> HandleCount` mapping: a node is destroyed when its
last link and its last handle are gone. Both are implemented via
`TPersistentHashTable`.

### Lock table

Stores the `NodeId -> locks` mapping: a slot holds up to 63 lock entries of
one node (session key, owner, handle, range, pid, mode). Implemented via
`TPersistentHashTable`. The table is sized for the locks of one node in ten.

### Session table

Stores the `ClientId -> (SessionId, SessionKey, Generation)` mapping. A client
has at most one session per shard; a new session of the client gets a new
`SessionKey`. Implemented via `TPersistentHashTable` with a fixed size of
32MiB (32768 sessions).

### Page index

Maps file pages to storage pages. Allocation is done in page clusters -
groups of 8 consecutive pages.

* V0: `TPersistentHashTable` with `<NodeId, PageClusterNo>` keys and
  `StoragePageClusterNo` values. For M page clusters in the data area the
  table has M + M / 16 slots, so that it is not full when the data area is.
* V1: same hash table but page cluster sizes will have variable size - page
  clusters at further offsets relative to the beginning of the file will be
  much larger.
* V2: an extent tree / a radix tree hybrid per file.

#### Page index tree

The current plan is to use a radix tree data structure as the foundation and
enhance it with the ability to store extents instead of just individual block
numbers. The advantages of radix trees compared to b-trees are:
1. simplicity - down-pointer lookup is just a lookup in an array; growth doesn't
 require splits - we just need to add a new parent whose first down-pointer
 would point to the current block
2. lookup performance - because of the same reasons the performance is expected
 to be higher (but most probably both extent b-trees and extent radix trees
 should be good enough so this is probably not the main selling point)

A radix tree for a large file might look like this:
![fastshard_page_index_tree_large](../../../excalidraw/fastshard_page_index_tree_large.svg)

For small files most of the paths will collapse and the tree might look similar
to a plain array:
![fastshard_page_index_tree_small](../../../excalidraw/fastshard_page_index_tree_small.svg)

Down-pointers at the L1 level of the tree can point to the blocks local to the
inode's storage-group and can also point to the blocks in other storage-groups.
This is needed for the files which don't fit into a single storage-group. The
size of such "remote" down-pointers will be larger but each L1 node would still
fit into a single 16KiB physical page.

### Page allocator

Tracks which pages are free. Implemented via `TPersistentBitmap` in V0: one
bit per 8-page cluster, stored in page-sized chunks (with
`PageSize == 4KiB` each chunk stores `2^15 bits`), plus an in-memory stack of
chunks that have zero bits.

`ExpectedGroupCapacity` from the persistent shard config is the total capacity
of the storage group: the metadata and the data. The data area takes what is
left after the metadata: the largest number of page clusters, a multiple of 8,
for which the metadata, the alignment of the data area and the data area itself
fit into `ExpectedGroupCapacity`. The page index and the page allocator bitmap
grow with the data area, so the shard finds this number by a binary search.

V1 version - one bit per 4-page min-size cluster, larger clusters will be
tracked as groups of 4-page clusters.

V2 mostly keeps this design; a more sophisticated allocator is a possible
future change. Large files will also need to address storage pages from other
groups.

## Cleanup fiber

The shard has one background fiber for the deferred work. `TFiberShard` starts
it along with `Init`, `TearDown` stops it. The fiber sleeps while the shard is
not ready or there is nothing to do. It finishes the destruction of orphan
nodes and the release of the page clusters of truncated nodes, see below.

## Destroying nodes

Each node table slot has `AllocatedSize` - the offset below which the node may
have page clusters. `WriteData` raises it along with `Size`, `SetNodeAttr`
which makes the node bigger does not, so only the part of the file which has
been written is looked through when the page clusters are released.

A node is destroyed when its last link and its last handle are gone. The
release of all the page clusters of a big file does not fit a single log
record because of the per-log-record page group limit in the journalled
device implementation, so they are released from the tail in chunks: up to
1024 page clusters and up to 64 page groups per log record.

* The log record of `UnlinkNode` / `DestroyHandle` releases the page clusters
  at the tail of the file, as many as the limits allow. If nothing is left, it
  deletes the node as well - small files are destroyed atomically.
* Otherwise the node becomes an orphan: `NodeFlagOrphan` is set in its node
  table slot, `Size` is set to 0 and `AllocatedSize` is lowered to the offset
  below which page clusters may remain. An orphan is not found by any request.
* The cleanup fiber releases the rest the same way, moving towards the start
  of the file and lowering `AllocatedSize`: one log record at a time, taking
  the shard mutex per log record. The last log record deletes the node.
* `Init` looks through the node table for the orphans and the truncated nodes
  left by the previous generation of the shard before the shard gets ready.
  The node table has `LoadUponInit` in the component layout, so `Init` has
  read it into the page cache with big requests by that moment.
* While there are orphans or truncated nodes with page clusters to release,
  `WriteData` which finds no free page clusters is answered `E_REJECTED`
  instead of `E_FS_OUT_OF_SPACE`.

## Truncating nodes

`SetNodeAttr` which lowers the size releases the page clusters past the new
size the same way - from the tail, with the same limits per log record:

* The log record of `SetNodeAttr` updates the attributes, the size among
  them, zeroes the rest of the page cluster which contains the new size and
  releases the page clusters at the tail of the file, as many as the limits
  allow. A small file is truncated with this single log record.
* If something is left, `AllocatedSize` is lowered to the offset below which
  page clusters may remain - it stays bigger than `Size` - and the cleanup
  fiber releases the rest. The last log record lowers `AllocatedSize` to
  `Size`.
* Other requests see the new size at once. Until the release is done:
  * `ReadData` returns zeroes for the page clusters which are not released
    yet;
  * `WriteData` and `SetNodeAttr` which make the node bigger are answered
    `E_REJECTED` - otherwise the node would get the old data back or lose
    the new one. Those which do not are served as usual.
* If the node is destroyed in the meantime, the release goes on as a part of
  the destruction.

`CreateHandle` with `E_TRUNCATE` (`O_TRUNC`) truncates an existing node to 0
the same way, in the log record which adds the handle. It updates `mtime` and
`ctime` even if the node is already empty. `E_TRUNCATE` without `E_WRITE` is
answered `E_FS_INVAL`.

## Per-group layout

The layout follows from the persistent shard config
(`TPersistentFastShardConfig`): N = `NodesPerGroup` and M = the number of the
32KiB data page clusters, the largest multiple of 8 for which the whole layout
fits into `ExpectedGroupCapacity`. Each component is rounded up to
whole pages and starts with its format page. The components follow each other
in this order, and the data area starts at the first page cluster boundary
after the page allocator bitmap:

| Component | Slot size | Slots |
|-----------|-----------|-------|
| Superblock | 4KiB | 1 |
| Node table | 96 bytes | N, at most 512MiB |
| Name table | 48 bytes | N, at most 512MiB |
| Handle table | 40 bytes (handles) + 16 bytes (handle counts) | 10 * S + S |
| Lock table | 4KiB | N / 10, at most 256MiB |
| Session table | 1KiB | 32768 |
| Page index | 24 bytes | M + M / 16 |
| Page allocator bitmap | 1 bit | M |
| Data pages | 32KiB | M |

S is the number of the node table slots: N rounded up to whole pages, at most
512MiB worth of slots. The handle table holds 10 handles per node the node
table can hold.

All the metadata pages are pinned in the page store cache, so the metadata
size is also the memory the shard needs for them.

A shard is supposed to hold 1TiB of data. With `ExpectedGroupCapacity ==
1TiB`, `NodesPerGroup = ExpectedGroupCapacity / SizeToNodesRatio` (65536, the
way the service sets it) and `PageSize == 4KiB`, N == 16'777'216 and M ==
33'416'056, and the layout is:

| Component | Offset | Size | Slots |
|-----------|--------|------|-------|
| Superblock | 0 | 8KiB | 1 |
| Node table | 8KiB | 512MiB | 5'505'024 |
| Name table | 512MiB | 512MiB | 11'141'120 |
| Handle table | 1GiB | 2.14GiB | 55'050'318 + 5'505'024 |
| Lock table | 3.14GiB | 256MiB | 65'536 |
| Session table | 3.39GiB | 32MiB | 32'768 |
| Page index | 3.42GiB | 815.8MiB | 35'504'670 |
| Page allocator bitmap | 4.22GiB | 3.99MiB | 33'416'056 bits |
| Data pages | 4.22GiB | 1019.78GiB | 33'416'056 |

The metadata takes 4.22GiB, the data area takes the rest of the 1TiB. The
node and name tables reach their 512MiB caps, so the shard holds at most
5'505'024 nodes - a third of N - and the handle table is sized for them, not
for N. The handle table is the largest part of the metadata. The page index
grows with the data area by about 0.08% of it.

## Multiple groups

Each shard works on top of multiple storage groups. The data and metadata
of one inode are co-located inside a single group. Files that do not fit
into one group span several; writes to multiple groups are coordinated by the
shard in the following manner:

0. Choose the page ranges to allocate from other storage groups (in-memory
  operation in the shard)
1. Write a log-record to the journal of the group holding the inode stating the
  intent to allocate those page ranges.
2. Write the data to the selected page ranges marking them as allocated - one
  log-record per storage group, all sent in parallel. In the majority of the
  cases we'll only need to write to a single external group.
3. In parallel with the previous step: write a log-record to the storage group
  holding the inode to update the page index of this inode.
4. After steps 2 and 3 are done - ack to the client and schedule a background
  log-record to the storage group holding the inode to mark this write as
  committed. If the shard is restarted before completing this step then it
  should find the log-record written at step 1 in the log and either commit the
  operation (if it finds out that steps 2 and 3 have been completed) or rollback
  the operation and write a log-record stating that this operation was
  cancelled.

Steps 0 and 1 can be thought of as the "prepare" stage of a 2PC transaction.
Steps 2 and 3 can be thought of as the "commit" stage of a 2PC transaction.

V1 might actually end up having only one storage group per shard and omit the
need to implement this mechanism. We can simply allocate large devices - e.g.
4TiB per device. This way a single group will be able to store the amount of
data that we usually expect to store per shard.

## Diagram

![fastshard_shard_structures](../../../excalidraw/fastshard_shard_structures.svg)
