# Fast shards in the local setup

Fastshard is the YDB-BlobStorage-free storage backend for file shards (see
[doc/filestore/design/storage/fastshard](../../doc/filestore/design/storage/fastshard/README.md)).
`bin/fastshard.sh` runs the local filestore setup ([README.md](README.md))
together with the NBS services fast shards store their data on. It manages
the services locally, the same way `initctl.sh` does.

## How it works

* A fast shard keeps its data on devices served by NBS disk agents, not in
  YDB.
* For a fast shard filestore service allocates these journalled
  devices through the NBS disk registry.
* There are two storage implementations for the fastshards: quorum and nonrepl.

## Prerequisites

* Linux 5.17 or newer; there is no fallback.
* the filestore and the NBS binaries are built, `setup` prepares the `bin`
  directory for both and keeps the data of the stand in `bin/tmp`:

```bash
./ya make --build=profile -- cloud/filestore/buildall cloud/blockstore/buildall
cd cloud/filestore/bin
./fastshard.sh setup
```

## Running

```bash
./fastshard.sh format initialize    # first run and after each format
./fastshard.sh create startendpoint # or mount

./fastshard.sh stop
./fastshard.sh start
```

* `format` wipes ydbd and the devices and lays out new ones
* `initialize` starts the services and returns when the devices are ready to
  be allocated, which takes about a minute
* `start` starts the services of an initialized stand; the filestores and
  their data stay in place
* `create` creates a filestore with fast shards

A stand made by `fastshard.sh` is started and stopped by `fastshard.sh`.

## Examples

The stand has 3 disk agents with 8 devices of 8GiB each, enough for the
default 40GiB filestore of either kind. `create` makes a `quorum_mirror`
filestore; for a non-replicated one:

```bash
FAST_SHARD_STORAGE_KIND=nonrepl ./fastshard.sh create startendpoint
```

A bigger filestore needs more devices on the disk agents. The devices are
sparse files, so disk space is taken only as data is written:

```bash
# 32 devices on each disk agent
DEVICE_COUNT=32 ./fastshard.sh format initialize

# 200GiB
BLOCK_COUNT=$((200 * 1024**3 / 4096)) ./fastshard.sh create startendpoint
```

The disk agent settings, the device size included, are in
`bin/nbs/nbs-disk-agent-N.txt`.

## Limitations

* A device returned by a destroyed filestore is not erased before it is
  allocated again. To get clean devices, start from `format`.
* `stop` and `start` work on the whole stand; there are no commands for a
  single service.

## Where to look

* logs in `bin/data`: `nbs-server-log.txt`, `disk-agent-N-log.txt` next to
  the filestore ones
* monitoring: filestore-server http://localhost:8767, NBS server
  http://localhost:8766/blockstore/service (the disk registry page lists the
  devices and who holds them), disk agents
  http://localhost:9100..9102/blockstore/disk_agent
