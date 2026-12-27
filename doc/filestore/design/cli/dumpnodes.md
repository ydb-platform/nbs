# filestore-client dumpnodes

Dumps the ids and sizes of all files of a filesystem, tablet by tablet. Together with the block size it is enough to compute which files share a mixed blocks range (see [data_index.md](../storage/tablet/data_index.md)) and to model the blobs offline.

File names are not printed.

```
filestore-client dumpnodes --filesystem <id> | zstd > <id>.zst
```

### Mandatory parameters

`--filesystem <id>`

The main filesystem or a shard:

* For the main filesystem all its tablets are dumped, the shards are found automatically.
* For a shard only this shard is dumped. Use it to dump a sample of the shards, to dump several shards in parallel, or to skip the main tablet.

### Optional parameters

* `--page-size <bytes>`: max size of the names in one `ListNodes` response. Default is 65536.
* `--delay-ms <ms>`: delay after each `ListNodes` request. Default is 10. For a shard only the root is listed, so there are few requests. The main tablet needs at least one request for each directory if it stores data.

### Output

Tab-separated lines, the first column is the type of the line. For each tablet, the main one goes first:

| Line | Columns |
|---|---|
| `T` | tablet's filesystem id, block size, media kind |
| `S` | `getstoragestats` response as JSON, zero fields are omitted |
| `N` | node id, size in bytes. One line per regular file |
| `E` | tablet's filesystem id, `listed` or `nodata`, nodes, regular files, bytes of regular files, blocks of regular files and symlinks |

Notes:

* A tablet without an `E` line was not dumped completely, e.g. the command was interrupted.
* `nodata`: the tablet stores no data, so its nodes were not listed. This is the usual state of the main tablet of a sharded filesystem.
* `UsedBlocksCount` in `S` is the sum of the file and symlink sizes, each rounded up to blocks. If it differs from the blocks in `E`, the filesystem was modified during the dump, or some files are not reachable from the root of the tablet (e.g. unlinked files with open handles).
* `UsedBlocksCount` includes the holes of sparse files. If `MixedBlocksCount - GarbageBlocksCount` in `S` is much smaller, the files have holes. It is not the exact size of the live data and can be much larger than `UsedBlocksCount`: overwritten blocks are counted as garbage with a delay.
* A file with several hard links is printed once.
* The dump is not atomic. A file which is renamed during the dump can be missed or printed twice.
