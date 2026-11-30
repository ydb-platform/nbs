# Filestore command line tool for dumping and analyzing profile log

Profile log fills in three places:

* [Public API requests](https://github.com/ydb-platform/nbs/blob/main/cloud/filestore/libs/service/request.h) are partially filled [on execute](https://github.com/ydb-platform/nbs/blob/main/cloud/filestore/libs/server/server.cpp) in server and [on sending response](https://github.com/ydb-platform/nbs/blob/main/cloud/filestore/libs/server/server.cpp). It will be dumped to profile-log [on complete](https://github.com/ydb-platform/nbs/blob/main/cloud/filestore/libs/server/server.cpp). At the present time this approach is not used.

* On client-side (vhost) [public API](https://github.com/ydb-platform/nbs/blob/main/cloud/filestore/libs/service/request.h) requests are partially filled [on request forwarding](https://github.com/ydb-platform/nbs/blob/main/cloud/filestore/libs/storage/service/service_actor_forward.cpp) in service actor and [on request completion](https://github.com/ydb-platform/nbs/blob/main/cloud/filestore/libs/storage/service/service_actor_complete.cpp). It will be dumped to profile-log [on in-flight request completion](https://github.com/ydb-platform/nbs/blob/main/cloud/filestore/libs/storage/service/service_state.cpp). Only significant requests with filled additional fields will be dumped. This profile log can be found in ```/var/log/nfs/vhost-server.log``` on hosts.

* In tablet [private API](https://github.com/ydb-platform/nbs/blob/main/cloud/filestore/libs/storage/tablet/model/profile_log_events.h) requests are filled in several places. You can try to grep ```InitProfileLogRequestInfo``` and ```FinalizeProfileLogRequestInfo``` in ```cloud/filestore/libs/storage/tablet/*``` and find all the places. This profile log will be dumped to ```/var/log/nfs/nfs-profile.log``` on nfs-control svms.


## Common options

| Command line parameter | Data type | Description |
|:----------------------:|:---------:|-------------|
| ```--profile-log```    | String    | Path to NFS binary profile log; repeat for multiple files, or pass additional paths after it |
| ```--fs-id```          | String    | Filesystem Id, used to output events only for specified filesystem. |
| ```--node-id```        | ui64      | Node id (a.k.a. inode), output events which were applied to specified node id |
| ```--handle```         | ui64      | Handle id, output events which used specified handle id |
| ```--since```          | Timestamp | systemd-style timestamp, including ISO 8601 and relative times; output all events from this timestamp. Defaults to UTC. |
| ```--until```          | Timestamp | systemd-style timestamp, including ISO 8601 and relative times; output all events strictly before this timestamp. Defaults to UTC. |
| ```--grafana-range```  | JSON | Time range copied from Grafana, with string fields `from` and `to`; cannot be combined with `--since` or `--until` |
| ```--no-skip-files```  | Flag      | Disable time-based file skipping; false by default. Exact request filters still apply |

`--since` and `--until` also accept systemd-style timestamps such as `today`,
`now`, and `-2h`. An omitted timezone defaults to UTC, matching the original
ISO 8601 parsing and absolute timestamps in `--grafana-range`. Date-only,
time-only, and day keywords such as `today` also use UTC unless a timezone is
specified explicitly. For example, `2023-01-01T10:00:00` means
`2023-01-01T10:00:00Z` on every machine. Invalid `--since` or `--until` values
stop the command with an error. Use `--since=-2h` for two hours ago; a bare `2h`
is invalid. When both bounds are supplied, `--since` must be strictly earlier
than `--until`; empty and reversed ranges are rejected.

`--grafana-range` accepts absolute ISO 8601 timestamps and relative expressions
such as `now-15m`. Offsets support `s`, `m`, `h`, `d`, `w`, `M`, `Q`, and `y`.
Appending `/unit` rounds `from` to the start of that period and `to` to the start
of the next period (for example, the following midnight for `/d`). The `to`
bound is exclusive, so this includes every microsecond of the selected period.
Empty or reversed ranges are rejected.
Chained expressions keep Grafana's inclusive end-of-period values during
evaluation; rounded upper bounds become exclusive only after all operations.
The same units are supported for rounding. For example,
`--grafana-range='{"from":"now-1M/M","to":"now-1M/M"}'`
selects the previous calendar month, and `--grafana-range='{"from":"now/d","to":"now/d"}'`
selects today. Calendar arithmetic and rounding use UTC, with weeks starting
on Sunday. Fiscal quarter `/fQ` and fiscal year `/fy` rounding are also supported,
using a January fiscal-year start. Copied JSON does not carry Grafana's timezone,
week-start preference, or fiscal-year start month; copy absolute timestamps to
preserve ranges based on other settings.

## Multiple files and estimated time ranges

`dumpevents` and `findbytesaccess` always scan a single supplied file and apply
exact per-request time filters (`--since`/`--until` or `--grafana-range`) to
its contents.

With multiple files and either time bound set, the tool skips files outside the
range estimated from their first and last usable profile frames. It uses the
eventlog library to scan forward from the start and within a 64 KiB tail window,
doubling the window until a usable frame is found or the whole file is covered.
Healthy logs need only a prefix and tail scan; unusable boundaries may require
scanning the whole file. The minimum and maximum
request timestamps across both boundary frames supply the start and end.
Timestamps before 2000-01-01 UTC are excluded from these estimates. If no valid
timestamps are found, the bounds remain unknown. Stored records and exact
per-request filtering are unchanged.
Incomplete or corrupt boundary frames are ignored when estimating bounds. Files with unknown record bounds are retained.

Multiple files are sorted by detected record end time, oldest first. Unknown
bounds sort last. Ties keep command-line order within each group: option values
first, then positional paths. Boundary frames are probed once for sorting even
without time filters, and pruning reuses
those bounds. Single inputs are not probed. No times are inferred from filenames
or filesystem modification times.

Pass `--no-skip-files` to disable file skipping; sorting still probes bounds. Exact
per-request filters still apply. Use this when out-of-order records or damaged
boundary frames could make the estimated ranges incomplete:

```sh
./filestore-profile-tool dumpevents --no-skip-files --profile-log /var/log/nfs/nfs-vhost-profile.log* --since 2026-09-26T10:00:00Z --until 2026-09-26T11:00:00Z
```

## Options for particular commands

### DumpEvents

For regular files, pipes, and sockets, `dumpevents` estimates the dump size by
multiplying the selected logs' compressed file sizes by `DumpSizeMultiplier`.
The reserve is 10% of the estimated uncompressed dump size, capped at
`MaxDumpSpaceReserve`. [Disk-space constants](lib/dump_events.h)

The estimate uses filesystem metadata. Request filters apply during the dump.
With `--ignore-errors`, the estimate includes only inputs with known file sizes.

For regular-file output, the check reads free space on the output file's
filesystem using its open descriptor. For pipes and sockets, it checks `/`
and also reports free space in the current directory when it is on a
different filesystem.
The command reports free space on standard error and aborts if the
estimated dump would leave less than that reserve or if the dump size or
available space is unknown. Terminal output skips the check. Logs with no
input bytes exit successfully.

| Command line parameter | Data type | Description |
|:----------------------:|:---------:|-------------|
| ```--request-type```   | ui32      | Request type id, used to output requests only specified requests |
| ```--ignore-disk-space``` | Flag   | Skip the size estimate and free space check |

#### Possible event types

| Event id | Event name |
|:--------:|------------|
| 0        | Ping |
| 1        | CreateFileStore |
| 2        | DestroyFileStore |
| 3        | AlterFileStore |
| 4        | ResizeFileStore |
| 5        | DescribeFileStoreModel |
| 6        | GetFileStoreInfo |
| 7        | ListFileStores |
| 8        | CreateSession |
| 9        | DestroySession |
| 10       | PingSession |
| 11       | AddClusterNode |
| 12       | RemoveClusterNode |
| 13       | ListClusterNodes |
| 14       | AddClusterClients |
| 15       | RemoveClusterClients |
| 16       | ListClusterClients |
| 17       | UpdateCluster |
| 18       | StatFileStore |
| 19       | SubscribeSession |
| 20       | GetSessionEvents |
| 21       | ResetSession |
| 22       | CreateCheckpoint |
| 23       | DestroyCheckpoint |
| 24       | ResolvePath |
| 25       | CreateNode |
| 26       | UnlinkNode |
| 27       | RenameNode |
| 28       | AccessNode |
| 29       | ListNodes |
| 30       | ReadLink |
| 31       | SetNodeAttr |
| 32       | GetNodeAttr |
| 33       | SetNodeXAttr |
| 34       | GetNodeXAttr |
| 35       | ListNodeXAttr |
| 36       | RemoveNodeXAttr |
| 37       | CreateHandle |
| 38       | DestroyHandle |
| 39       | AcquireLock |
| 40       | ReleaseLock |
| 41       | TestLock |
| 42       | ReadData |
| 43       | WriteData |
| 44       | AllocateData |
| 45       | GetSessionEventsStream |
| 46       | StartEndpoint |
| 47       | StopEndpoint |
| 48       | ListEndpoints |
| 49       | KickEndpoint |
| 10001    | Flush |
| 10002    | FlushBytes |
| 10003    | Compaction |
| 10004    | Cleanup |
| 10005    | TrimBytes |
| 10006    | CollectGarbage |
| 10007    | DeleteGarbage |
| 10008    | ReadBlob |
| 10009    | WriteBlob |
| 10010    | AddBlob |
| 10011    | TruncateRange |

### FindBytesAccess

| Command line parameter | Data type | Description |
|:----------------------:|:---------:|-------------|
| ```--start```          | ui64      | Index of the first block of the interval |
| ```--count```          | ui64      | Quantity of blocks in interval |
| ```--block-size```     | ui32      | Block size (in bytes), default is 4096 bytes |

## Examples

* Print all **ReadLink** events for **filesystem=cga2vco9d6ofs7lb2md2** which touched **node-id=123** and **handle=456** since **2023-01-01T10:00:00** until **2023-01-01T11:00:00** from **~/vhost-profile.log**

```./filestore-profile-tool dumpevents --profile-log ~/vhost-profile.log --fs-id cga2vco9d6ofs7lb2md2 --node-id 123 --handle 456 --since "2023-01-01T10:00:00" --until "2023-01-01T11:00:00" --request-type 30```

* Print all events from **~/nfs-profile.log** from range **[128, 192)** with **block-size=8192**

```./filestore-profile-tool findbytesaccess --profile-log ~/nfs-profile.log --start 128 --count 64 --block-size 8192```
