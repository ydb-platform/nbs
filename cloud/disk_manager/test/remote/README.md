# Large filesystem remote test

Add `LargeFilesystemTest` to the runner's `TestConfig` to run a Create → Resize → Delete cycle after the regular disk tests. Omit the section to leave the existing suite unchanged.

Add the following section to the runner's existing `TestConfig` textproto. Keep its required `ZoneID`, `ImageURL`, `ImageSize`, and `ImageCrc32` fields. Set `ZoneID` to the zone where the filesystem will be created.

```textproto
PeriodicRunsEnabled: true
LargeFilesystemTest {
    CreateShardCount: 5000
    ResizeShardCount: 25000
    ShardAllocationUnit: 4398046511104
    RunInterval: "1h"
}
```

| Field | Value and purpose |
| --- | --- |
| `CreateShardCount` | Expected number of ordinary shards after Create. Set to 5000 for the first devlab run. |
| `ResizeShardCount` | Expected number of ordinary shards after Resize. Must exceed `CreateShardCount`. |
| `ShardAllocationUnit` | Logical filesystem bytes per shard. Set this to `TStorageConfig.ShardAllocationUnit` loaded by the Filestore server serving `ZoneID`. This is not the physical disk space used by a shard, and this test field does not change the server setting. |
| `RunInterval` | Minimum delay after a periodic attempt finishes, including a failed attempt. Defaults to `1h`. |

With `PeriodicRunsEnabled: false`, the scenario runs once and ignores `RunInterval`.
In periodic mode the first run is eligible immediately. The runner checks the
interval when the regular tests reach this scenario. Other tests keep their
usual schedule with a ten-minute pause between suites. A skipped scenario
does not increment its success or failure counters.

The schedule is in memory. On the first attempt after startup, if only Disk
Manager metadata remains, the runner waits one interval before checking again.
Persistent metadata or a live filesystem fails the attempt. Choose an interval
longer than the deleted metadata retention period (30 minutes by default).
Use only one runner for the fixed ID.

Disk Manager's Create and Resize APIs accept filesystem size, not shard count. The runner calculates each size as `ShardCount * ShardAllocationUnit`, checks that it is divisible by the 4096-byte block size, then checks the actual shard topology and logical size after each operation.

The runner logs the durations of `GetFileSystemTopology` and `GetStorageStats` separately after Create and Resize.

Before Create, the runner checks the main path with `GetFileStoreInfo`. After Delete, it checks the main path and the first and last shard IDs from the topology returned after Resize. Only a path-not-found response confirms absence. This sample limits expected `E_NOT_FOUND` logs and can miss orphaned shards between the two sampled IDs.

The runner passes its existing `cloudID` (`DiskManagerRemoteTests`) and `folderID` (`DiskManagerDataplaneRemoteTests`) constants to `CreateFilesystem`. Disk Manager stores them in filesystem metadata and forwards them to Filestore.

The runner needs `--test-config`, `--disk-manager-client-config`, `--nbs-client-config`, and `--nfs-client-config`. The NFS config must point at the same zone as `ZoneID` and allow `getfilesystemtopology` and `getstoragestats` actions. The test uses the fixed filesystem ID `DiskManagerRemoteTests_LargeFilesystem` in `ZoneID`. It stops before Create if Disk Manager still has metadata for this ID or if Filestore already has the main filesystem. The pre-check reports whether the main filesystem is live in Filestore or only Disk Manager metadata remains. The latter may be a deleted-filesystem marker waiting for background cleanup; the listing API does not expose the metadata state.

The scenario has no separate deadline. A pending operation can block the
entire suite. Monitor suite completions to detect stalls. The runner does
not clean up the filesystem on failure. Check the operation and any remaining
resources before reusing the ID.

Before a devlab run, separately verify that automatic sharding is enabled, `MinShardCount <= CreateShardCount`, `MaxShardCount >= ResizeShardCount`, and `MaxShardManagementRequestsInFlight = 1000` on the Filestore server. Check `FilestoreControlRequestsTimeout` in the Disk Manager NFS client config. These server settings are not changed or read by the test.
