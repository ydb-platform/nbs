# Large filesystem remote test

Add `LargeFilesystemTest` to the runner's `TestConfig` to execute one Create 5K shards → Resize 15K shards → Delete cycle. The presence of this section selects the large filesystem scenario. It does not run the regular disk suite or enter its 10-minute periodic loop. It rejects `PeriodicRunsEnabled: true`.

Add the following section to the runner's existing `TestConfig` textproto. Keep its required `ZoneID`, `ImageURL`, `ImageSize`, and `ImageCrc32` fields. Set `ZoneID` to the zone where the filesystem will be created.

```textproto
LargeFilesystemTest {
    FilesystemID: "<dedicated-fixed-id>"
    CreateShardCount: 5000
    ResizeShardCount: 15000
    ShardAllocationUnit: <active-filestore-shard-allocation-unit-in-bytes>
}
```

| Field | Value and purpose |
| --- | --- |
| `FilesystemID` | A fixed ID reserved for this test in `ZoneID`. Use the same ID on later runs, after Disk Manager has cleared the previous filesystem metadata. |
| `CreateShardCount` | Expected number of ordinary shards after Create. Set to 5000 for the first devlab run. |
| `ResizeShardCount` | Expected number of ordinary shards after Resize. Set to 15000 for the first devlab run. |
| `ShardAllocationUnit` | Logical filesystem bytes per shard. Set this to `TStorageConfig.ShardAllocationUnit` loaded by the Filestore server serving `ZoneID`. This is not the physical disk space used by a shard, and this test field does not change the server setting. |

Disk Manager's Create and Resize APIs accept filesystem size, not shard count. The runner calculates each size as `ShardCount * ShardAllocationUnit`, checks that it is divisible by the 4096-byte block size, then checks the actual shard topology and logical size after each operation.

The runner passes its existing `cloudID` (`DiskManagerRemoteTests`) and `folderID` (`DiskManagerDataplaneRemoteTests`) constants to `CreateFilesystem`. Disk Manager stores them in filesystem metadata and forwards them to Filestore.

The runner needs `--test-config`, `--disk-manager-client-config`, and `--nfs-client-config`; it does not need `--nbs-client-config` in this mode. The NFS config must point at the same zone as `ZoneID` and allow `getfilesystemtopology` and `getstoragestats` actions. The test stops before Create if Disk Manager still has metadata for the fixed ID or if Filestore already has the main filesystem. After Delete, Disk Manager may retain a tombstone until its background cleanup runs; a repeated run with the same ID must wait for that cleanup.

Before a devlab run, separately verify that automatic sharding is enabled, `MaxShardCount >= ResizeShardCount`, `MaxShardManagementRequestsInFlight = 1000` on the Filestore server, and `ShardManagementRequestTimeout = "60m"` in the Disk Manager NFS client config. These server settings are not changed or read by the test. Run this mode through a separate one-shot job; any future daily schedule needs an external overlap guard. The test has not been run on devlab yet.
