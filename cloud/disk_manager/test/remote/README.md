# Large filesystem remote test

The test creates a filesystem, resizes it, then deletes it. After Create and
Resize, it checks that Filestore reports the expected shard count and logical
filesystem size.

## Enable the test on devlab

Add this block to the existing runner config (`--test-config`):

```textproto
LargeFilesystemTest {
    CreateShardCount: 5000
    ResizeShardCount: 25000
    ShardAllocationUnit: 4398046511104
}
```

The runner uses the zone from the top-level `TestConfig`. Pass
`--nfs-client-config` for the same zone alongside the usual
`--disk-manager-client-config` and `--nbs-client-config`. The Filestore
client needs access to the `getfilesystemtopology` and `getstoragestats`
actions.

## How the runner calculates filesystem size

Disk Manager takes the total filesystem size in bytes for both Create and
Resize. To request a specific number of shards, the runner multiplies the
target shard count by `ShardAllocationUnit`.

Filestore uses its own `ShardAllocationUnit` to calculate how many shards to
create for that size. **Set the test value to match the effective setting on
the devlab Filestore servers.** The runner does not read or change the server
setting. If the values differ, the operation can succeed with the wrong
number of shards and the test will fail.

For example, with `ShardAllocationUnit` set to 4 TiB (4398046511104 bytes)
on both sides, the runner requests:

| Operation | Target shards | Total filesystem size |
| --- | ---: | ---: |
| Create | 5,000 | 20,000 TiB |
| Resize | 25,000 | 100,000 TiB |

Use a positive multiple of 4096 bytes for `ShardAllocationUnit`.
`CreateShardCount` must be positive and `ResizeShardCount` must be larger.

## Before running

- [Check the YDB path limit](#configuring-ydb-path-limits). For the 25K
  test on devlab, set `PathsLimit` to at least 30,000 and make sure at
  least 25,001 paths are free.
- Enable automatic sharding on the devlab Filestore servers. Check that
  `MinShardCount <= CreateShardCount` and `MaxShardCount >= ResizeShardCount`.
  For the 25K test, set `MaxShardManagementRequestsInFlight` to 1000.
- Check that `FilestoreControlRequestsTimeout` in Disk Manager's `NfsConfig`
  allows enough time for each operation. Devlab uses `15m`.
- Run only one instance of the test. It always uses the filesystem ID
  `DiskManagerRemoteTests_LargeFilesystem` in the `DiskManagerDataplaneRemoteTests`
  folder of the `DiskManagerRemoteTests` cloud.

With `PeriodicRunsEnabled: true`, the test runs after the regular disk tests
in every suite. The runner waits ten minutes between suites. Disk Manager
must clear deleted filesystem metadata before the next Create can reuse the
ID. Devlab sets `DeletedFilesystemExpirationTimeout` to `5m`. The default
of `30m` can block the next run.

## What the runner checks

- **Before Create**, the runner stops if Disk Manager still lists the ID in
  the test folder or Filestore reports that the main filesystem exists.
  If only the metadata remains, background cleanup may still be pending.
- **After Create and Resize**, the runner checks the shard count with
  `GetFileSystemTopology` and the size with `GetStorageStats`. It logs how
  long each call takes.
- **After Delete**, the runner calls `GetFileStoreInfo` for the main filesystem
  and the first and last shards listed after Resize. Each lookup must return
  a path-not-found error. Other shards might remain undetected.

The scenario has no separate deadline. A pending operation can block the
entire suite, so monitor suite completions. If the test fails, the runner
leaves cleanup to the operator. Check the Disk Manager operation and any
remaining filesystems before reusing the ID.

## Configuring YDB path limits

Each shard and the main filesystem need a separate path. For the example
above, check that `PathsLimit - PathsInside` is at least 25,001. A limit of
30,000 works if at most 4,999 paths are already in use.

### Check the effective limit

Run these Bash commands on a YDB node that also runs Filestore. Adjust
`--server-port` if needed. The example reads `SchemeShardDir` from the
running Filestore server and looks up that path in YDB Viewer.
Use the same YDB node for Viewer and the admin commands. Different clusters
can have identical Tablet and path IDs.

```bash
host=localhost
ydbd=/opt/ydb/bin/ydbd

describe_domain() {
    local domain
    domain=$(
        set -o pipefail
        filestore-client executeaction --server-port 9021 \
            --action getstorageconfig --input-json '{}' |
        jq -er '.SchemeShardDir'
    ) || return 1
    [[ -n "$domain" ]] || return 1

    curl -fsS --max-time 30 -G "http://$host:8765/viewer/json/describe" \
        --data-urlencode "path=$domain" \
        --data-urlencode 'children=false' \
        --data-urlencode 'ask_scheme_cache=never' |
    jq -e --arg path "$domain" '
        select(.Status == "StatusSuccess" and .Path == $path)
        | .PathDescription
        | .DomainDescription as $d
        | select(.Self.PathType == 4 and
                 .Self.SchemeshardId == $d.DomainKey.SchemeShard and
                 .Self.PathId == $d.DomainKey.PathId)
        | {tablet: .Self.SchemeshardId, path_id: .Self.PathId,
           limit: ($d.PathsLimit | tonumber),
           used: ($d.PathsInside | tonumber)}
        | .free = (.limit - .used)'
}

info=$(describe_domain) && echo "$info"
```

Stop if the command fails or prints no result. If there are enough free
paths, skip the rest of this section.

### Raise the limit on YDB 25.2

This one-time workaround requires YDB admin access. It writes directly to
the SchemeShard `SubDomains` table. Schedule a maintenance window because
restarting this Tablet can interrupt schema operations for other users.
The remote test never changes YDB settings.

First read the stored limit. It can differ from the effective limit if
someone has already updated the table.

```bash
tablet=$(jq -er '.tablet' <<< "$info")
path_id=$(jq -er '.path_id' <<< "$info")
admin=("$ydbd" -s "grpc://$host:2135" -d admin tablet "$tablet")
workdir=$(mktemp -d)
key="(let key '('('PathId (Uint64 '$path_id))))"

cat > "$workdir/read.mkql" <<EOF
(
  $key
  (let cols '('PathId 'PathsLimit))
  (return (AsList (SetResult 'row (SelectRow 'SubDomains key cols))))
)
EOF
"${admin[@]}" execute "$workdir/read.mkql"
```

Check for `status: SUCCESS` and the expected `PathId`. A null `PathsLimit`
means the subdomain uses the default. Choose a limit that covers the used
paths and the new filesystem. **Skip the write if the stored limit is
already high enough.** Never lower an existing limit.

```bash
target=30000
cat > "$workdir/raise.mkql" <<EOF
(
  $key
  (let paths '('PathsLimit (Uint64 '$target)))
  (return (AsList (UpdateRow 'SubDomains key '(paths))))
)
EOF
"${admin[@]}" execute "$workdir/raise.mkql"
"${admin[@]}" execute "$workdir/read.mkql"
```

Confirm both commands returned `status: SUCCESS` and the read shows the
intended limit. SchemeShard loads the stored limit at startup. If the
effective limit is still too low, restart the Tablet once:

```bash
"${admin[@]}" kill
```

Wait for SchemeShard to come back, then run `describe_domain` again.
Verify the Tablet and path IDs are unchanged and `free` is at least 25,001
before starting the test.
