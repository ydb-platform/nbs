#!/usr/bin/env bash
source ./prepare_binaries.sh || exit 1

suffix=${NBS_CELL_SUFFIX:-}
for arg in "$@"; do
    case "$arg" in
        --cell2)
            run_in_cell2 "$@"
            ;;
        -h|--help)
            echo "Usage: ./7-make-disks.sh [--cell2]"
            echo "Create the example disks in cell-1, or in cell-2 with a -cell2 suffix."
            echo "The set includes base0, its checkpoint, and overlay0."
            exit 0
            ;;
        *)
            echo "Unknown argument: $arg" >&2
            exit 1
            ;;
    esac
done

require_bins "$BLOCKSTORE_CLIENT_BIN" || exit 1

blockstore-client CreatePlacementGroup --group-id="pg-part${suffix}" --placement-strategy=partition --partition-count=4
blockstore-client CreatePlacementGroup --group-id="pg-spread${suffix}" --placement-strategy=spread

blockstore-client CreateVolume --disk-id="nrd1${suffix}" --storage-media-kind nonreplicated --blocks-count=262144 --block-size=4096 --cloud-id=cloud --folder-id=folder --placement-group-id="pg-spread${suffix}"
blockstore-client CreateVolume --disk-id="nrd2${suffix}" --storage-media-kind nonreplicated --blocks-count=262144 --block-size=8192 --cloud-id=cloud --folder-id=folder --placement-group-id="pg-part${suffix}" --placement-partition-index=1
blockstore-client CreateVolume --disk-id="mrr1${suffix}" --verbose error --storage-media-kind mirror3 --blocks-count=262144 --cloud-id=cloud --folder-id=folder
blockstore-client CreateVolume --disk-id="ssd1${suffix}" --verbose error --storage-media-kind ssd --blocks-count=262144 --cloud-id=cloud --folder-id=folder
blockstore-client CreateVolume --disk-id="ssd2${suffix}" --verbose error --storage-media-kind ssd --blocks-count=262144 --partitions-count=2 --cloud-id=cloud --folder-id=folder
blockstore-client CreateVolume --disk-id="hdd1${suffix}" --verbose error --storage-media-kind hybrid --blocks-count=262144 --cloud-id=cloud --folder-id=folder
blockstore-client CreateVolume --disk-id="lcl1${suffix}" --storage-media-kind local --blocks-count=262144 --cloud-id=cloud --folder-id=folder
blockstore-client CreateVolume --disk-id="lcl2${suffix}" --storage-media-kind local --blocks-count=262144 --cloud-id=cloud --folder-id=folder --encryption-mode=aes-xts --encryption-key-path=encryption-key.txt

base_disk_id="base0${suffix}"
overlay_disk_id="overlay0${suffix}"
checkpoint_id=base-cp
blocks_count=262144
block_size=4096

base_response=$(blockstore-client CreateVolume --proto --verbose error <<EOF
Headers { ExactDiskIdMatch: true }
DiskId: "$base_disk_id"
BlocksCount: $blocks_count
BlockSize: $block_size
StorageMediaKind: STORAGE_MEDIA_SSD
TabletVersion: 1
CloudId: "cloud"
FolderId: "folder"
IsSystem: true
EOF
) || exit 1
# Proto mode returns the RPC status in the response body.
if [[ $base_response =~ Code:[[:space:]]*([0-9]+) ]] &&
    (( BASH_REMATCH[1] & 0x80000000 )); then
    printf '%s\n' "$base_response" >&2
    exit 1
fi

blockstore-client CreateCheckpoint --disk-id="$base_disk_id" \
    --checkpoint-id="$checkpoint_id" --verbose error || exit 1
blockstore-client CreateVolume --disk-id="$overlay_disk_id" \
    --storage-media-kind=ssd --blocks-count="$blocks_count" \
    --block-size="$block_size" --cloud-id=cloud --folder-id=folder \
    --base-disk-id="$base_disk_id" --base-disk-checkpoint-id="$checkpoint_id" \
    --verbose error
