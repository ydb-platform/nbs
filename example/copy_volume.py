#!/usr/bin/env python3

import base64
import json
import optparse
import os
import re
import subprocess as sp
import time
from functools import lru_cache
from pathlib import Path

EXAMPLE_DIR = Path(__file__).resolve().parent
CELLS_CONFIG = Path('nbs/nbs-cells.txt')
CLIENTS = {
    'cell-1': './blockstore-client.sh',
    'cell-2': './blockstore-client_cell2.sh',
}
NO_ENCRYPTION = 0
ENCRYPTION_AES_XTS = 1
E_NOT_FOUND = 0x80000006
SCHEME_PATH_DOES_NOT_EXIST = 0x80040002
OVERLAY_MEDIA_KINDS = {'ssd', 'hdd', 'hybrid'}

MEDIA_KINDS = {
    1: 'ssd',
    2: 'hybrid',
    3: 'hdd',
    4: 'nonreplicated',
    5: 'mirror2',
    6: 'local',
    7: 'mirror3',
    8: 'hdd_nonrepl',
    9: 'hdd_local',
}

MEDIA_KIND_IDS = {
    **{name: kind for kind, name in MEDIA_KINDS.items()},
    'ssd_nonrepl': 4,
    'ssd_mirror2': 5,
    'ssd_local': 6,
    'ssd_mirror3': 7,
    'ssd_direct_mirror3of5_group': 10,
    'ssd-direct-mirror3of5-group': 10,
}


def parse_args():
    parser = optparse.OptionParser()
    parser.add_option('--disk-id', help='Logical ID of the source disk')
    parser.add_option(
        '--target-cell-id', type='choice', choices=list(CLIENTS),
        help='Destination cell (cell-1 or cell-2). Defaults to the source cell',
    )
    parser.add_option('--new-type')
    parser.add_option(
        '--full-copy', default=False, action='store_true',
        help='Copy all blocks into a target without a base disk',
    )
    parser.add_option(
        '--apply', default=False, action='store_true',
        help='Start the transfer. NBS deletes the source after handover.',
    )
    opts, args = parser.parse_args()
    if not opts.disk_id:
        parser.error('--disk-id is required')
    if opts.target_cell_id and not CELLS_CONFIG.is_file():
        parser.error(f'Missing {CELLS_CONFIG}. Run prepare_cells.py from example/')
    return opts, args


@lru_cache(maxsize=1)
def local_cell_id():
    # A standalone example can still copy locally without a cells config.
    if not CELLS_CONFIG.is_file():
        return os.environ.get('NBS_CELL', 'cell-1')

    # prepare_cells.py indents the peer's CellId inside the Cells block.
    match = re.search(r'^CellId:\s*"([^"]+)"', CELLS_CONFIG.read_text(), re.MULTILINE)
    if not match or match[1] not in CLIENTS:
        raise RuntimeError(f'Cannot determine the local cell from {CELLS_CONFIG}')
    return match[1]


def exec(cmd, request=None):
    # run-cell2.sh sets a port override that belongs only to its own cell.
    env = os.environ.copy()
    if cmd[0] != CLIENTS[local_cell_id()]:
        env.pop('NBS_CLIENT_PORT', None)
    result = sp.run(
        cmd, cwd=EXAMPLE_DIR, env=env, input=request,
        stdout=sp.PIPE, stderr=sp.STDOUT, encoding='utf-8')
    if result.returncode != 0:
        raise RuntimeError(
            f'Command failed with exit code {result.returncode}: {result.stdout}')
    return result.stdout


def execAction(cell_id, action, input):
    cmd = [
        CLIENTS[cell_id],
        'ExecuteAction',
        '--action={}'.format(action),
        '--input-bytes={}'.format(json.dumps(input))
    ]
    print(cmd)
    allLines = exec(cmd)
    for line in allLines.split('\n'):
        try:
            return json.loads(line)
        except Exception as e:
            continue
    raise Exception('Failed to execute action {}' + action)


def translate_media_kind(media_kind):
    if media_kind not in MEDIA_KINDS:
        raise ValueError(f'Unknown media kind {media_kind}')
    return MEDIA_KINDS[media_kind]


def describe_disk(cell_id, disk_id):
    input = {"DiskId": disk_id, "ExactDiskIdMatch": False}
    return execAction(cell_id, 'DescribeVolume', input)


def get_disk_info(described_disk):
    volume_config = described_disk['VolumeConfig']
    diskId = volume_config['DiskId']
    cloudId = volume_config['CloudId']
    folderId = volume_config['FolderId']
    blockSize = int(volume_config['BlockSize'])
    storageMediaKind = translate_media_kind(volume_config['StorageMediaKind'])
    placementGroupId = volume_config['PlacementGroupId']
    if 'PlacementPartitionIndex' in volume_config:
        placementPartitionIndex = volume_config['PlacementPartitionIndex']
    else:
        placementPartitionIndex = ''

    blockCount = 0
    for partition in volume_config['Partitions']:
        blockCount += int(partition['BlockCount'])

    r = dict()
    r["diskId"] = diskId
    r["cloudId"] = cloudId
    r["folderId"] = folderId
    r["blockSize"] = blockSize
    r["blockCount"] = blockCount
    r["storageMediaKind"] = storageMediaKind
    r["tabletVersion"] = volume_config.get("TabletVersion") or 1
    r["placementGroupId"] = placementGroupId
    r["placementPartitionIndex"] = placementPartitionIndex
    return r


def make_copy_info(volume, opts):
    copy = volume.copy()

    copy["cellId"] = opts.target_cell_id or volume["cellId"]
    diskId = volume["diskId"]
    if copy["cellId"] != volume["cellId"]:
        # Describe may resolve a logical ID to its physical -copy volume.
        diskId = opts.disk_id
    elif diskId.endswith("-copy"):
        diskId = volume["diskId"][:-5]
    else:
        diskId += "-copy"
    copy["diskId"] = diskId

    if opts.new_type is not None:
        copy["storageMediaKind"] = opts.new_type

    if copy["storageMediaKind"] != "nonreplicated":
        copy["placementGroupId"] = ""
        copy["placementPartitionIndex"] = ""

    return copy


def read_proto_response_code(response):
    match = re.search(r'^Error\s*\{\s*Code:\s*(\d+)', response, re.MULTILINE)
    return int(match.group(1)) if match else 0


def require_fresh_target(dst, cross_cell):
    disk_id = dst["diskId"]
    # In another cell both L and L-copy must be free. In the same cell
    # looking up L by alias could find our own source L-copy.
    headers = '' if cross_cell else 'Headers { ExactDiskIdMatch: true }\n'
    request = headers + f'DiskId: {json.dumps(disk_id)}\n'
    response = exec(
        [CLIENTS[dst["cellId"]], 'DescribeVolume', '--proto', '--verbose', 'error'],
        request,
    )
    code = read_proto_response_code(response)
    if code in (E_NOT_FOUND, SCHEME_PATH_DOES_NOT_EXIST):
        return
    if code == 0:
        raise RuntimeError(f'Destination disk {dst["cellId"]}/{disk_id} already exists')
    raise RuntimeError(f'Could not verify destination disk {disk_id}: {response}')


def create_disk(dst, tags, apply, source_encryption):
    mode = source_encryption.get("Mode", NO_ENCRYPTION)
    if mode not in (NO_ENCRYPTION, ENCRYPTION_AES_XTS):
        raise ValueError(f'Copying disks with encryption mode {mode} is unsupported')

    media_kind = dst["storageMediaKind"]
    if mode == ENCRYPTION_AES_XTS:
        if media_kind not in MEDIA_KIND_IDS:
            raise ValueError(f'Unknown media kind {media_kind}')
        media_kind = MEDIA_KIND_IDS[media_kind]

    fields = [
        ("DiskId", "disk-id", dst["diskId"]),
        ("StorageMediaKind", "storage-media-kind", media_kind),
        ("BlocksCount", "blocks-count", dst["blockCount"]),
        ("BlockSize", "block-size", dst["blockSize"]),
        ("FolderId", "folder-id", dst["folderId"]),
        ("CloudId", "cloud-id", dst["cloudId"]),
        ("TabletVersion", "tablet-version", dst["tabletVersion"]),
        ("TagsStr", "tags", tags),
    ]
    if "baseDiskId" in dst:
        fields.extend([
            ("BaseDiskId", "base-disk-id", dst["baseDiskId"]),
            (
                "BaseDiskCheckpointId",
                "base-disk-checkpoint-id",
                dst["baseDiskCheckpointId"],
            ),
        ])
    if dst["placementGroupId"] != '':
        fields.append(("PlacementGroupId", "placement-group-id", dst["placementGroupId"]))
    if dst["placementPartitionIndex"] != '':
        fields.append((
            "PlacementPartitionIndex",
            "placement-partition-index",
            int(dst["placementPartitionIndex"]),
        ))

    cmd = [CLIENTS[dst["cellId"]], 'CreateVolume']
    if mode == NO_ENCRYPTION:
        cmd.extend(f'--{flag}={value}' for _, flag, value in fields)
        print(cmd)
        if apply:
            exec(cmd)
        return

    cmd.extend(['--proto', '--verbose', 'error'])
    request = ''.join(
        f'{field}: {json.dumps(value, ensure_ascii=False)}\n'
        for field, _, value in fields
    )
    source_key_hash = source_encryption.get("KeyHash") or ""
    request += 'EncryptionSpec { Mode: ENCRYPTION_AES_XTS'
    if source_key_hash:
        # DescribeVolume returns bytes as base64. Protobuf text takes raw bytes.
        digest = base64.b64decode(source_key_hash, validate=True)
        encoded = ''.join(f'\\{byte:03o}' for byte in digest)
        request += f' KeyHash: "{encoded}"'
    request += ' }\n'

    print(cmd)
    if not apply:
        print(request, end='')
        return

    response = exec(cmd, request)
    # Proto mode reports RPC errors in the response despite exiting zero.
    if read_proto_response_code(response) & (1 << 31):
        raise RuntimeError(f'CreateVolume failed for {dst["diskId"]}: {response}')

    # CreateVolume may reuse an existing disk without comparing encryption.
    actual = execAction(dst["cellId"], 'DescribeVolume', {
        "DiskId": dst["diskId"], "ExactDiskIdMatch": True,
    })["VolumeConfig"].get("EncryptionDesc", {})
    if actual.get("Mode") != ENCRYPTION_AES_XTS:
        raise RuntimeError(f'Destination disk {dst["diskId"]} must use AES-XTS')
    if (actual.get("KeyHash") or "") != source_key_hash:
        raise RuntimeError(f'Destination disk {dst["diskId"]} has a different key hash')


def copy_disk(src, dst, opts, source_encryption):
    source_id = src["diskId"]
    link_cmd = [
        CLIENTS[src["cellId"]],
        'CreateVolumeLink',
        '--leader-disk-id={}'.format(src["diskId"]),
        '--follower-disk-id={}'.format(dst["diskId"]),
    ]
    cross_cell = src["cellId"] != dst["cellId"]
    if cross_cell:
        source_id = f'{src["cellId"]}/{source_id}'
        link_cmd.append(f'--follower-cell-id={dst["cellId"]}')

    if opts.apply:
        # Older clients cannot link a remote target. Check before creating it.
        if cross_cell:
            help_text = exec([CLIENTS[src["cellId"]], 'CreateVolumeLink', '--help'])
            if '--follower-cell-id' not in help_text:
                raise RuntimeError('CreateVolumeLink requires --follower-cell-id support')
        if cross_cell or "baseDiskId" in dst:
            require_fresh_target(dst, cross_cell)

    create_disk(dst, f'source-disk-id={source_id}', opts.apply, source_encryption)
    print(link_cmd)
    if opts.apply:
        exec(link_cmd)


def get_link_status(src, dst):
    input = {"LeaderDiskId": src["diskId"], "FollowerDiskId": dst["diskId"]}
    if src["cellId"] != dst["cellId"]:
        input.update(LeaderCellId=src["cellId"], FollowerCellId=dst["cellId"])
    while True:
        status = execAction(src["cellId"], 'GetLinkStatus', input)
        print(status)

        if status["Status"] == "LINK_STATUS_COMPLETED" \
                or status["Status"] == "LINK_STATUS_ERROR" \
                or status["Status"] == "LINK_STATUS_NOT_FOUND":
            break
        time.sleep(2)


def main(opts):
    cell_id = local_cell_id()
    described_disk = describe_disk(cell_id, opts.disk_id)
    config = described_disk["VolumeConfig"]
    src = get_disk_info(described_disk)
    src["cellId"] = cell_id
    dst = make_copy_info(src, opts)

    base_disk_id = config.get("BaseDiskId")
    if base_disk_id and not opts.full_copy:
        base_checkpoint_id = config.get("BaseDiskCheckpointId")
        if not base_checkpoint_id:
            raise ValueError(f'Source disk {src["diskId"]} has no base checkpoint')
        if (
            src["storageMediaKind"] not in OVERLAY_MEDIA_KINDS
            or dst["storageMediaKind"] not in OVERLAY_MEDIA_KINDS
        ):
            raise ValueError('Overlay copying requires SSD, HDD or Hybrid volumes')

        dst.update(baseDiskId=base_disk_id, baseDiskCheckpointId=base_checkpoint_id)

    print(src)
    print(dst)
    copy_disk(src, dst, opts, config.get("EncryptionDesc", {}))
    if opts.apply:
        get_link_status(src, dst)


if __name__ == '__main__':
    opts, args = parse_args()
    main(opts)
