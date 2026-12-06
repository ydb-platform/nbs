import json

from copy_volume import (
    BLOCKSTORE_CLIENT,
    copy_disk,
    describe_disk,
    exec as run_client,
    get_disk_info,
    get_link_status,
    make_copy_info,
    parse_args,
    read_proto_response_code,
)

OVERLAY_MEDIA_KINDS = {"ssd", "hdd", "hybrid"}
E_NOT_FOUND = 0x80000006
SCHEME_PATH_DOES_NOT_EXIST = 0x80040002


def require_fresh_target(disk_id):
    # CreateVolume may reuse an existing disk and report success.
    request = (
        'Headers { ExactDiskIdMatch: true }\n'
        f'DiskId: {json.dumps(disk_id)}\n'
    )
    response = run_client(
        [BLOCKSTORE_CLIENT, 'DescribeVolume', '--proto', '--verbose', 'error'],
        request,
    )
    code = read_proto_response_code(response)
    if code in (E_NOT_FOUND, SCHEME_PATH_DOES_NOT_EXIST):
        return
    if code == 0:
        raise RuntimeError(f'Destination disk {disk_id} already exists')
    raise RuntimeError(f'Could not verify destination disk {disk_id}: {response}')


def main(opts):
    if not opts.disk_id:
        raise ValueError('--disk-id is required')

    described_disk = describe_disk(opts)
    config = described_disk["VolumeConfig"]
    base_disk_id = config.get("BaseDiskId")
    base_checkpoint_id = config.get("BaseDiskCheckpointId")
    if not base_disk_id or not base_checkpoint_id:
        raise ValueError(
            f'Source disk {opts.disk_id} must have a base disk and checkpoint'
        )

    src = get_disk_info(described_disk)
    dst = make_copy_info(src, opts)
    if (
        src["storageMediaKind"] not in OVERLAY_MEDIA_KINDS
        or dst["storageMediaKind"] not in OVERLAY_MEDIA_KINDS
    ):
        raise ValueError('Overlay copying requires SSD, HDD or Hybrid volumes')

    dst.update(baseDiskId=base_disk_id, baseDiskCheckpointId=base_checkpoint_id)
    if opts.apply:
        require_fresh_target(dst["diskId"])
    copy_disk(src, dst, opts, config.get("EncryptionDesc", {}))
    if opts.apply:
        get_link_status(src, dst)


if __name__ == '__main__':
    opts, _ = parse_args()
    main(opts)
