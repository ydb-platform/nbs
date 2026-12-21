#!/usr/bin/env bash

# YDB uses the existing 64 GiB RAM-backed block device /dev/ram0.
# Its capacity is configured outside YDB (for brd: rd_size=67108864 KiB).
# Never remove or truncate the block device as if it were a disk image file.
echo "File-based formatting is disabled: YDB uses /dev/ram0." >&2
echo "Provide a fresh RAM-backed device, then run ./initctl.sh initialize." >&2
exit 1
