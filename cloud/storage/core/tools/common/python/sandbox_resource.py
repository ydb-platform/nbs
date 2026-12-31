"""
In opensource builds the resources of FROM_SANDBOX are downloaded from the
urls listed in build/ext_mapping.conf.json. Nothing checks that a download is
complete, so a resource file may hold only the beginning of the resource.
"""

import collections
import fcntl
import http.client
import json
import logging
import stat
import time
import urllib.error
import urllib.request
from multiprocessing.pool import ThreadPool
from pathlib import Path
from typing import Iterator

import yatest.common as common

logger = logging.getLogger(__name__)

MAPPING_PATH = "build/ext_mapping.conf.json"
WORKERS = 16
CHUNK_SIZE = 32 * 1024 * 1024
ATTEMPTS = 5
RETRY_PERIOD = 5  # seconds
TIMEOUT = 60  # seconds


def _request_chunk(
        url: str,
        first: int,
        last: int,
        resource_size: int,
) -> bytes:
    request = urllib.request.Request(
        url,
        headers={"Range": f"bytes={first}-{last}"})

    with urllib.request.urlopen(request, timeout=TIMEOUT) as response:
        # anything else means that the server ignores Range or that the size
        # of the resource is not the expected one
        content_range = response.headers["Content-Range"]
        if content_range != f"bytes {first}-{last}/{resource_size}":
            raise RuntimeError(
                f"Unexpected response to the request of bytes {first}-{last} "
                f"of {url}, which is expected to be {resource_size} bytes: "
                f"status {response.status}, Content-Range {content_range}")

        # read() itself fails on a response that ends too early only if the
        # response has Content-Length
        chunk = response.read()
        if len(chunk) != last - first + 1:
            raise http.client.HTTPException(
                f"got {len(chunk)} bytes instead of {last - first + 1}")

        return chunk


def _download_chunk(
        url: str,
        first: int,
        last: int,
        resource_size: int,
) -> bytes:
    for attempt in range(ATTEMPTS):
        if attempt > 0:
            time.sleep(RETRY_PERIOD * attempt)

        try:
            return _request_chunk(url, first, last, resource_size)
        except (OSError, http.client.HTTPException) as e:
            logger.warning(
                "failed to download bytes %d-%d of %s: %r",
                first, last, url, e)
            error = e
            if isinstance(e, urllib.error.HTTPError):
                # it holds the response
                e.close()

    raise RuntimeError(
        f"Failed to download bytes {first}-{last} of {url}: {error!r}")


def _download_chunks(
        pool: ThreadPool,
        url: str,
        offset: int,
        resource_size: int,
) -> Iterator[bytes]:
    """
    Downloads the resource starting from the offset in chunks, each chunk with
    its own connection, and yields the chunks in order. At most WORKERS chunks
    are being downloaded or wait for their turn in memory at any moment.
    """

    chunks = collections.deque()

    for first in range(offset, resource_size, CHUNK_SIZE):
        last = min(first + CHUNK_SIZE, resource_size) - 1
        chunks.append(pool.apply_async(
            _download_chunk,
            (url, first, last, resource_size)))

        if len(chunks) == WORKERS:
            yield chunks.popleft().get()

    while chunks:
        yield chunks.popleft().get()


def complete_download(path: Path, url: str, expected_size: int):
    """
    Downloads the missing end of a partially downloaded file.

    The file is changed in place, because in a build directory it is a hard
    link to the build cache. So the cached resource gets repaired as well and
    the next builds do not get the broken file again.
    """

    # tests running in parallel may be completing the same file
    with path.open("rb") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)

        size = path.stat().st_size
        if size == expected_size:
            return

        logger.warning(
            "size of %s is %d instead of %d, downloading the rest from %s",
            path, size, expected_size, url)

        # a file that is too big is not a beginning of the resource
        offset = size if size < expected_size else 0

        # build results are read only
        mode = path.stat().st_mode
        path.chmod(mode | stat.S_IWUSR)
        try:
            with path.open("r+b") as file, ThreadPool(WORKERS) as pool:
                chunks = _download_chunks(pool, url, offset, expected_size)

                # The chunks are written in order, so the file stays a
                # beginning of the resource if the download gets interrupted.
                for chunk in chunks:
                    # A too big file is cut here: the first chunk has
                    # confirmed the size of the resource on the server.
                    file.seek(offset)
                    file.truncate()
                    file.write(chunk)
                    offset += len(chunk)
        finally:
            path.chmod(mode)


def repair_sandbox_resource(resource_id: str, path: Path, expected_size: int):
    """
    Completes the download of a FROM_SANDBOX resource if the size of its file
    in the build directory is wrong. For opensource builds only.
    """

    mapping = Path(common.source_path(MAPPING_PATH))
    url = json.loads(mapping.read_text())["resources"][resource_id]

    complete_download(path, url, expected_size)
