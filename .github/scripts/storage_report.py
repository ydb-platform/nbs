import json
import logging
import re
import shlex
from dataclasses import dataclass, field
from datetime import datetime, timezone
from functools import partial
from pathlib import Path

from jinja2 import Environment, FileSystemLoader

try:
    from .helpers import convert_size, get_s3_report_url
except ImportError:
    from helpers import convert_size, get_s3_report_url

LARGE_FILE_SIZE = 512 * 1024**2
ONE_GIB = 1024**3
RUN_LIMIT = 10
DELETE_BATCH_SIZE = 1000
UNSAFE_DELETE_XML = re.compile(r"[\x00-\x08\x0b-\x1f\ufffe\uffff]")


@dataclass
class RunUsage:
    workflow: str
    size: int = 0
    core_size: int = 0
    core_keys: list[str] = field(default_factory=list)
    large_files: list[tuple[str, int]] = field(default_factory=list)


def add_run_usage(runs, prefix, objects, *, exclude_indexes=False):
    for obj in objects:
        key = obj["Key"]
        parts = key[len(prefix) :].split("/", 2)
        if len(parts) != 3 or not re.fullmatch(r"[0-9]+", parts[1]):
            continue
        if exclude_indexes and key.endswith("/index.html"):
            continue
        workflow, run_id, _ = parts
        size = obj["Size"]
        if size == 0 and key.endswith("/"):
            continue
        run = runs.get(run_id)
        if run is None:
            run = runs[run_id] = RunUsage(workflow)
        run.size += size
        if size > LARGE_FILE_SIZE:
            run.large_files.append((key, size))
        if key.endswith(".core"):
            run.core_keys.append(key)
            run.core_size += size


def collect_run_usage(s3, bucket, repository, *, artifact_usage=None):
    prefixes = [(f"reports/{repository}/", False)]
    if artifact_usage is None:
        artifact_usage = {}
        prefixes.insert(0, (f"{repository}/", True))

    paginator = s3.get_paginator("list_objects_v2")
    for prefix, exclude_indexes in prefixes:
        for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
            add_run_usage(
                artifact_usage,
                prefix,
                page.get("Contents", []),
                exclude_indexes=exclude_indexes,
            )
    return artifact_usage


def cleanup_command(bucket, keys):
    batch_keys, single_keys = [], []
    for key in keys:
        # DeleteObjects uses XML, which normalizes carriage returns and rejects some controls.
        if UNSAFE_DELETE_XML.search(key):
            single_keys.append(key)
        else:
            batch_keys.append(key)

    batch_command = f"aws s3api delete-objects --bucket {shlex.quote(bucket)} --delete file:///dev/stdin"
    commands = []
    for offset in range(0, len(batch_keys), DELETE_BATCH_SIZE):
        batch = batch_keys[offset : offset + DELETE_BATCH_SIZE]
        payload = json.dumps(
            {"Objects": [{"Key": key} for key in batch], "Quiet": True}, indent=2
        )
        more_requests = offset + DELETE_BATCH_SIZE < len(batch_keys) or bool(
            single_keys
        )
        chain = " &&" if more_requests else ""
        # A quoted heredoc keeps large payloads out of argv and preserves literal keys.
        commands.append(
            f"{batch_command} <<'S3_DELETE_KEYS'{chain}\n{payload}\nS3_DELETE_KEYS"
        )

    for request_number, key in enumerate(single_keys, start=1):
        payload = shlex.quote(json.dumps({"Bucket": bucket, "Key": key}))
        chain = " &&" if request_number < len(single_keys) else ""
        commands.append(f"aws s3api delete-object --cli-input-json {payload}{chain}")
    return "\n".join(commands)


def render_storage_report(bucket, repository, website_suffix, github_server, runs):
    largest_runs = sorted(runs.items(), key=lambda item: (-item[1].size, item[0]))[
        :RUN_LIMIT
    ]
    rows = []
    for run_id, run in largest_runs:
        files = sorted(run.large_files, key=lambda file: (-file[1], file[0]))
        cleanup = [
            ("Core dumps only", sorted(run.core_keys)),
            ("Files over 512 MiB", [key for key, _ in files]),
            ("Files over 1 GiB", [key for key, size in files if size > ONE_GIB]),
        ]
        rows.append(
            {
                "id": run_id,
                "workflow": run.workflow,
                "size": run.size,
                "core_size": run.core_size,
                "core_count": len(run.core_keys),
                "files": files,
                "url": f"{github_server.rstrip('/')}/{repository}/actions/runs/{run_id}",
                "cleanup": [
                    (label, len(keys), cleanup_command(bucket, keys))
                    for label, keys in cleanup
                ],
            }
        )

    env = Environment(
        loader=FileSystemLoader(Path(__file__).with_name("templates")),
        autoescape=True,
    )
    env.filters["size"] = convert_size
    env.filters["object_url"] = partial(
        get_s3_report_url, bucket=bucket, website_suffix=website_suffix
    )
    return env.get_template("storage_report.html").render(
        repository=repository,
        bucket=bucket,
        runs=rows,
        run_count=len(runs),
        total_size=sum(run.size for run in runs.values()),
        timestamp=datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC"),
    )


def publish_storage_report(
    s3,
    bucket,
    repository,
    website_suffix,
    github_server,
    *,
    destination=None,
    artifact_usage=None,
):
    runs = collect_run_usage(s3, bucket, repository, artifact_usage=artifact_usage)
    html = render_storage_report(
        bucket, repository, website_suffix, github_server, runs
    )
    if destination is None:
        return html

    destination_bucket, key = destination
    s3.put_object(
        Bucket=destination_bucket,
        Key=key,
        Body=html.encode("utf-8"),
        ContentType="text/html; charset=utf-8",
        ACL="public-read",
    )
    logging.info("Published storage report to s3://%s/%s", destination_bucket, key)
    return get_s3_report_url(
        key, bucket=destination_bucket, website_suffix=website_suffix
    )
