#!/usr/bin/env python3
import contextlib
import boto3
import re
import os
import logging
import argparse
import json
from urllib.parse import unquote_plus
from concurrent.futures import ThreadPoolExecutor
from functools import partial
from jinja2 import Environment, FileSystemLoader
from datetime import datetime, timedelta, timezone

try:
    from .helpers import convert_size, parse_s3_path, set_logging_level, ttl_to_seconds
    from .storage_report import add_run_usage, publish_storage_report
except ImportError:
    from helpers import convert_size, parse_s3_path, set_logging_level, ttl_to_seconds
    from storage_report import add_run_usage, publish_storage_report

FORCE_TEXT_PLAIN_PATTERNS = (
    r".*stdout.*",
    r".*stderr.*",
    r".*\.log",
    r".*\.out",
    r".*\.err",
    r".*\.trace",
    r".*\.jsonl",
    r".*\.backtrace",
    r".*\.args",
)


def list_files(client, bucket, prefix):
    paginator = client.get_paginator("list_objects_v2")
    dirs, objects = [], []
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix, Delimiter="/"):
        dirs.extend(page.get("CommonPrefixes", []))
        objects.extend(page.get("Contents", []))
    return dirs, objects


def list_files_for_deletion(s3, bucket, prefix, ttl_config, now):
    logging.debug(f"Looking for files in {bucket}/{prefix} for deletion")
    files_to_delete = set()
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix, Delimiter="/"):
        dirs = page.get("CommonPrefixes", [])
        files = [
            content
            for content in page.get("Contents", [])
            if not content["Key"].endswith("/")
        ]
        for f in files:
            key = f["Key"]
            last_modified = f["LastModified"]
            ttl = get_ttl_for_prefix(prefix, ttl_config)
            if ttl and now - last_modified > timedelta(seconds=ttl):
                logging.info(
                    f"File {key} has expired and will be deleted {now}-{last_modified} > {timedelta(seconds=ttl)}"
                )
                files_to_delete.add(key)
            # we are deleting them because if we will make proper logic to delete them,
            # it will add a lot of complexity and we will add them regardless in the future
            if key.endswith("/index.html"):
                files_to_delete.add(key)
                logging.info(
                    f"Found index.html file in {bucket}/{prefix}, will delete preemptively"
                )

        return [d["Prefix"] for d in dirs], files_to_delete


def generate_absolute_url(bucket, key, website_suffix):
    return f"https://{bucket}.{website_suffix}/{key}"


def get_ttl_for_prefix(prefix, ttl_config):
    logging.debug(f"Looking for TTL for prefix {prefix}")
    for ttl_dir in ttl_config:
        if ttl_dir in prefix.split("/"):
            logging.debug(f"TTL found for prefix {prefix}: {ttl_config[ttl_dir]}")
            return ttl_config[ttl_dir]
    logging.debug(f"No TTL found for prefix {prefix}, skipping")
    return False


def ensure_content_type(
    s3, bucket, key, filename_patterns, content_type, apply_changes
):
    if not any(
        re.fullmatch(pattern, os.path.basename(key)) for pattern in filename_patterns
    ):
        return

    try:
        head = s3.head_object(Bucket=bucket, Key=key)
        current_ct = head.get("ContentType")

        if current_ct == content_type:
            return

        if apply_changes:
            s3.copy_object(
                Bucket=bucket,
                Key=key,
                CopySource={"Bucket": bucket, "Key": key},
                ContentType=content_type,
                MetadataDirective="REPLACE",
            )
            logging.info(f"Updated Content-Type to {content_type}: {key}")
        else:
            logging.info(
                f"Dry-run: Would update Content-Type to {content_type}: {key} (was {current_ct})"
            )
    except Exception as e:
        logging.error(f"Failed to update Content-Type for {key}: {e}")


def generate_index_html(
    bucket, files, dirs, current_prefix, website_suffix, ttl_config, now
):
    # Setup Jinja environment
    env = Environment(
        loader=FileSystemLoader(os.path.join(os.path.dirname(__file__), "templates"))
    )
    template = env.get_template("index.html")

    # Prepare data
    entries = []
    if current_prefix != "":
        parent_dir = os.path.dirname(current_prefix.rstrip("/"))
        if parent_dir != "":
            parent_dir += "/"
        url = generate_absolute_url(bucket, parent_dir, website_suffix) + "index.html"
        entries.append(
            {
                "name": "../",
                "url": url,
                "type": "directory",
                "date": "",
                "size": "",  # Directories don't have a size
            }
        )

    ttl = get_ttl_for_prefix(current_prefix, ttl_config)

    for d in dirs:
        dir_name = d["Prefix"]
        if dir_name != current_prefix:
            dir_url = generate_absolute_url(
                bucket, unquote_plus(dir_name), website_suffix
            )
            dir_url = dir_url + "index.html"

            entries.append(
                {
                    "name": os.path.basename(dir_name[:-1]) + "/",
                    "url": dir_url,
                    "type": "directory",
                    "date": "",
                    "size": "",  # Directories don't have a size
                }
            )
    for f in files:
        file_key = f["Key"]
        if file_key != current_prefix + "index.html":
            file_url = generate_absolute_url(
                bucket, unquote_plus(file_key), website_suffix
            )
            file_date = datetime.fromtimestamp(f["LastModified"].timestamp()).strftime(
                "%Y-%m-%d %H:%M:%S"
            )
            expiry_date = f["LastModified"] + timedelta(seconds=ttl)
            expiry_date_str = expiry_date.strftime("%Y-%m-%d %H:%M:%S")
            file_size = convert_size(f["Size"])
            entries.append(
                {
                    "name": os.path.basename(file_key),
                    "url": file_url,
                    "type": "file",
                    "expiry_date": expiry_date_str if ttl else "",
                    "is_expired": now > expiry_date if ttl else False,
                    "date": file_date,
                    "size": file_size,
                }
            )

    # Render template
    current_timestamp = now.strftime("%Y-%m-%d %H:%M:%S")
    return template.render(
        entries=entries, directory=current_prefix, timestamp=current_timestamp
    )


def upload_index_html(s3, bucket, prefix, html_content):
    try:
        s3.put_object(
            Body=html_content,
            Bucket=bucket,
            Key=os.path.join(prefix, "index.html"),
            ContentType="text/html",
        )
        logging.info(f"Successfully uploaded index.html to {bucket}/{prefix}")
    except Exception as e:
        logging.error(f"Error uploading index.html to {bucket}/{prefix}: {e}")


def process_directory(
    s3,
    bucket,
    prefix,
    website_suffix,
    ttl_config,
    now,
    apply_changes,
    *,
    collect_usage=False,
):
    dirs, objects = list_files(s3, bucket, prefix)
    files = [obj for obj in objects if not obj["Key"].endswith("/")]

    for f in files:
        key = f["Key"]
        ensure_content_type(
            s3, bucket, key, FORCE_TEXT_PLAIN_PATTERNS, "text/plain", apply_changes
        )

    # Filter out the 'index.html' file if present
    files_without_index = [
        file for file in files if not file["Key"].endswith("index.html")
    ]

    if not dirs and not files_without_index:
        # The directory is empty (or only contains 'index.html'), so delete 'index.html' if it exists
        with contextlib.suppress(s3.exceptions.NoSuchKey):
            if apply_changes:
                s3.delete_object(Bucket=bucket, Key=os.path.join(prefix, "index.html"))
                logging.info(f"Removed 'index.html' from empty directory: {prefix}")
            else:
                logging.info(
                    f"Dry-run: Would remove 'index.html' from empty directory: {prefix}"
                )
    else:
        # The directory is not empty, generate/update 'index.html'
        html_content = generate_index_html(
            bucket, files, dirs, prefix, website_suffix, ttl_config, now
        )
        if apply_changes:
            upload_index_html(s3, bucket, prefix, html_content)
        else:
            logging.info(f"Dry-run: Would upload index.html to {bucket}/{prefix}")
    return [d["Prefix"] for d in dirs], objects if collect_usage else []


def batch_delete_files(s3, bucket, files_to_delete, batch_size, apply_changes):
    while files_to_delete:
        batch = files_to_delete[:batch_size]
        delete_objects = [{"Key": key} for key in batch]

        if apply_changes:
            s3.delete_objects(Bucket=bucket, Delete={"Objects": delete_objects})
            logging.info(f"Deleted {len(batch)} objects")
        else:
            logging.info(
                f"Dry-run: Would delete {len(batch)} objects: {delete_objects}"
            )

        files_to_delete = files_to_delete[batch_size:]


def main(
    s3,
    bucket_name,
    base_prefix,
    website_suffix,
    ttl_config,
    now,
    max_workers,
    remove_expired,
    generate_indexes,
    batch_size,
    apply_changes,
    *,
    generate_storage_report=False,
    storage_report_destination=None,
):
    if remove_expired:
        files_for_deletion = []
        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            futures = {
                executor.submit(
                    list_files_for_deletion,
                    s3,
                    bucket_name,
                    base_prefix,
                    ttl_config,
                    now,
                )
            }
            while futures:
                done, futures = futures, set()
                for future in done:
                    new_prefixes, files_for_deletion_result = future.result()
                    files_for_deletion.extend(files_for_deletion_result)
                    for new_prefix in new_prefixes:
                        futures.add(
                            executor.submit(
                                list_files_for_deletion,
                                s3,
                                bucket_name,
                                new_prefix,
                                ttl_config,
                                now,
                            )
                        )

        logging.info(f"Files for deletion: {files_for_deletion}")
        batch_delete_files(
            s3, bucket_name, files_for_deletion, batch_size, apply_changes
        )

    artifact_usage = {} if generate_indexes and generate_storage_report else None
    if generate_indexes:
        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            index_directory = partial(
                process_directory,
                s3,
                bucket_name,
                website_suffix=website_suffix,
                ttl_config=ttl_config,
                now=now,
                apply_changes=apply_changes,
                collect_usage=generate_storage_report,
            )
            futures = {executor.submit(index_directory, base_prefix)}
            while futures:
                done, futures = futures, set()
                for future in done:
                    new_prefixes, objects = future.result()
                    if artifact_usage is not None:
                        add_run_usage(
                            artifact_usage, base_prefix, objects, exclude_indexes=True
                        )
                    futures.update(
                        executor.submit(index_directory, prefix)
                        for prefix in new_prefixes
                    )

    if generate_storage_report:
        return publish_storage_report(
            s3,
            bucket_name,
            base_prefix.rstrip("/"),
            website_suffix,
            os.environ.get("GITHUB_SERVER_URL", "https://github.com"),
            destination=storage_report_destination if apply_changes else None,
            artifact_usage=artifact_usage,
        )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Update S3 indexes, expire objects, and report storage usage."
    )
    parser.add_argument("s3_path", help="S3 path in the format s3://bucket/prefix")
    parser.add_argument(
        "-v", "--verbose", action="count", default=2, help="Increase verbosity level"
    )
    parser.add_argument(
        "--ttl",
        action="append",
        default=[],
        help="TTL settings for prefixes, e.g., 'dir=7d', rounded up to nearest full day",
    )
    parser.add_argument(
        "--apply", action="store_true", help="Apply changes, without it is a dry run"
    )
    parser.add_argument(
        "--website-suffix",
        default=os.environ.get("S3_WEBSITE_SUFFIX", "storage.eu-north2.nebius.cloud"),
        help="Suffix for website domain",
    )

    parser.add_argument(
        "--remove-expired",
        action="store_true",
        help="Remove files that have expired",
        default=False,
    )

    parser.add_argument(
        "--generate-indexes",
        action="store_true",
        help="Generate index.html files for directories",
        default=False,
    )
    parser.add_argument(
        "--generate-storage-report",
        action="store_true",
        help="Write the top 10 runs by storage usage as HTML to stdout or the S3 destination",
    )
    parser.add_argument(
        "--storage-report-s3-path",
        metavar="S3_URI",
        help="Destination S3 object URI for the report when using --apply",
    )

    parser.add_argument(
        "--batch-size", type=int, default=32, help="Batch size for deletion"
    )

    parser.add_argument(
        "--max-workers",
        type=int,
        default=4,
        help="Maximum number of workers for threads",
    )

    args = parser.parse_args()
    set_logging_level(args.verbose)
    bucket_name, base_prefix = parse_s3_path(args.s3_path)
    if args.generate_storage_report:
        repository = base_prefix.rstrip("/")
        if not re.fullmatch(r"[\w.-]+/[\w.-]+", repository, re.ASCII):
            parser.error("--generate-storage-report requires s3://bucket/owner/repo/")
        base_prefix = repository + "/"

    storage_report_destination = None
    if args.storage_report_s3_path is not None:
        if not args.generate_storage_report:
            parser.error("--storage-report-s3-path requires --generate-storage-report")
        try:
            storage_report_destination = parse_s3_path(args.storage_report_s3_path)
        except ValueError as error:
            parser.error(str(error))
        _, key = storage_report_destination
        if not key or key.endswith("/"):
            parser.error(
                "--storage-report-s3-path must name an S3 object (s3://bucket/key)"
            )

    s3 = boto3.client("s3")
    now = datetime.now(timezone.utc)

    target_dirs = {
        "artifacts",
        "build_logs",
        "logs",
        "summary",
        "test_reports",
        "test_data",
        "test_logs",
        "workflow_lint",
        "ya_archive",
    }

    ttl_config = {"default": "30d", "test_data": "7d", "ya_archive": "7d"}
    for ttl_setting in args.ttl:
        key, value = ttl_setting.split("=")
        ttl_config[key] = value

    ttl_config_converted = {}
    for d in target_dirs:
        ttl_config_converted[d] = ttl_to_seconds(
            ttl_config.get(d, ttl_config["default"])
        )

    configuration = f"bucket_name={bucket_name}, base_prefix={base_prefix}, now={now}, "
    configuration += f"remove_expired={args.remove_expired}, generate_indexes={args.generate_indexes}, "
    configuration += f"batch_size={args.batch_size} max_workers={args.max_workers} apply={args.apply}"
    logging.info(f"Script launches with the following configuration: {configuration}")
    logging.info(
        f"TTL configuration: \n{json.dumps(ttl_config_converted, indent=True)}"
    )
    report = main(
        s3,
        bucket_name,
        base_prefix,
        args.website_suffix,
        ttl_config_converted,
        now,
        args.max_workers,
        args.remove_expired,
        args.generate_indexes,
        args.batch_size,
        args.apply,
        generate_storage_report=args.generate_storage_report,
        storage_report_destination=storage_report_destination,
    )
    if report is not None:
        print(report)
