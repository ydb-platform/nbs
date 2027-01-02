import html
import json
import subprocess
from datetime import datetime, timezone
from unittest.mock import Mock, call

import boto3
from botocore.stub import ANY, Stubber

from . import index
from .storage_report import (
    LARGE_FILE_SIZE,
    ONE_GIB,
    cleanup_command,
    publish_storage_report,
)


def command_payloads(command):
    fake_aws = r"""
aws() {
    if [[ "$#" == 6 && "$*" == "s3api delete-objects --bucket ci-artifacts --delete file:///dev/stdin" ]]; then
        cat
    elif [[ "$#" == 4 && "$1 $2 $3" == "s3api delete-object --cli-input-json" ]]; then
        printf '%s' "$4"
    else
        return 1
    fi
    printf '\0'
}
"""
    result = subprocess.run(
        ["bash"],
        input=(fake_aws + command + "\n").encode(),
        capture_output=True,
        check=True,
    )
    return [json.loads(payload) for payload in result.stdout.split(b"\0")[:-1]]


def command_keys(report, command_id):
    command = html.unescape(
        report.split(f'<code id="{command_id}">', 1)[1].split("</code>", 1)[0]
    )
    keys = []
    for payload in command_payloads(command):
        if "Objects" in payload:
            keys.extend(obj["Key"] for obj in payload["Objects"])
        else:
            assert payload["Bucket"] == "ci-artifacts"
            keys.append(payload["Key"])
    return keys


def test_cleanup_command_batches_large_payloads():
    keys = [f"owner/repo/test/123/1/{'x' * 500}/{i}.core" for i in range(1001)]
    exact_keys = [
        "owner/repo/test/123/1/carriage\rreturn",
        "owner/repo/test/123/1/control\x01",
    ]
    payloads = command_payloads(cleanup_command("ci-artifacts", keys + exact_keys))
    batches = payloads[:2]
    assert [len(batch["Objects"]) for batch in batches] == [1000, 1]
    assert all(batch["Quiet"] for batch in batches)
    assert [obj["Key"] for batch in batches for obj in batch["Objects"]] == keys
    assert payloads[2:] == [
        {"Bucket": "ci-artifacts", "Key": key} for key in exact_keys
    ]


def test_publish_storage_report():
    bucket = "ci-artifacts"
    repository = "owner/repo"
    artifacts = f"{repository}/"
    report_key = (
        artifacts
        + "S3-storage-report/123/2/nebius-x86-64/test_reports/storage-report.html"
    )
    reports = f"reports/{repository}/"
    run = f"{artifacts}Nightly-build/99/"
    run_reports = f"{reports}nightly.yaml/99/"
    at_512_mib = run + "1/x86-64/test_data/limit"
    at_1_gib = run + "1/x86-64/test_data/other-limit"
    above_512_mib = run + "2/arm64/test_data/log '<script>$(false)\r\n"
    above_1_gib = run_reports + "1/variants/arm64-release/test/trace-inputs.tar.gz"
    artifact_core = run + "1/x86-64/test_data/service.321.core"
    report_core = run_reports + "1/variants/arm64-release/test/service.322.core"
    s3 = boto3.client(
        "s3",
        endpoint_url="https://objects.example.com",
        region_name="eu-north-1",
        aws_access_key_id="test",
        aws_secret_access_key="test",
    )
    s3.put_object = Mock(wraps=s3.put_object)

    with Stubber(s3) as stub:
        stub.add_response(
            "list_objects_v2",
            {
                "Contents": [
                    {"Key": at_512_mib, "Size": LARGE_FILE_SIZE},
                    {"Key": at_1_gib, "Size": ONE_GIB},
                    {
                        "Key": run + "1/x86-64/test_data/coredumps/service.321.11",
                        "Size": 50,
                    },
                    {"Key": artifact_core + ".0", "Size": 20},
                    {"Key": artifact_core + ".gz", "Size": 25},
                    {"Key": run + "1/index.html", "Size": ONE_GIB + 2},
                ],
                "IsTruncated": True,
                "NextContinuationToken": "next",
            },
            {"Bucket": bucket, "Prefix": artifacts},
        )
        stub.add_response(
            "list_objects_v2",
            {
                "Contents": [
                    {"Key": above_512_mib, "Size": LARGE_FILE_SIZE + 1},
                    {"Key": artifact_core, "Size": 40},
                    {
                        "Key": f"{artifacts}Nightly-build/100/1/test",
                        "Size": 3 * ONE_GIB,
                    },
                    {"Key": f"{artifacts}Nightly-build/300/1/", "Size": 0},
                    {"Key": f"{artifacts}other/data/file", "Size": 5 * ONE_GIB},
                ]
                + [
                    {"Key": f"{artifacts}Nightly-build/{run_id}/1/test", "Size": run_id}
                    for run_id in range(200, 209)
                ],
            },
            {"Bucket": bucket, "Prefix": artifacts, "ContinuationToken": "next"},
        )
        stub.add_response(
            "list_objects_v2",
            {
                "Contents": [
                    {"Key": above_1_gib, "Size": ONE_GIB + 1},
                    {"Key": report_core, "Size": 30},
                ],
            },
            {"Bucket": bucket, "Prefix": reports},
        )
        stub.add_response(
            "put_object",
            {},
            {
                "Bucket": bucket,
                "Key": report_key,
                "Body": ANY,
                "ContentType": "text/html; charset=utf-8",
                "ACL": "public-read",
            },
        )
        url = publish_storage_report(
            s3,
            bucket,
            repository,
            "web.example.com",
            "https://github.com",
            destination=(bucket, report_key),
        )
        stub.assert_no_pending_responses()

    assert url == f"https://ci-artifacts.web.example.com/{report_key}"
    report = s3.put_object.call_args.kwargs["Body"].decode()
    assert "Largest 10 runs" in report
    assert "across 11 workflow runs" in report
    assert report.index('id="run-99"') < report.index('id="run-100"')
    assert 'id="run-200"' not in report
    assert "Core dumps only (2)" in report
    assert 'title="70 bytes"' in report
    assert "&lt;script&gt;$(false)" in report
    assert command_keys(report, "command-99-1") == sorted([artifact_core, report_core])
    assert command_keys(report, "command-99-2") == [
        above_1_gib,
        at_1_gib,
        above_512_mib,
    ]
    assert command_keys(report, "command-99-3") == [above_1_gib]


def test_nightly_reuses_paginated_index_listings(monkeypatch):
    s3 = Mock()
    expire = Mock()
    bucket = "ci-artifacts"
    artifacts = "owner/repo/"
    workflow = artifacts + "Nightly-build/"
    run = workflow + "99/"
    nested = run + "1/"
    reports = "reports/owner/repo/"
    report_key = (
        artifacts
        + "Nightly-rebuild-of-all-index-files/100/2/nebius-x86-64/test_reports/storage-report.html"
    )
    now = datetime.now(timezone.utc)
    pages = {
        artifacts: [{"CommonPrefixes": [{"Prefix": workflow}]}],
        workflow: [{"CommonPrefixes": [{"Prefix": run}]}],
        run: [
            {
                "Contents": [
                    {"Key": run + "service.core", "Size": 30, "LastModified": now}
                ]
            },
            {
                "Contents": [
                    {"Key": run + "large.bin", "Size": ONE_GIB, "LastModified": now}
                ],
                "CommonPrefixes": [{"Prefix": nested}],
            },
        ],
        nested: [
            {
                "Contents": [
                    {"Key": nested + "data.bin", "Size": 100, "LastModified": now}
                ]
            }
        ],
        reports: [
            {"Contents": [{"Key": reports + "nightly.yaml/99/1/test.core", "Size": 40}]}
        ],
    }

    def paginate(Bucket, Prefix, Delimiter=None):
        assert Bucket == bucket
        assert Delimiter == (None if Prefix == reports else "/")
        expire.assert_called_once_with(s3, "ci-artifacts", ["expired"], 32, True)
        return iter(pages[Prefix])

    paginator = s3.get_paginator.return_value
    paginator.paginate.side_effect = paginate

    monkeypatch.setattr(
        index, "list_files_for_deletion", Mock(return_value=([], {"expired"}))
    )
    monkeypatch.setattr(index, "batch_delete_files", expire)

    assert (
        index.main(
            s3,
            bucket,
            artifacts,
            "web.example.com",
            ttl_config={},
            now=now,
            max_workers=2,
            remove_expired=True,
            generate_indexes=True,
            batch_size=32,
            apply_changes=True,
            generate_storage_report=True,
            storage_report_destination=(bucket, report_key),
        )
        == f"https://ci-artifacts.web.example.com/{report_key}"
    )
    assert paginator.paginate.call_args_list == [
        call(Bucket=bucket, Prefix=prefix, Delimiter="/")
        for prefix in (artifacts, workflow, run, nested)
    ] + [call(Bucket=bucket, Prefix=reports)]
    uploads = {c.kwargs["Key"]: c.kwargs["Body"] for c in s3.put_object.call_args_list}
    assert "large.bin" in uploads[run + "index.html"]
    assert "data.bin" in uploads[nested + "index.html"]
    report = uploads[report_key].decode()
    assert 'title="70 bytes"' in report
    assert f'title="{ONE_GIB + 170:,} bytes"' in report
    assert command_keys(report, "command-99-2") == [run + "large.bin"]


def test_storage_report_dry_run_renders_html_without_upload():
    s3 = Mock()
    s3.get_paginator.return_value.paginate.return_value = [{}]

    report = index.main(
        s3,
        "ci-artifacts",
        "owner/repo/",
        "web.example.com",
        ttl_config={},
        now=datetime.now(timezone.utc),
        max_workers=2,
        remove_expired=False,
        generate_indexes=False,
        batch_size=32,
        apply_changes=False,
        generate_storage_report=True,
        storage_report_destination=(
            "ci-artifacts",
            "owner/repo/S3-storage-report/123/storage-report.html",
        ),
    )

    assert report.startswith("<!DOCTYPE html>")
    assert "No workflow runs found." in report
    s3.put_object.assert_not_called()
