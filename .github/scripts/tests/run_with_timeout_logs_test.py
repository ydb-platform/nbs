import json
import os
import signal
import subprocess
import sys
from pathlib import Path

import pytest

from scripts.tests import run_with_timeout_logs

SCRIPT = Path(__file__).with_name("run_with_timeout_logs.py")
RESULTS = Path(
    "cloud/blockstore/tests/fio/qemu-vhost-null-test/test-results/py3test/chunk6"
)
STAGED_RESULTS = RESULTS.parent / "testing_out_stuff" / RESULTS.name
TEST_LOGS = {
    RESULTS / "run_test.log": "test runner",
    RESULTS / "meta.json": "{}\n",
    RESULTS / "ytest.report.trace": '{"name": "chunk-started"}\n',
    RESULTS / "testing_out_stuff/recipe_start_qemu-recipe-0.err": "recipe stderr\n",
    RESULTS / "testing_out_stuff/rootfs.img_0_serial.123.out": "guest console",
    RESULTS / "testing_out_stuff/qemu-bin.0.123.err": "QEMU stderr",
    RESULTS / "testing_out_stuff/coredumps/guest.backtrace": "guest backtrace\n",
    RESULTS / "testing_out_stuff/coredumps/notes": "extensionless text\n",
    STAGED_RESULTS / "testing_out_stuff/stdout": "test output\n",
    STAGED_RESULTS / "testing_out_stuff/stderr": "",
}


def write_test_node(node: Path) -> Path:
    results = node / RESULTS
    for name, contents in TEST_LOGS.items():
        log = node / name
        log.parent.mkdir(parents=True, exist_ok=True)
        log.write_text(contents)
    output = results / "testing_out_stuff"
    (output / "image.qcow2").touch()
    (output / "vhost-profile.log").write_bytes(b"\x00binary events\x01")
    (output / "test_tool.args").write_text("test command arguments\n")
    outside = node / "outside.log"
    outside.write_text("outside the active chunk\n")
    (output / "linked.log").symlink_to(outside)

    staging = node / STAGED_RESULTS
    env_file = staging / "recipe-values.txt"
    env_file.write_text("recipe environment values\n")
    (staging / "env.json.txt").write_text("runner environment values\n")
    other_chunk = staging.with_name("chunk7") / "testing_out_stuff"
    other_chunk.mkdir(parents=True)
    (other_chunk / "stdout").write_text("another chunk's stdout\n")
    (node / "test.context").write_text(
        json.dumps(
            {
                "runtime": {
                    "work_path": str(staging),
                    "output_path": str(staging / "testing_out_stuff"),
                },
                "internal": {"env_file": str(env_file)},
            }
        )
    )
    args = node / "ya_command_file_0.args"
    args.write_text(
        f"--log-path\n{results / 'run_test.log'}\n"
        f"--output-dir\n{results / 'testing_out_stuff'}\n"
    )
    return args


def test_attempt_pids_reads_process_groups_and_descendants(tmp_path: Path, monkeypatch):
    monkeypatch.setattr(run_with_timeout_logs, "PROC_ROOT", tmp_path)
    for pid, parent, group in [
        (100, 1, 100),
        (101, 100, 101),
        (102, 1, 100),
        (103, 101, 103),
        (104, 1, 104),
    ]:
        proc = tmp_path / str(pid)
        proc.mkdir()
        (proc / "stat").write_bytes(
            f"{pid} (test ) name) S {parent} {group} 100 0\n".encode()
        )
    (tmp_path / "105").mkdir()  # A PID whose stat entry disappeared.
    (tmp_path / "self").symlink_to("104")

    assert run_with_timeout_logs.attempt_pids(100) == {100, 101, 102, 103}


def test_timeout_copies_only_logs_for_active_tests_in_the_attempt(tmp_path: Path):
    active = write_test_node(tmp_path / "001931")
    write_test_node(tmp_path / "001930")
    unrelated = write_test_node(tmp_path / "001932")
    (tmp_path / "run_test").write_text("sleep 30\n")
    destination = tmp_path / "test_logs/2/timeout-logs"

    # The stand-in exposes the same /proc command line as test_tool.
    other_attempt = subprocess.Popen(
        ["/tools/test_tool", "run_test", f"@{unrelated}"],
        executable="/bin/bash",
        start_new_session=True,
        cwd=tmp_path,
    )
    try:
        result = subprocess.run(
            [
                sys.executable,
                SCRIPT,
                "3",
                destination,
                "bash",
                "-c",
                'for i in 1 2; do (exec -a /tools/test_tool bash run_test "$1") & done; wait',
                "bash",
                f"@{active}",
            ],
            cwd=tmp_path,
            capture_output=True,
            text=True,
            timeout=10,
        )
    finally:
        os.killpg(other_attempt.pid, signal.SIGTERM)
        other_attempt.wait()

    assert result.returncode == 124
    assert "1 active test nodes" in result.stdout
    assert {
        path.relative_to(destination).as_posix(): path.read_text()
        for path in destination.rglob("*")
        if path.is_file()
    } == {f"001931/{name}": contents for name, contents in TEST_LOGS.items()}


def test_exit_before_deadline_leaves_no_snapshot(tmp_path: Path):
    destination = tmp_path / "timeout-logs"
    result = subprocess.run(
        [sys.executable, SCRIPT, "20", destination, "bash", "-c", "exit 10"],
        timeout=5,
    )

    assert result.returncode == 10
    assert not destination.exists()


@pytest.mark.parametrize(
    "data, expected",
    [
        (b"abc", b"abc"),
        (b"abcdef", b"abcdef"),
        (b"abcdefgh", b"abcdefgh"),
        (b"abcdefghijkl", b"abcd\n\n[... 4 bytes omitted ...]\n\nijkl"),
    ],
)
def test_copy_log_keeps_head_and_tail_without_overlap(
    tmp_path: Path, monkeypatch, data, expected
):
    monkeypatch.setattr(run_with_timeout_logs, "MAX_LOG_BYTES", 4)
    source = tmp_path / "stdout"
    destination = tmp_path / "snapshot" / "stdout"
    source.write_bytes(data)

    run_with_timeout_logs.copy_log(source, destination)

    assert destination.read_bytes() == expected


def test_escalation_to_sigkill_still_reports_a_timeout(
    tmp_path: Path, monkeypatch, capsys
):
    marker = tmp_path / "term_received"
    monkeypatch.setattr(run_with_timeout_logs, "TERMINATION_GRACE_SECONDS", 0.5)
    # Bash runs the trap once its sleep receives SIGTERM, then keeps running.
    command = [
        "bash",
        "-c",
        "trap 'echo TERM > \"$1\"' TERM; while :; do sleep 20; done",
        "bash",
        str(marker),
    ]

    result = run_with_timeout_logs.run_attempt(command, 1, tmp_path / "timeout-logs")

    assert result == 124
    assert marker.read_text() == "TERM\n"
    assert "Sending SIGKILL" in capsys.readouterr().out


def test_sigkill_before_deadline_preserves_exit_code(tmp_path: Path):
    result = subprocess.run(
        [
            sys.executable,
            SCRIPT,
            "20",
            tmp_path / "timeout-logs",
            "bash",
            "-c",
            "kill -KILL $$",
        ],
        timeout=5,
    )

    assert result.returncode == 137
