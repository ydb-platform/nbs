import argparse
import json
import os
import signal
import stat
import subprocess
import sys
import time
from collections import defaultdict
from collections.abc import Iterator
from contextlib import suppress
from pathlib import Path
from threading import Thread

PROC_ROOT = Path("/proc")

# This is the time at which the test runner will snapshot logs before the timeout.
SNAPSHOT_LEAD_SECONDS = 30
TERMINATION_GRACE_SECONDS = 60
MAX_LOG_BYTES = 8 * 1024 * 1024
TEXT_SAMPLE_BYTES = 8192
NON_TEXT_BYTES = bytes(range(32)).translate(None, b"\a\b\t\n\v\f\r\x1b") + b"\x7f"
# they can be empty, but they are important for understanding context of the test failure
EMPTY_TEXT_SUFFIXES = {
    ".backtrace",
    ".err",
    ".json",
    ".jsonl",
    ".log",
    ".out",
    ".stderr",
    ".stdout",
    ".trace",
    ".txt",
    ".xml",
}


class AttemptInterrupted(Exception):
    def __init__(self, signum: int):
        self.signum = signum


# We are looking for test_tool process, and specifically its args file.
#
# test_tool run_test @/home/github/.ya/build/build_root/qbsy/001931/ya_command_file_0.args
#
# The args file contains the chunk's log paths.
# ...
# --log-path
# /home/github/.ya/build/build_root/qbsy/001931/.../run_test.log
# ...
# --output-dir
# /home/github/.ya/build/build_root/qbsy/001931/.../test-results/py3test/chunk6/testing_out_stuff
#
# The node's test.context records runtime.output_path and runtime.work_path.
# These paths locate logs that Ya still holds in its staging directory.


def attempt_pids(attempt_pid: int) -> set[int]:
    children = defaultdict(list)
    pids = {attempt_pid}
    with os.scandir(PROC_ROOT) as entries:
        for entry in entries:
            if not entry.name.isdecimal():
                continue
            try:
                proc_stat = (Path(entry.path) / "stat").read_bytes()
                # The process name can contain whitespace and parentheses.
                name_end = proc_stat.rindex(b")")
                _, parent, group, _ = proc_stat[name_end + 1 :].split(maxsplit=3)
                parent_pid, process_group = int(parent), int(group)
            except (OSError, ValueError):
                # A process can exit between listing its PID and reading stat.
                continue

            pid = int(entry.name)
            children[parent_pid].append(pid)
            if process_group == attempt_pid:
                pids.add(pid)

    pending = list(pids)
    while pending:
        for child in children[pending.pop()]:
            if child not in pids:
                pids.add(child)
                pending.append(child)
    return pids


def active_args_files(attempt_pid: int) -> set[Path]:
    files = set()
    for pid in attempt_pids(attempt_pid):
        proc = PROC_ROOT / str(pid)
        try:
            argv = os.fsdecode((proc / "cmdline").read_bytes()).split("\0")
            if (
                len(argv) < 3
                or Path(argv[0]).name != "test_tool"
                or argv[1] != "run_test"
            ):
                continue
            for arg in argv[2:]:
                if arg.startswith("@") and Path(arg[1:]).match(
                    "ya_command_file_*.args"
                ):
                    path = Path(arg[1:])
                    if not path.is_absolute():
                        path = (proc / "cwd") / path
                    files.add(path.resolve(strict=True))
        except (OSError, RuntimeError):
            # A test can exit while /proc and its argument file are being read.
            continue
    return files


def argument_path(args: list[str], name: str, node_dir: Path) -> Path | None:
    return next(
        (node_dir / value for flag, value in zip(args, args[1:]) if flag == name), None
    )


def looks_like_text(source: Path, sample: bytes) -> bool:
    if not sample:
        return (
            source.name.lower() in {"stdout", "stderr"}
            or source.suffix.lower() in EMPTY_TEXT_SUFFIXES
        )
    # Profile event logs use a binary format with the .log suffix.
    return len(sample.translate(None, NON_TEXT_BYTES)) == len(sample)


def copy_log(source: Path, destination: Path) -> None:
    fd = os.open(source, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, "rb") as log:
        info = os.fstat(log.fileno())
        if not stat.S_ISREG(info.st_mode):
            return
        if not looks_like_text(source, log.read(min(info.st_size, TEXT_SAMPLE_BYTES))):
            return

        # Use the original size so an actively growing file cannot extend the copy.
        omitted = info.st_size - 2 * MAX_LOG_BYTES
        log.seek(0)
        destination.parent.mkdir(parents=True, exist_ok=True)
        with destination.open("wb") as snapshot:
            snapshot.write(log.read(MAX_LOG_BYTES if omitted > 0 else info.st_size))
            if omitted > 0:
                log.seek(info.st_size - MAX_LOG_BYTES)
                tail = log.read(MAX_LOG_BYTES)
                if tail:
                    snapshot.write(
                        f"\n\n[... {omitted} bytes omitted ...]\n\n".encode()
                    )
                    snapshot.write(tail)


def output_files(results: Path, output: Path) -> Iterator[Path]:
    if output != results:
        with suppress(FileNotFoundError):
            yield from (source for source in results.iterdir() if source.is_file())
    if output.is_relative_to(results):
        for directory, _, filenames in os.walk(output):
            for name in filenames:
                yield Path(directory) / name


def test_log_paths(args_file: Path) -> Iterator[Path]:
    args = args_file.read_text(errors="replace").splitlines()
    node_dir = args_file.parent
    run_log = argument_path(args, "--log-path", node_dir)
    if run_log is None or run_log.name != "run_test.log":
        return
    results = run_log.parent.resolve()
    if not results.is_relative_to(node_dir):
        return
    parts = results.relative_to(node_dir).parts
    if "test-results" not in parts[:-1]:
        return
    suite_results = node_dir.joinpath(*parts[: parts.index("test-results") + 2])

    output = (
        argument_path(args, "--output-dir", node_dir) or results / "testing_out_stuff"
    ).resolve()
    directories = [(results, output)]
    seen = set()
    # Ya can stage stdout and stderr separately until it finalizes the chunk.
    with suppress(OSError, ValueError, KeyError, TypeError, RuntimeError):
        context = json.loads((node_dir / "test.context").read_bytes())
        if env_file := (context.get("internal") or {}).get("env_file"):
            seen.add((node_dir / env_file).resolve())
        runtime = context["runtime"]
        work_path = (node_dir / runtime["work_path"]).resolve()
        if work_path.is_relative_to(suite_results):
            live_output = (node_dir / runtime["output_path"]).resolve()
            directories.append((work_path, live_output))

    for results_dir, output_dir in directories:
        for source in output_files(results_dir, output_dir):
            if source not in seen:
                seen.add(source)
                yield source


def collect_logs(attempt_pid: int, destination: Path) -> None:
    try:
        args_files = active_args_files(attempt_pid)
    except OSError as error:
        print(f"Could not collect timeout logs: {error}", file=sys.stderr, flush=True)
        return

    print(
        f"Collecting timeout logs from {len(args_files)} active test nodes", flush=True
    )
    for args_file in sorted(args_files):
        node_dir = args_file.parent
        try:
            for source in test_log_paths(args_file):
                # Runner inputs can contain environment values.
                if (
                    source.suffix == ".args"
                    or source.name == "env.json.txt"
                    or source.is_symlink()
                ):
                    continue
                try:
                    copy_log(
                        source,
                        destination / node_dir.name / source.relative_to(node_dir),
                    )
                except FileNotFoundError:
                    continue
                except OSError as error:
                    print(
                        f"Could not save timeout log {source}: {error}",
                        file=sys.stderr,
                        flush=True,
                    )
        except (OSError, RuntimeError) as error:
            print(
                f"Could not read test paths from {args_file}: {error}",
                file=sys.stderr,
                flush=True,
            )


def shell_exit_code(returncode: int) -> int:
    return returncode if returncode >= 0 else 128 - returncode


def signal_attempt(pid: int, signum: int) -> None:
    with suppress(ProcessLookupError):
        os.killpg(pid, signum)


def stop_attempt(attempt: subprocess.Popen, signum: int) -> None:
    signal_attempt(attempt.pid, signum)
    signal_attempt(attempt.pid, signal.SIGCONT)
    try:
        attempt.wait(timeout=TERMINATION_GRACE_SECONDS)
    except subprocess.TimeoutExpired:
        print(
            f"ya make did not exit after {TERMINATION_GRACE_SECONDS}s. Sending SIGKILL.",
            flush=True,
        )
        signal_attempt(attempt.pid, signal.SIGKILL)
        attempt.wait()


def run_attempt(command: list[str], seconds: int, log_dir: Path) -> int:
    try:
        attempt = subprocess.Popen(command, start_new_session=True)
    except OSError as error:
        print(f"Could not run {command[0]}: {error}", file=sys.stderr)
        return 127 if isinstance(error, FileNotFoundError) else 126

    with attempt:
        deadline = time.monotonic() + seconds
        lead = min(SNAPSHOT_LEAD_SECONDS, seconds / 2)
        snapshot = None
        try:
            try:
                return shell_exit_code(attempt.wait(timeout=seconds - lead))
            except subprocess.TimeoutExpired:
                # A slow snapshot must not delay signaling the test processes.
                snapshot = Thread(
                    target=collect_logs, args=(attempt.pid, log_dir), daemon=True
                )
                try:
                    snapshot.start()
                except RuntimeError as error:
                    print(
                        f"Could not start timeout log collection: {error}",
                        file=sys.stderr,
                        flush=True,
                    )

            try:
                return shell_exit_code(
                    attempt.wait(timeout=max(0, deadline - time.monotonic()))
                )
            except subprocess.TimeoutExpired:
                stop_attempt(attempt, signal.SIGTERM)
                return 124
        except AttemptInterrupted as interruption:
            stop_attempt(attempt, interruption.signum)
            return 128 + interruption.signum
        finally:
            if attempt.poll() is None:
                signal_attempt(attempt.pid, signal.SIGKILL)
            if snapshot is not None and snapshot.is_alive():
                snapshot.join(timeout=1)


def interrupt_attempt(signum: int, _frame) -> None:  # noqa: U101
    raise AttemptInterrupted(signum)


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Run ya make and snapshot active test logs before its deadline"
    )
    parser.add_argument("seconds", type=int)
    parser.add_argument("log_dir", type=Path)
    parser.add_argument("command", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    if not args.command:
        parser.error("a command is required")

    for signum in (signal.SIGHUP, signal.SIGINT, signal.SIGQUIT, signal.SIGTERM):
        signal.signal(signum, interrupt_attempt)
    try:
        return run_attempt(args.command, args.seconds, args.log_dir)
    except AttemptInterrupted as interruption:
        return 128 + interruption.signum


if __name__ == "__main__":
    sys.exit(main())
