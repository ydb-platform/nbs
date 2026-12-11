import logging
import os
import re
import shlex
import subprocess
import time
from datetime import datetime
from math import ceil
from pathlib import Path
from zoneinfo import ZoneInfo

import yaml
from croniter import croniter, croniter_range

SCHEDULE_MARKER = re.compile(
    r"^##[ \t]+schedule[ \t]+##[ \t]+(.+?)[ \t]+##[ \t]*$", re.MULTILINE
)
SCHEDULE_TIMEZONE = ZoneInfo("Europe/Amsterdam")
MAIN_BRANCH = "main"
SECONDS_PER_MINUTE = 60
SECONDS_PER_HOUR = 60 * SECONDS_PER_MINUTE
REFRESH_SECONDS = SECONDS_PER_HOUR
RUN_SECONDS = 24 * REFRESH_SECONDS
MAX_RESUME_DELAY = 5 * SECONDS_PER_MINUTE


def log_command_output(stdout: bytes | None, stderr: bytes | None) -> None:
    for stream, output in (("stdout", stdout), ("stderr", stderr)):
        if output:
            for line in (
                output.decode(errors="replace").replace("\0", "\n").splitlines()
            ):
                logging.info("[%s] %s", stream, line)


def run_command(command: list[str], *, timeout: int = 60) -> str:
    logging.info("Running %s", shlex.join(command))
    try:
        result = subprocess.run(command, capture_output=True, timeout=timeout)
    except subprocess.TimeoutExpired as error:
        log_command_output(error.stdout, error.stderr)
        raise

    log_command_output(result.stdout, result.stderr)
    result.check_returncode()
    return os.fsdecode(result.stdout)


def fetch_schedules() -> dict[str, list[str]]:
    run_command(
        [
            "git",
            "fetch",
            "--depth=1",
            "--no-tags",
            "--filter=blob:none",
            "origin",
            f"refs/heads/{MAIN_BRANCH}",
        ],
    )
    # Keep the index in sync so future refreshes remove workflows deleted from main.
    run_command(
        [
            "git",
            "restore",
            "--source=FETCH_HEAD",
            "--staged",
            "--worktree",
            "--",
            ".github/workflows",
        ],
    )
    tracked = run_command(
        [
            "git",
            "ls-files",
            "-z",
            "--",
            ":(glob).github/workflows/*.yaml",
            ":(glob).github/workflows/*.yml",
        ],
    )
    sources = {}
    for filename in tracked.split("\0")[:-1]:
        path = Path(filename)
        if path.is_file() and not path.is_symlink():
            sources[path.name] = path.read_text(encoding="utf-8")
    return read_schedules(sources)


def read_schedules(sources: dict[str, str]) -> dict[str, list[str]]:
    schedules = {}
    for filename, source in sorted(sources.items()):
        expressions = SCHEDULE_MARKER.findall(source)
        if not expressions:
            continue

        try:
            # BaseLoader preserves the unquoted GitHub Actions key "on".
            workflow = yaml.load(source, Loader=yaml.BaseLoader)
        except yaml.YAMLError as error:
            logging.warning("Skipping %s: %s", filename, error)
            continue

        triggers = workflow.get("on") if isinstance(workflow, dict) else None
        dispatch = (
            triggers.get("workflow_dispatch") if isinstance(triggers, dict) else None
        )
        inputs = dispatch.get("inputs") if isinstance(dispatch, dict) else None
        if not isinstance(inputs, dict) or "comment" not in inputs:
            logging.warning(
                "Skipping %s: missing on.workflow_dispatch.inputs.comment", filename
            )
            continue

        valid_expressions = []
        for expression in expressions:
            if len(expression.split()) == 5 and croniter.is_valid(expression):
                valid_expressions.append(expression)
            else:
                logging.warning(
                    "Ignoring invalid cron expression in %s: %s", filename, expression
                )
        if valid_expressions:
            schedules[filename] = valid_expressions
    return schedules


def log_schedule_changes(
    previous: dict[str, list[str]], refreshed: dict[str, list[str]]
) -> None:
    if previous == refreshed:
        logging.info("No schedule changes")
        return

    for workflow in sorted(previous.keys() | refreshed.keys()):
        old = previous.get(workflow)
        new = refreshed.get(workflow)
        if old == new:
            continue
        if old is None:
            logging.info("Added schedule for %s %s", workflow, new)
        elif new is None:
            logging.info("Removed schedule for %s %s", workflow, old)
        else:
            logging.info("Changed schedule for %s from %s to %s", workflow, old, new)


def dispatch_workflow(workflow: str, repository: str, scheduled_at: datetime) -> None:
    logging.info("Dispatching %s for %s", workflow, scheduled_at.isoformat())
    try:
        run_command(
            [
                "gh",
                "workflow",
                "run",
                "--repo",
                repository,
                "--ref",
                MAIN_BRANCH,
                "--raw-field",
                "comment=manual scheduler",
                "--",
                workflow,
            ],
            timeout=30,
        )
    except (subprocess.CalledProcessError, subprocess.TimeoutExpired) as error:
        logging.warning("Dispatch failed for %s: %s", workflow, error)


def planned_dispatches(
    schedules: dict[str, list[str]], start_minute: int, stop_minute: int
) -> dict[int, set[str]]:
    dispatches = {}
    while start_minute < stop_minute:
        # Amsterdam's DST transitions fall on UTC hour boundaries.
        next_hour = (start_minute // SECONDS_PER_HOUR + 1) * SECONDS_PER_HOUR
        interval_end = min(next_hour, stop_minute)
        local_start = datetime.fromtimestamp(start_minute, SCHEDULE_TIMEZONE)
        offset = int(local_start.utcoffset().total_seconds())
        for workflow, expressions in schedules.items():
            for expression in expressions:
                for local_timestamp in croniter_range(
                    start_minute + offset,
                    interval_end - SECONDS_PER_MINUTE + offset,
                    expression,
                ):
                    timestamp = int(local_timestamp) - offset
                    dispatches.setdefault(timestamp, set()).add(workflow)
        start_minute = interval_end
    return dispatches


def sleep_before(delay: float, event: str) -> None:
    wake_at = datetime.fromtimestamp(time.time() + delay, SCHEDULE_TIMEZONE)
    logging.info(
        "Sleeping for %.2f seconds until %s at %s",
        delay,
        event,
        wake_at.isoformat(timespec="seconds"),
    )
    time.sleep(delay)


def run_scheduler(repository: str, resume_from: str) -> int:
    deadline = time.monotonic() + RUN_SECONDS
    current_minute = int(time.time()) // SECONDS_PER_MINUTE * SECONDS_PER_MINUTE
    next_minute = current_minute
    if resume_from:
        resume_minute = int(resume_from)
        if resume_minute % SECONDS_PER_MINUTE:
            raise ValueError(
                "resume_from must be a Unix timestamp on a minute boundary"
            )
        next_minute = min(
            current_minute + SECONDS_PER_MINUTE,
            max(resume_minute, current_minute - MAX_RESUME_DELAY),
        )

    schedules = {}
    while (now := time.monotonic()) < deadline:
        next_refresh = now + REFRESH_SECONDS
        refresh_event = "schedule refresh"
        try:
            refreshed = fetch_schedules()
        except (subprocess.SubprocessError, OSError, UnicodeError) as error:
            logging.warning(
                "Could not refresh schedules from %s: %s", MAIN_BRANCH, error
            )
            next_refresh = time.monotonic() + SECONDS_PER_MINUTE
            refresh_event = "schedule refresh retry"
        else:
            logging.info(
                "Refreshed %d workflow schedules from %s in %s",
                len(refreshed),
                MAIN_BRANCH,
                SCHEDULE_TIMEZONE,
            )
            log_schedule_changes(schedules, refreshed)
            schedules = refreshed

        window_end = min(next_refresh, deadline)
        window_event = (
            "end of the 24-hour run" if window_end == deadline else refresh_event
        )
        stop_time = time.time() + (window_end - time.monotonic())
        stop_minute = ceil(stop_time / SECONDS_PER_MINUTE) * SECONDS_PER_MINUTE
        dispatches = planned_dispatches(schedules, next_minute, stop_minute)
        for timestamp, workflows in sorted(dispatches.items()):
            workflow_names = sorted(workflows)
            dispatch_event = f"dispatch of {', '.join(workflow_names)}"
            while True:
                dispatch_delay = timestamp - time.time()
                window_delay = window_end - time.monotonic()
                delay = min(dispatch_delay, window_delay)
                if delay <= 0:
                    break
                event = (
                    dispatch_event if dispatch_delay < window_delay else window_event
                )
                sleep_before(delay, event)
            if time.monotonic() >= deadline:
                return timestamp
            if time.time() < timestamp:
                next_minute = timestamp
                break
            scheduled_at = datetime.fromtimestamp(timestamp, SCHEDULE_TIMEZONE)
            for workflow in workflow_names:
                dispatch_workflow(workflow, repository, scheduled_at)
        else:
            next_minute = max(next_minute, stop_minute)

        if (delay := window_end - time.monotonic()) > 0:
            sleep_before(delay, window_event)

    return next_minute


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(levelname)s: %(message)s")
    resume_from = run_scheduler(
        os.environ["GITHUB_REPOSITORY"],
        os.environ.get("RESUME_FROM", ""),
    )
    with open(os.environ["GITHUB_OUTPUT"], "a", encoding="utf-8") as output:
        print(f"resume_from={resume_from}", file=output)
