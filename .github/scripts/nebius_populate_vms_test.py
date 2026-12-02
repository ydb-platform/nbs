import asyncio
import json
import logging
from argparse import Namespace
from dataclasses import dataclass
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from . import nebius_populate_vms
from .nebius_populate_vms import (
    BROKEN_VM_OFFLINE_ITERATIONS,
    FLEET_OFFLINE_ITERATIONS,
    decide_scaling,
    filter_broken_vms_to_remove,
)

logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)


def test_broken_vm_candidates_require_consecutive_offline_iterations():
    counts = {}

    for expected_count in range(1, BROKEN_VM_OFFLINE_ITERATIONS):
        to_remove = filter_broken_vms_to_remove(
            counts,
            ["vm-1", "vm-2"],
            batch_fraction=1,
        )
        assert to_remove == []
        assert counts == {"vm-1": expected_count, "vm-2": expected_count}

    to_remove = filter_broken_vms_to_remove(
        counts,
        ["vm-1", "vm-2"],
        batch_fraction=1,
    )

    assert to_remove == ["vm-1", "vm-2"]


def test_broken_vm_candidate_count_resets_after_recovery():
    counts = {"vm-1": 4, "vm-2": 2}

    to_remove = filter_broken_vms_to_remove(counts, ["vm-2"])

    assert to_remove == []
    assert counts == {"vm-2": 3}


@pytest.mark.parametrize(
    "confirmed,expected_batch_size",
    [
        ([], 0),
        (["vm-1"], 1),
        ([f"vm-{i}" for i in range(2)], 1),
        ([f"vm-{i}" for i in range(4)], 1),
        ([f"vm-{i}" for i in range(5)], 2),
        ([f"vm-{i}" for i in range(20)], 5),
    ],
)
def test_broken_vm_removal_batch_rounds_up_25_percent(confirmed, expected_batch_size):
    counts = {vm_id: BROKEN_VM_OFFLINE_ITERATIONS - 1 for vm_id in confirmed}
    batch = filter_broken_vms_to_remove(counts, confirmed)

    assert len(batch) == expected_batch_size


def test_broken_vm_removal_batch_preserves_candidate_order():
    candidates = ["vm-3", "vm-1", "vm-4", "vm-2"]
    counts = {vm_id: BROKEN_VM_OFFLINE_ITERATIONS - 1 for vm_id in candidates}
    batch = filter_broken_vms_to_remove(counts, candidates)

    assert batch == ["vm-3"]


@dataclass
class ScalingTestCase:
    alive: int
    idle: int
    busy: int
    remove: int
    max_vms_to_create: int
    maximum_amount_of_vms_to_have: int
    extra_vms_if_needed: int
    expected_create: int
    expected_excess_idle: int
    expected_projected: int
    expect_exception: bool = False


@pytest.mark.parametrize(
    "case",
    [
        pytest.param(
            ScalingTestCase(
                alive=0,
                idle=0,
                busy=0,
                remove=0,
                max_vms_to_create=1,
                maximum_amount_of_vms_to_have=5,
                extra_vms_if_needed=1,
                expected_create=1,
                expected_excess_idle=0,
                expected_projected=1,
                expect_exception=False,
            ),
            id="no-vms-creates-one",
        ),
        pytest.param(
            ScalingTestCase(
                alive=1,
                idle=1,
                busy=0,
                remove=0,
                max_vms_to_create=1,
                maximum_amount_of_vms_to_have=5,
                extra_vms_if_needed=1,
                expected_create=0,
                expected_excess_idle=0,
                expected_projected=1,
                expect_exception=False,
            ),
            id="idle-vm-sufficient",
        ),
        pytest.param(
            ScalingTestCase(
                alive=1,
                idle=0,
                busy=1,
                remove=0,
                max_vms_to_create=1,
                maximum_amount_of_vms_to_have=5,
                extra_vms_if_needed=1,
                expected_create=1,
                expected_excess_idle=0,
                expected_projected=2,
                expect_exception=False,
            ),
            id="one-busy-vm-create-one",
        ),
        pytest.param(
            ScalingTestCase(
                alive=1,
                idle=1,
                busy=0,
                remove=1,
                max_vms_to_create=1,
                maximum_amount_of_vms_to_have=5,
                extra_vms_if_needed=1,
                expected_create=1,
                expected_excess_idle=0,
                expected_projected=1,
                expect_exception=False,
            ),
            id="idle-vm-removed-by-ttl",
        ),
        pytest.param(
            ScalingTestCase(
                alive=2,
                idle=0,
                busy=2,
                remove=0,
                max_vms_to_create=1,
                maximum_amount_of_vms_to_have=5,
                extra_vms_if_needed=1,
                expected_create=1,
                expected_excess_idle=0,
                expected_projected=3,
                expect_exception=False,
            ),
            id="busy-vms-allow-extra",
        ),
        pytest.param(
            ScalingTestCase(
                alive=3,
                idle=2,
                busy=1,
                remove=0,
                max_vms_to_create=1,
                maximum_amount_of_vms_to_have=5,
                extra_vms_if_needed=1,
                expected_create=0,
                expected_excess_idle=1,
                expected_projected=2,
                expect_exception=False,
            ),
            id="too-many-idle-no-create",
        ),
        pytest.param(
            ScalingTestCase(
                alive=3,
                idle=0,
                busy=3,
                remove=3,
                max_vms_to_create=2,
                maximum_amount_of_vms_to_have=5,
                extra_vms_if_needed=2,
                expected_create=2,
                expected_excess_idle=0,
                expected_projected=0,
                expect_exception=True,
            ),
            id="all-busy-vms-to-remove-expect-exception",
        ),
        pytest.param(
            ScalingTestCase(
                alive=4,
                idle=3,
                busy=1,
                remove=0,
                max_vms_to_create=2,
                maximum_amount_of_vms_to_have=5,
                extra_vms_if_needed=1,
                expected_create=0,
                expected_excess_idle=1,
                expected_projected=3,
                expect_exception=False,
            ),
            id="excess-idle-no-create",
        ),
        pytest.param(
            ScalingTestCase(
                alive=4,
                idle=2,
                busy=2,
                remove=0,
                max_vms_to_create=2,
                maximum_amount_of_vms_to_have=4,
                extra_vms_if_needed=1,
                expected_create=0,
                expected_excess_idle=0,
                expected_projected=4,
                expect_exception=False,
            ),
            id="projected-equals-cap-no-create",
        ),
        pytest.param(
            ScalingTestCase(
                alive=4,
                idle=2,
                busy=2,
                remove=1,
                max_vms_to_create=2,
                maximum_amount_of_vms_to_have=3,
                extra_vms_if_needed=1,
                expected_create=0,
                expected_excess_idle=1,
                expected_projected=3,
            ),
            id="scheduled-removal-brings-pool-to-cap",
        ),
        pytest.param(
            ScalingTestCase(
                alive=38,
                idle=37,
                busy=1,
                remove=0,
                max_vms_to_create=20,
                maximum_amount_of_vms_to_have=20,
                extra_vms_if_needed=2,
                expected_create=0,
                expected_excess_idle=18,
                expected_projected=20,
            ),
            id="over-cap-remove-enough-idle-vms",
        ),
        pytest.param(
            ScalingTestCase(
                alive=6,
                idle=2,
                busy=4,
                remove=0,
                max_vms_to_create=3,
                maximum_amount_of_vms_to_have=3,
                extra_vms_if_needed=2,
                expected_create=0,
                expected_excess_idle=2,
                expected_projected=4,
            ),
            id="busy-vms-alone-exceed-cap",
        ),
        pytest.param(
            ScalingTestCase(
                alive=2,
                idle=0,
                busy=2,
                remove=0,
                max_vms_to_create=5,
                maximum_amount_of_vms_to_have=3,
                extra_vms_if_needed=4,
                expected_create=1,
                expected_excess_idle=0,
                expected_projected=3,
            ),
            id="creation-is-limited-to-available-capacity",
        ),
        pytest.param(
            ScalingTestCase(
                alive=5,
                idle=0,
                busy=5,
                remove=0,
                max_vms_to_create=2,
                maximum_amount_of_vms_to_have=5,
                extra_vms_if_needed=2,
                expected_create=0,
                expected_excess_idle=0,
                expected_projected=5,
                expect_exception=False,
            ),
            id="maxed-out-no-room-to-scale",
        ),
        pytest.param(
            ScalingTestCase(
                alive=5,
                idle=1,
                busy=4,
                remove=1,
                max_vms_to_create=2,
                maximum_amount_of_vms_to_have=5,
                extra_vms_if_needed=2,
                expected_create=1,
                expected_excess_idle=0,
                expected_projected=5,
                expect_exception=False,
            ),
            id="remove-one-add-one-to-maintain-cap",
        ),
        pytest.param(
            ScalingTestCase(
                alive=2,
                idle=1,
                busy=1,
                remove=0,
                max_vms_to_create=4,
                maximum_amount_of_vms_to_have=6,
                extra_vms_if_needed=2,
                expected_create=2,
                expected_excess_idle=0,
                expected_projected=4,
                expect_exception=False,
            ),
            id="some-idle-some-busy-create-more-to-meet-threshold",
        ),
        pytest.param(
            ScalingTestCase(
                alive=2,
                idle=0,
                busy=2,
                remove=0,
                max_vms_to_create=4,
                maximum_amount_of_vms_to_have=6,
                extra_vms_if_needed=20,
                expected_create=2,
                expected_excess_idle=0,
                expected_projected=4,
                expect_exception=False,
            ),
            id="all-busy-big-extra",
        ),
        pytest.param(
            ScalingTestCase(
                alive=4,
                idle=0,
                busy=4,
                remove=0,
                max_vms_to_create=4,
                maximum_amount_of_vms_to_have=6,
                extra_vms_if_needed=20,
                expected_create=2,
                expected_excess_idle=0,
                expected_projected=6,
                expect_exception=False,
            ),
            id="all-busy-big-extra-step-2",
        ),
        pytest.param(
            ScalingTestCase(
                alive=5,
                idle=5,
                busy=0,
                remove=0,
                max_vms_to_create=2,
                maximum_amount_of_vms_to_have=5,
                extra_vms_if_needed=1,
                expected_create=0,
                expected_excess_idle=3,
                expected_projected=2,
                expect_exception=False,
            ),
            id="remove-from-idle-create-to-maintain",
        ),
        pytest.param(
            ScalingTestCase(
                alive=5,
                idle=5,
                busy=0,
                remove=3,
                max_vms_to_create=1,
                maximum_amount_of_vms_to_have=5,
                extra_vms_if_needed=1,
                expected_create=0,
                expected_excess_idle=4,
                expected_projected=1,
                expect_exception=False,
            ),
            id="remove-vms-and-remove-excess-idle",
        ),
        pytest.param(
            ScalingTestCase(
                alive=5,
                idle=5,
                busy=0,
                remove=0,
                max_vms_to_create=-1,
                maximum_amount_of_vms_to_have=4,
                extra_vms_if_needed=1,
                expected_create=0,
                expected_excess_idle=5,
                expected_projected=0,
                expect_exception=False,
            ),
            id="downscale-to-zero-idle-vms",
        ),
        pytest.param(
            ScalingTestCase(
                alive=5,
                idle=2,
                busy=3,
                remove=0,
                max_vms_to_create=-1,
                maximum_amount_of_vms_to_have=4,
                extra_vms_if_needed=1,
                expected_create=0,
                expected_excess_idle=2,
                expected_projected=3,
                expect_exception=False,
            ),
            id="downscale-to-some-busy-vms",
        ),
        pytest.param(
            ScalingTestCase(
                alive=2,
                idle=1,
                busy=1,
                remove=0,
                max_vms_to_create=1,
                maximum_amount_of_vms_to_have=5,
                extra_vms_if_needed=1,
                expected_create=0,
                expected_excess_idle=0,
                expected_projected=2,
                expect_exception=False,
            ),
            id="check-if-we-wont-create-vms",
        ),
    ],
)
def test_decide_scaling(case):
    exception_type = None
    try:
        to_create, excess_idle, projected_vm_count = decide_scaling(
            case.alive,
            case.idle,
            case.busy,
            case.remove,
            case.max_vms_to_create,
            case.maximum_amount_of_vms_to_have,
            case.extra_vms_if_needed,
        )
    except ValueError as e:
        if case.expect_exception:
            assert type(e) is ValueError
        else:
            assert (
                not case.expect_exception
            ), f"Expected no exception, but got {exception_type}"
            raise

    if not case.expect_exception:
        assert (
            to_create == case.expected_create
        ), f"Expected expected_create={case.expected_create}, got {to_create}"
        assert (
            excess_idle == case.expected_excess_idle
        ), f"Expected expected_excess_idle={case.expected_excess_idle}, got {excess_idle}"
        assert (
            projected_vm_count == case.expected_projected
        ), f"Expected expected_projected={case.expected_projected}, got {projected_vm_count}"


@pytest.mark.parametrize(
    "cap,scheduled_removals,expected_removals",
    [
        (2, ["idle-3"], ["idle-3", "idle-1"]),
        (3, ["idle-2", "idle-3"], ["idle-2", "idle-3"]),
    ],
)
def test_run_preserves_scheduled_removals(
    monkeypatch, tmp_path, cap, scheduled_removals, expected_removals
):
    github = Mock()
    repo = github.get_repo.return_value
    repo.get_self_hosted_runners.return_value = []
    repo.get_workflow_runs.return_value = []
    instance_client = Mock(
        list=AsyncMock(return_value=SimpleNamespace(items=[], next_page_token=""))
    )
    monkeypatch.setattr(
        nebius_populate_vms, "InstanceServiceClient", Mock(return_value=instance_client)
    )
    idle = ["idle-1", "idle-2", "idle-3"]
    busy = ["busy-1"]
    monkeypatch.setattr(
        nebius_populate_vms,
        "filter_instances",
        AsyncMock(return_value=(idle + busy, idle, busy, scheduled_removals, [])),
    )
    args = Namespace(
        github_repo_owner="ydb-platform",
        github_repo="nbs",
        parent_id="project",
        flavor="light",
        max_vms_to_create=2,
        maximum_amount_of_vms_to_have=cap,
        extra_vms_if_needed=0,
    )
    output = tmp_path / "github-output"
    monkeypatch.setenv("GITHUB_OUTPUT", str(output))

    assert asyncio.run(nebius_populate_vms.run(github, Mock(), args))
    outputs = dict(line.split("=", 1) for line in output.read_text().splitlines())
    assert json.loads(outputs["VMS_TO_REMOVE"]) == expected_removals
    assert json.loads(outputs["VMS_TO_CREATE"]) == []


@pytest.mark.parametrize(
    "limit, offline, busy, other_states, previous_polls, expected_create, expected_broken, scheduler_name",
    [
        (2, 1, 1, [], BROKEN_VM_OFFLINE_ITERATIONS - 2, 0, 0, None),
        (2, 1, 1, [], BROKEN_VM_OFFLINE_ITERATIONS - 1, 0, 1, None),
        (2, 2, 1, [], FLEET_OFFLINE_ITERATIONS - 2, 0, 0, None),
        (2, 2, 0, [], FLEET_OFFLINE_ITERATIONS - 2, 0, 0, None),
        (2, 2, 0, [], FLEET_OFFLINE_ITERATIONS - 1, 2, 1, None),
        (2, 2, 0, ["CREATING"], FLEET_OFFLINE_ITERATIONS - 1, 1, 1, None),
        (2, 2, 0, ["STARTING", "DELETING"], FLEET_OFFLINE_ITERATIONS - 1, 0, 1, None),
        (2, 3, 0, ["CREATING", "DELETING"], FLEET_OFFLINE_ITERATIONS - 1, 0, 1, None),
        (2, 0, 0, ["STOPPED"] * 4, 0, 2, 0, None),
        (2, 0, 0, ["ERROR"] * 4, 0, 2, 0, None),
        (20, 19, 0, [], BROKEN_VM_OFFLINE_ITERATIONS - 1, 0, 0, None),
        (20, 19, 0, [], FLEET_OFFLINE_ITERATIONS - 2, 0, 0, None),
        (20, 19, 0, [], FLEET_OFFLINE_ITERATIONS - 1, 20, 5, None),
        (20, 19, 1, [], BROKEN_VM_OFFLINE_ITERATIONS - 1, 0, 0, "vm-19"),
        (20, 19, 1, [], FLEET_OFFLINE_ITERATIONS - 1, 0, 5, "vm-19"),
        (20, 18, 2, [], BROKEN_VM_OFFLINE_ITERATIONS - 1, 0, 5, "vm-18"),
        (20, 19, 1, [], BROKEN_VM_OFFLINE_ITERATIONS - 1, 0, 5, "vm-heavy"),
    ],
)
def test_run_waits_for_offline_vms_and_caps_total_vm_count(
    monkeypatch,
    tmp_path,
    limit,
    offline,
    busy,
    other_states,
    previous_polls,
    expected_create,
    expected_broken,
    scheduler_name,
):
    args = Namespace(
        github_repo_owner="ydb-platform",
        github_repo="nbs",
        parent_id="project",
        flavor="light",
        max_vms_to_create=limit,
        maximum_amount_of_vms_to_have=limit,
        extra_vms_if_needed=0,
    )
    labels = {"owner": "ydb-platform", "repo": "nbs", "runner-flavor": "light"}
    created_at = datetime.now(timezone.utc)
    instances = [
        SimpleNamespace(
            metadata=SimpleNamespace(
                id=f"vm-{i}", labels=labels, created_at=created_at
            ),
            status=SimpleNamespace(state=SimpleNamespace(name=state)),
        )
        for i, state in enumerate(["RUNNING"] * (offline + busy) + other_states)
    ]
    other_pool_vm = SimpleNamespace(
        metadata=SimpleNamespace(
            id="vm-heavy", labels={**labels, "runner-flavor": "heavy"}
        ),
        status=instances[0].status,
    )
    github = Mock()
    repo = github.get_repo.return_value
    repo.get_self_hosted_runners.return_value = [
        SimpleNamespace(
            id=i,
            name=f"vm-{i}",
            status="offline" if i < offline else "online",
            busy=i >= offline,
        )
        for i in range(offline + busy)
    ]
    repo.get_workflow_runs.return_value = []
    instance_client = Mock(
        list=AsyncMock(
            return_value=SimpleNamespace(
                items=[*instances, other_pool_vm], next_page_token=""
            )
        ),
        get=AsyncMock(return_value=instances[0]),
    )
    instance_client.operation_service.return_value.list = AsyncMock(
        return_value=SimpleNamespace(operations=[], next_page_token="")
    )
    monkeypatch.setattr(
        nebius_populate_vms, "InstanceServiceClient", Mock(return_value=instance_client)
    )
    output = tmp_path / "github-output"
    monkeypatch.setenv("GITHUB_OUTPUT", str(output))
    if scheduler_name:
        monkeypatch.setenv("RUNNER_ENVIRONMENT", "self-hosted")
        monkeypatch.setenv("RUNNER_NAME", scheduler_name)
    counts = {f"vm-{i}": previous_polls for i in range(offline)}

    result = asyncio.run(nebius_populate_vms.run(github, Mock(), args, counts))

    outputs = dict(line.split("=", 1) for line in output.read_text().splitlines())
    assert outputs["RUNNING_VMS_COUNT"] == str(offline + busy)
    assert int(outputs["DATE"]) > 0
    assert len(json.loads(outputs["VMS_TO_CREATE"])) == expected_create
    assert json.loads(outputs["VMS_TO_REMOVE"]) == []
    assert len(json.loads(outputs["BROKEN_VMS_TO_REMOVE"])) == expected_broken
    assert result is bool(expected_create or expected_broken)


def test_run_skips_poll_when_own_runner_reports_offline(monkeypatch, tmp_path):
    args = Namespace(
        github_repo_owner="ydb-platform",
        github_repo="nbs",
        parent_id="project",
        flavor="heavy",
    )
    instance = SimpleNamespace(
        metadata=SimpleNamespace(
            id="vm-heavy",
            labels={"owner": "ydb-platform", "repo": "nbs", "runner-flavor": "heavy"},
        ),
        status=SimpleNamespace(state=SimpleNamespace(name="RUNNING")),
    )
    instance_client = Mock(
        list=AsyncMock(
            return_value=SimpleNamespace(items=[instance], next_page_token="")
        )
    )
    monkeypatch.setattr(
        nebius_populate_vms, "InstanceServiceClient", Mock(return_value=instance_client)
    )
    github = Mock()
    repo = github.get_repo.return_value
    repo.get_self_hosted_runners.return_value = [
        SimpleNamespace(name="vm-light", status="offline", busy=False),
        SimpleNamespace(name="vm-heavy", status="offline", busy=False),
    ]
    output = tmp_path / "github-output"
    monkeypatch.setenv("GITHUB_OUTPUT", str(output))
    monkeypatch.setenv("RUNNER_ENVIRONMENT", "self-hosted")
    monkeypatch.setenv("RUNNER_NAME", "vm-light")
    counts = {"vm-heavy": FLEET_OFFLINE_ITERATIONS - 1}

    assert not asyncio.run(nebius_populate_vms.run(github, Mock(), args, counts))

    outputs = dict(line.split("=", 1) for line in output.read_text().splitlines())
    assert outputs["RUNNING_VMS_COUNT"] == "1"
    assert json.loads(outputs["VMS_TO_CREATE"]) == []
    assert json.loads(outputs["VMS_TO_REMOVE"]) == []
    assert json.loads(outputs["BROKEN_VMS_TO_REMOVE"]) == []
    assert counts == {}
    repo.get_workflow_runs.assert_not_called()
