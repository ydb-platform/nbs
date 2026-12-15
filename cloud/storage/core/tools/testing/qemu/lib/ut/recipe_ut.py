import os
from contextlib import ExitStack
from datetime import datetime, timedelta
from types import SimpleNamespace
from unittest import mock

import pytest

import library.python.retry as retry_module
from cloud.storage.core.tools.testing.qemu.lib import recipe


def test_recipe_set_env_updates_current_process_and_recipe_env():
    env_name = "QEMU_TEST_VALUE__2"

    with mock.patch.dict(os.environ, {}, clear=False):
        os.environ.pop(env_name, None)
        with mock.patch.object(
            recipe.library.python.testing.recipe,
            "set_env",
        ) as persist_env:
            recipe.recipe_set_env("QEMU_TEST_VALUE", 123, guest_index=2)

        assert os.environ[env_name] == "123"
        persist_env.assert_called_once_with(env_name, "123")


def test_process_coredumps_does_not_fallback_to_port_22():
    args = SimpleNamespace(instance_count=1, ssh_user="qemu")

    with mock.patch.dict(
        os.environ,
        {"QEMU_SSH_KEY": "/test/id_rsa"},
        clear=False,
    ):
        os.environ.pop("QEMU_FORWARDING_PORT", None)
        with mock.patch.object(
            recipe,
            "_process_instance_coredumps",
        ) as process_instance_coredumps:
            recipe._process_coredumps(args)

    process_instance_coredumps.assert_not_called()


def test_process_coredumps_uses_same_process_recipe_env():
    args = SimpleNamespace(instance_count=1, ssh_user="qemu")

    with mock.patch.dict(os.environ, {}, clear=False):
        os.environ.pop("QEMU_FORWARDING_PORT", None)
        os.environ.pop("QEMU_SSH_KEY", None)
        with mock.patch.object(
            recipe.library.python.testing.recipe,
            "set_env",
        ):
            recipe.recipe_set_env("QEMU_FORWARDING_PORT", "45757")
            recipe.recipe_set_env("QEMU_SSH_KEY", "/test/id_rsa")

        with mock.patch.object(
            recipe,
            "_process_instance_coredumps",
        ) as process_instance_coredumps:
            recipe._process_coredumps(args)

    process_instance_coredumps.assert_called_once_with(
        user="qemu",
        port=45757,
        key="/test/id_rsa",
    )


@pytest.mark.parametrize("ssh_ready", [True, False])
def test_start_instance_only_enables_coredump_collection_when_ssh_is_ready(ssh_ready):
    args = SimpleNamespace(instance_count=1, shared_nic_port=0, invoke_test=False, ssh_user="qemu")
    events = []

    qemu = mock.Mock()
    qemu.qemu_bin.stderr_file_name = "/test/qemu.err"
    qemu.qemu_bin.daemon.process.pid = 123
    qemu.get_ssh_port.return_value = 45757

    def wait_for_ssh(*_):
        if not ssh_ready:
            raise TimeoutError("Guest SSH did not become ready")
        events.append("ssh-ready")

    patches = [
        mock.patch.dict(os.environ, {"QEMU_SSH_KEY": "/test/id_rsa", "QEMU_FORWARDING_PORT": "12345"}),
        mock.patch.object(recipe.library.python.testing.recipe, "set_env"),
        mock.patch.object(recipe, "_get_vm_virtio", return_value="none"),
        mock.patch.object(recipe, "get_mount_paths", return_value=[]),
        mock.patch.object(recipe, "_get_vm_use_virtiofs_server", return_value=False),
        mock.patch.object(recipe, "_get_qemu_kvm", return_value="qemu"),
        mock.patch.object(recipe, "_get_qemu_firmware", return_value="firmware"),
        mock.patch.object(recipe, "_get_qemu_bios", return_value=None),
        mock.patch.object(recipe, "_get_rootfs", return_value="rootfs"),
        mock.patch.object(recipe, "_get_kernel", return_value=None),
        mock.patch.object(recipe, "_get_kcmdline", return_value=None),
        mock.patch.object(recipe, "_get_initrd", return_value=None),
        mock.patch.object(recipe, "_get_vm_mem", return_value="1G"),
        mock.patch.object(recipe, "_get_vm_proc", return_value="1"),
        mock.patch.object(recipe, "_get_qemu_options", return_value=[]),
        mock.patch.object(recipe, "_get_vm_enable_kvm", return_value=False),
        mock.patch.object(recipe, "_get_num_request_queues", return_value=1),
        mock.patch.object(recipe, "_get_chardev_reconnect", return_value=None),
        mock.patch.object(recipe, "_get_virtiofs_migration", return_value=None),
        mock.patch.object(recipe, "Qemu", return_value=qemu),
        mock.patch.object(recipe, "append_recipe_err_files"),
        mock.patch.object(recipe, "_get_ssh_user", return_value="qemu"),
        mock.patch.object(recipe, "_get_ssh_key", return_value="/test/id_rsa"),
        mock.patch.object(recipe, "SshToGuest", return_value=SimpleNamespace(port=45757)),
        mock.patch.object(recipe, "_wait_ssh", side_effect=wait_for_ssh),
        mock.patch.object(
            recipe,
            "setup_coredumps",
            side_effect=lambda *_: events.append("coredumps"),
        ),
        mock.patch.object(
            recipe,
            "_prepare_test_environment",
            side_effect=lambda *_: events.append("guest-setup"),
        ),
        mock.patch.object(recipe, "recipe_get_env", return_value=None),
        mock.patch("builtins.open", mock.mock_open()),
    ]

    with ExitStack() as stack:
        for patch in patches:
            stack.enter_context(patch)

        if ssh_ready:
            recipe.start_instance(args, 0)
            assert os.environ["QEMU_FORWARDING_PORT"] == "45757"
            assert events == ["ssh-ready", "coredumps", "guest-setup"]
        else:
            with pytest.raises(TimeoutError, match="Guest SSH did not become ready"):
                recipe.start_instance(args, 0)
            with mock.patch.object(recipe, "_process_instance_coredumps") as collect:
                recipe._process_coredumps(args)
            collect.assert_not_called()


def test_start_retries_three_times_after_ssh_timeouts():
    start_time = datetime(2026, 1, 1)
    clock = mock.Mock(side_effect=[start_time + timedelta(minutes=6 * attempt) for attempt in range(5)])
    retry_datetime = SimpleNamespace(datetime=SimpleNamespace(now=clock), timedelta=timedelta)
    error = TimeoutError("Guest SSH did not become ready")

    with mock.patch.object(retry_module, "datetime", retry_datetime), mock.patch.object(
        recipe, "_start", side_effect=error
    ) as start, mock.patch.object(recipe, "stop") as stop:
        with pytest.raises(TimeoutError, match="Guest SSH did not become ready"):
            recipe.start([])

    assert start.call_count == 4
    assert stop.call_count == 4


def test_stop_continues_after_a_guest_has_exited(tmp_path, monkeypatch):
    pid_file = tmp_path / "qemu.pid"
    pid_file.write_text("123\n456\n")
    monkeypatch.setattr(recipe, "PID_FILE", pid_file)
    monkeypatch.setattr(recipe, "_parse_args", lambda _: SimpleNamespace(instance_count=2))
    monkeypatch.setattr(recipe, "recipe_set_env", mock.Mock())
    monkeypatch.setattr(recipe, "_process_coredumps", mock.Mock())
    monkeypatch.setattr(recipe, "process_recipe_err_files", lambda _: [])
    kill = mock.Mock(side_effect=[ProcessLookupError(), None])
    monkeypatch.setattr(recipe.os, "kill", kill)

    recipe.stop([])

    assert kill.call_args_list == [mock.call(123, recipe.signal.SIGTERM), mock.call(456, recipe.signal.SIGTERM)]
    assert not pid_file.exists()
