import logging
import os
import subprocess
import yatest.common

from yatest.common.network import PortManager


def test_ignore_unknown_conf_params():

    BINARY_PATH = yatest.common.binary_path(
        "cloud/blockstore/apps/client/blockstore-client")

    CONF = yatest.common.test_source_path(
        "data/nbs-client-unknown-params.txt")

    # blockstore-client silently ignores unexisting --config file,
    # so make sure file exists at test path
    assert os.path.exists(CONF)

    WAIT_TIMEOUT = 100

    with PortManager() as port_manager:
        # Nothing must listen on the port, so 'ping' fails by --timeout.
        # A fixed port from the config may be taken by another test.
        unused_port = port_manager.get_port()

        # Use the simple 'ping' command. It parses the --config file and can
        # run without any server
        args = [BINARY_PATH] + [
            "ping",
            "--config", CONF,
            "--port", str(unused_port),
            "--timeout", "1",
            "--skip-cert-verification"]

        logging.info(f"""run: {args}""")

        process = subprocess.Popen(
            args,
            stdin=None,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE)

        try:
            outs, errs = process.communicate(timeout=WAIT_TIMEOUT)
        except subprocess.TimeoutExpired:
            process.kill()
            assert False, "blockstore-client reasonable timeout expired"

    # - yexception is thrown by protobuf parser and logged in case of unknown
    #   params found
    # - E_CANCELLED logged expected in case of correct config and exit by
    #   --timeout option

    for stream in [outs, errs]:
        assert not ("yexception" in stream.decode("utf-8"))

    assert "Some unknown parameters ignored in config file" in errs.decode("utf-8")
    assert "E_CANCELLED" in outs.decode("utf-8")
