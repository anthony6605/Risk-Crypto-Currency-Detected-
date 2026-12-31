"""The Dagster watchdog: scripts/dagster_supervisor.sh and orchestration/healthcheck.py.

The script tests run the real script with short timings and fake commands in place of
dagster dev and the health check.
"""
import json
import os
import signal
import subprocess
import threading
import time
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

import pytest

from orchestration.healthcheck import code_locations_loaded, main

SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "dagster_supervisor.sh"

# Stands in for dagster dev: runs until it gets SIGTERM, then writes a file and exits 0
FAKE_DAGSTER = 'trap "echo stopped > \\"$MARK\\"; exit 0" TERM; while :; do sleep 0.1; done'


# A Dagster that ignores SIGTERM, like dagster dev waiting on a frozen code server
STUCK_DAGSTER = 'trap "" TERM; while :; do sleep 0.1; done'


def start(tmp_path, health_cmd, grace=0, max_failures=3, command=FAKE_DAGSTER):
    env = {
        **os.environ,
        "MARK": str(tmp_path / "stopped"),
        "WATCHDOG_HEALTH_CMD": health_cmd,
        "WATCHDOG_INTERVAL_SECONDS": "0.2",
        "WATCHDOG_STARTUP_GRACE_SECONDS": str(grace),
        "WATCHDOG_MAX_FAILURES": str(max_failures),
        "WATCHDOG_STOP_TIMEOUT_SECONDS": "1",
    }
    return subprocess.Popen(["sh", str(SCRIPT), "sh", "-c", command], env=env,
                            stderr=subprocess.PIPE, text=True)


def test_dagster_is_stopped_and_the_script_fails_when_the_code_location_stays_down(tmp_path):
    process = start(tmp_path, health_cmd="false")
    assert process.wait(timeout=10) == 1  # non-zero, so restart: unless-stopped starts a new container
    assert (tmp_path / "stopped").exists()
    assert "3/3" in process.stderr.read()


def test_a_dagster_that_ignores_sigterm_is_killed(tmp_path):
    # Found in the kill -STOP test: dagster dev was still running 10 minutes after SIGTERM
    process = start(tmp_path, health_cmd="false", command=STUCK_DAGSTER)
    assert process.wait(timeout=10) == 1
    assert "did not stop" in process.stderr.read()


def test_failures_during_the_startup_grace_are_not_counted(tmp_path):
    process = start(tmp_path, health_cmd="false", grace=2)
    started = time.monotonic()
    process.wait(timeout=10)
    # 2 s of grace, then 3 failed checks 0.2 s apart
    assert time.monotonic() - started >= 2.4


def test_a_healthy_dagster_keeps_running(tmp_path):
    process = start(tmp_path, health_cmd="true")
    time.sleep(2)
    assert process.poll() is None
    process.terminate()
    process.wait(timeout=10)


def test_sigterm_is_passed_on_so_docker_compose_stop_is_clean(tmp_path):
    process = start(tmp_path, health_cmd="true")
    time.sleep(0.5)
    process.send_signal(signal.SIGTERM)
    assert process.wait(timeout=5) == 0  # the fake Dagster's own exit code
    assert (tmp_path / "stopped").exists()


def test_the_script_exits_when_dagster_exits_by_itself(tmp_path):
    process = start(tmp_path, health_cmd="true", command="sleep 0.3; exit 7")
    assert process.wait(timeout=5) == 7


def workspace(*load_types):
    return {"data": {"workspaceOrError": {"locationEntries": [
        {"name": "orchestration.definitions", "locationOrLoadError": load_type and {"__typename": load_type}}
        for load_type in load_types]}}}


@pytest.mark.parametrize("body, loaded", [
    (workspace("RepositoryLocation"), True),
    (workspace("PythonError"), False),  # what the web server returned for 24 hours on Dec 28 and 29
    (workspace(None), False),  # still loading
    (workspace(), False),
    ({"data": {"workspaceOrError": {"__typename": "PythonError"}}}, False),
    ({"errors": [{"message": "boom"}]}, False),
])
def test_only_a_loaded_code_location_is_healthy(body, loaded):
    assert code_locations_loaded(body) is loaded


def serve(handler_body, delay=0.0):
    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            time.sleep(delay)
            payload = json.dumps(handler_body).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        def log_message(self, *args):
            pass

    server = HTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server, f"http://127.0.0.1:{server.server_port}/graphql"


LOADED = workspace("RepositoryLocation")


def test_health_check_passes_against_a_loaded_web_server():
    server, url = serve(LOADED)
    try:
        assert main(url, timeout=5) == 0
    finally:
        server.shutdown()


def test_health_check_fails_when_the_web_server_is_too_slow():
    server, url = serve(LOADED, delay=2)
    try:
        started = time.monotonic()
        assert main(url, timeout=0.5) == 1
        assert time.monotonic() - started < 1.5
    finally:
        server.shutdown()


def test_health_check_fails_when_nothing_is_listening():
    server, url = serve(LOADED)
    server.shutdown()
    server.server_close()
    assert main(url, timeout=1) == 1
