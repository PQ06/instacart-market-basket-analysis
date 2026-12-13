"""Unit tests for HDFS 2-DataNode storage failover runner and safety revival."""

from __future__ import annotations

import hashlib
import time
from pathlib import Path
from typing import Any

import pytest

from src.module4.dashboard import hdfs_failover as hf


def _topo(live: int, dead: int, under: int = 0, missing: int = 0, rep: int = 2) -> dict[str, Any]:
    return {
        "reachable": True,
        "live_datanodes": live,
        "dead_datanodes": dead,
        "stale_datanodes": 0,
        "live_nodes": ["datanode", "datanode-2"][:live],
        "dead_nodes": ["datanode-2"] if dead else [],
        "under_replicated_blocks": under,
        "missing_blocks": missing,
        "blocks_total": 42,
        "replication_factor": rep,
    }


def _wait_done(runner: hf.HdfsFailoverRunner, timeout: float = 5.0) -> dict[str, Any]:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        snap = runner.snapshot()
        if not snap["running"]:
            return snap
        time.sleep(0.02)
    raise AssertionError("Failover runner did not finish in time")


def test_hdfs_failover_happy_path_verifies_sha256_and_heals(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    sock = tmp_path / "docker.sock"
    sock.write_text("", encoding="utf-8")

    payload = b"PAR1-iceberg-products-test-bytes-PAR1"
    expected_sha = hashlib.sha256(payload).hexdigest()
    docker_calls: list[tuple[str, str]] = []
    dn2_stopped = {"value": False}

    def fake_topo(_url: str | None, *, timeout: float = 3.0) -> dict[str, Any]:
        return _topo(1, 1, 5) if dn2_stopped["value"] else _topo(2, 0, 0)

    def fake_docker(_sock: str, method: str, path: str, *, timeout: float = 5.0) -> tuple[int, dict[str, Any]]:
        docker_calls.append((method, path))
        if method == "GET":
            return 200, {
                "Id": "cid-dn2",
                "Config": {"Labels": {"com.docker.compose.service": "datanode-2"}},
                "State": {"Running": True},
            }
        if path.endswith("/stop?t=5"):
            dn2_stopped["value"] = True
        elif path.endswith("/start"):
            dn2_stopped["value"] = False
        return 204, {}

    reads = iter([
        ("datanode-2", len(payload), expected_sha),
        ("datanode", len(payload), expected_sha),
    ])

    monkeypatch.setattr(hf, "read_hdfs_topology", fake_topo)
    monkeypatch.setattr(hf, "docker_api_request", fake_docker)
    monkeypatch.setattr(hf, "_pick_iceberg_probe_file", lambda _u: "/instacart/warehouse/instacart/products/data/part-0.parquet")
    monkeypatch.setattr(hf, "_webhdfs_open_with_host", lambda _u, _p: next(reads))

    runner = hf.HdfsFailoverRunner(
        webhdfs_url="http://namenode:9870",
        target_container="instacart-datanode-2-1",
        docker_socket_path=str(sock),
        poll_interval_seconds=0.01,
    )
    started = runner.start()
    assert started["running"] is True
    done = _wait_done(runner)

    assert done["phase"] == "completed"
    assert done["error"] is None
    ev = done["evidence"]
    assert ev["degraded_confirmed"] is True
    assert ev["degraded_served_by"] == "datanode"
    assert ev["checksum_match"] is True
    assert ev["read_errors"] == 0
    assert ev["healed_confirmed"] is True
    assert ("POST", "/containers/cid-dn2/stop?t=5") in docker_calls
    assert ("POST", "/containers/cid-dn2/start") in docker_calls


def test_hdfs_failover_safety_finally_restarts_datanode_on_read_failure(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    sock = tmp_path / "docker.sock"
    sock.write_text("", encoding="utf-8")

    docker_calls: list[tuple[str, str]] = []
    dn2_stopped = {"value": False}

    def fake_topo(_url: str | None, *, timeout: float = 3.0) -> dict[str, Any]:
        return _topo(1, 1, 4) if dn2_stopped["value"] else _topo(2, 0, 0)

    monkeypatch.setattr(hf, "read_hdfs_topology", fake_topo)

    def fake_docker(_sock: str, method: str, path: str, *, timeout: float = 5.0) -> tuple[int, dict[str, Any]]:
        docker_calls.append((method, path))
        if method == "GET":
            return 200, {
                "Id": "cid-dn2",
                "Config": {"Labels": {"com.docker.compose.service": "datanode-2"}},
                "State": {"Running": True},
            }
        if path.endswith("/stop?t=5"):
            dn2_stopped["value"] = True
        elif path.endswith("/start"):
            dn2_stopped["value"] = False
        return 204, {}

    call_n = {"n": 0}

    def fake_open(_u: str, _p: str) -> tuple[str, int, str]:
        call_n["n"] += 1
        if call_n["n"] == 1:
            return ("datanode", 100, "a" * 64)
        raise RuntimeError("simulated read failure while degraded")

    monkeypatch.setattr(hf, "docker_api_request", fake_docker)
    monkeypatch.setattr(hf, "_pick_iceberg_probe_file", lambda _u: "/instacart/warehouse/instacart/products/data/part-0.parquet")
    monkeypatch.setattr(hf, "_webhdfs_open_with_host", fake_open)

    runner = hf.HdfsFailoverRunner(
        webhdfs_url="http://namenode:9870",
        target_container="instacart-datanode-2-1",
        docker_socket_path=str(sock),
        poll_interval_seconds=0.01,
    )
    runner.start()
    done = _wait_done(runner)

    assert done["phase"] == "failed"
    assert done["failed_phase"] == "reading"
    assert "simulated read failure" in str(done["error"])
    assert ("POST", "/containers/cid-dn2/start") in docker_calls


def test_hdfs_failover_rejects_degraded_preflight_and_readonly_snapshot(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    sock = tmp_path / "docker.sock"
    sock.write_text("", encoding="utf-8")

    monkeypatch.setattr(hf, "read_hdfs_topology", lambda _u, **_: _topo(1, 1, 3))
    monkeypatch.setattr(
        hf,
        "docker_api_request",
        lambda *_a, **_kw: (
            200,
            {"Id": "cid-dn2", "Config": {"Labels": {"com.docker.compose.service": "datanode-2"}}, "State": {"Running": True}},
        ),
    )

    runner = hf.HdfsFailoverRunner(
        webhdfs_url="http://namenode:9870",
        target_container="instacart-datanode-2-1",
        docker_socket_path=str(sock),
    )
    with pytest.raises(RuntimeError, match="Healthy 2-DataNode baseline required"):
        runner.start()

    ro = hf.HdfsFailoverRunner(webhdfs_url="http://namenode:9870", target_container=None, docker_socket_path=str(sock))
    snap = ro.snapshot()
    assert snap["available"] is False
    assert snap["phase"] == "unavailable"
    assert snap["topology"]["live_datanodes"] == 1
