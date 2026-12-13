"""Controlled HDFS 2-DataNode storage failover drill with WebHDFS byte verification."""

from __future__ import annotations

from collections import deque
import hashlib
import json
from pathlib import Path
import threading
import time
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import urlparse
from urllib.request import urlopen

from .cluster_http import docker_api_request

_MAX_PROBE_BYTES = 16 * 1024 * 1024


def _http_get_json(url: str, *, timeout: float = 3.0) -> dict[str, Any]:
    with urlopen(url, timeout=timeout) as resp:
        return json.loads(resp.read(2 * 1024 * 1024).decode("utf-8"))


def _parse_jmx_nodes(raw: Any) -> list[str]:
    if not isinstance(raw, str) or not raw.strip():
        return []
    try:
        mapping = json.loads(raw)
    except ValueError:
        return []
    if not isinstance(mapping, dict):
        return []
    return sorted(str(host).split(":")[0] for host in mapping)


def read_hdfs_topology(webhdfs_url: str | None, *, timeout: float = 3.0) -> dict[str, Any]:
    """Query NameNode JMX for live/dead DataNodes and block replication health."""
    empty: dict[str, Any] = {
        "reachable": False,
        "live_datanodes": 0,
        "dead_datanodes": 0,
        "stale_datanodes": 0,
        "live_nodes": [],
        "dead_nodes": [],
        "under_replicated_blocks": 0,
        "missing_blocks": 0,
        "blocks_total": 0,
        "replication_factor": None,
    }
    if not webhdfs_url:
        return empty
    base = webhdfs_url.rstrip("/")
    try:
        state_beans = _http_get_json(
            f"{base}/jmx?qry=Hadoop:service=NameNode,name=FSNamesystemState",
            timeout=timeout,
        ).get("beans") or []
        info_beans = _http_get_json(
            f"{base}/jmx?qry=Hadoop:service=NameNode,name=NameNodeInfo",
            timeout=timeout,
        ).get("beans") or []
    except (HTTPError, URLError, OSError, ValueError):
        return empty
    if not state_beans:
        return empty
    st = state_beans[0]
    info = info_beans[0] if info_beans else {}

    rep_factor: int | None = None
    for probe_path in (
        "/instacart/warehouse/instacart/products/metadata/version-hint.text",
        "/instacart/warehouse/instacart/orders/metadata/version-hint.text",
    ):
        try:
            fs = _http_get_json(
                f"{base}/webhdfs/v1{probe_path}?op=GETFILESTATUS",
                timeout=timeout,
            ).get("FileStatus") or {}
            if fs.get("replication"):
                rep_factor = int(fs["replication"])
                break
        except (HTTPError, URLError, OSError, ValueError):
            continue

    return {
        "reachable": True,
        "live_datanodes": int(st.get("NumLiveDataNodes") or 0),
        "dead_datanodes": int(st.get("NumDeadDataNodes") or 0),
        "stale_datanodes": int(st.get("NumStaleDataNodes") or 0),
        "live_nodes": _parse_jmx_nodes(info.get("LiveNodes")),
        "dead_nodes": _parse_jmx_nodes(info.get("DeadNodes")),
        "under_replicated_blocks": int(st.get("UnderReplicatedBlocks") or 0),
        "missing_blocks": int(info.get("NumberOfMissingBlocks") or 0),
        "blocks_total": int(st.get("BlocksTotal") or 0),
        "replication_factor": rep_factor,
    }


def _pick_iceberg_probe_file(webhdfs_url: str, *, timeout: float = 3.0) -> str:
    base = webhdfs_url.rstrip("/")
    for data_dir in (
        "/instacart/warehouse/instacart/products/data",
        "/instacart/warehouse/instacart/user_features/data",
    ):
        try:
            statuses = (
                _http_get_json(f"{base}/webhdfs/v1{data_dir}?op=LISTSTATUS", timeout=timeout)
                .get("FileStatuses", {})
                .get("FileStatus")
                or []
            )
            parquet_files = [
                f for f in statuses
                if f.get("type") == "FILE"
                and str(f.get("pathSuffix", "")).endswith(".parquet")
                and 0 < int(f.get("length") or 0) <= _MAX_PROBE_BYTES
            ]
            if parquet_files:
                parquet_files.sort(key=lambda f: int(f.get("length") or 0))
                return f"{data_dir}/{parquet_files[0]['pathSuffix']}"
        except (HTTPError, URLError, OSError, ValueError):
            continue
    return "/instacart/warehouse/instacart/products/metadata/version-hint.text"


def _webhdfs_open_with_host(webhdfs_url: str, hdfs_path: str, *, timeout: float = 8.0) -> tuple[str, int, str]:
    """Read an HDFS file via WebHDFS noredirect=true and return (datanode_host, bytes, sha256)."""
    base = webhdfs_url.rstrip("/")
    rel = "/" + hdfs_path.lstrip("/")
    meta = _http_get_json(f"{base}/webhdfs/v1{rel}?op=OPEN&noredirect=true", timeout=timeout)
    location = str(meta.get("Location") or "")
    if not location:
        raise RuntimeError(f"WebHDFS did not return a DataNode Location for {rel}")
    served_by = urlparse(location).hostname or urlparse(location).netloc or "unknown"
    digest = hashlib.sha256()
    total_bytes = 0
    with urlopen(location, timeout=timeout) as resp:
        while True:
            chunk = resp.read(65_536)
            if not chunk:
                break
            digest.update(chunk)
            total_bytes += len(chunk)
    if total_bytes <= 0:
        raise RuntimeError(f"WebHDFS returned 0 bytes for {rel}")
    return served_by, total_bytes, digest.hexdigest()


class HdfsFailoverRunner:
    """Stop datanode-2, prove surviving Iceberg/HDFS byte reads, and revive to 2/2."""

    def __init__(
        self,
        *,
        webhdfs_url: str | None = None,
        target_container: str | None = None,
        docker_socket_path: str = "/var/run/docker.sock",
        dead_timeout_seconds: float = 45.0,
        revive_timeout_seconds: float = 45.0,
        poll_interval_seconds: float = 1.0,
    ) -> None:
        self._webhdfs_url = webhdfs_url
        self._target_container = target_container
        self._socket_path = docker_socket_path
        self._dead_timeout = float(dead_timeout_seconds)
        self._revive_timeout = float(revive_timeout_seconds)
        self._poll_interval = float(poll_interval_seconds)
        self._lock = threading.Lock()
        self._started: float | None = None
        self._state: dict[str, Any] = {
            "running": False,
            "phase": "idle",
            "failed_phase": None,
            "progress_pct": 0,
            "elapsed_seconds": 0.0,
            "target_container": target_container or "",
            "error": None,
            "logs": deque(maxlen=40),
            "evidence": {},
        }

    def is_available(self) -> bool:
        return bool(self._webhdfs_url and self._target_container and Path(self._socket_path).exists())

    def is_running(self) -> bool:
        with self._lock:
            return bool(self._state["running"])

    def _snapshot_locked(self, topology: dict[str, Any]) -> dict[str, Any]:
        available = self.is_available()
        result = {
            **self._state,
            "available": available,
            "logs": list(self._state["logs"]),
            "evidence": dict(self._state["evidence"]),
            "topology": topology,
        }
        if result["running"] and self._started is not None:
            result["elapsed_seconds"] = round(time.monotonic() - self._started, 2)
        if not available and result["phase"] == "idle":
            result["phase"] = "unavailable"
        return result

    def snapshot(self) -> dict[str, Any]:
        topology = read_hdfs_topology(self._webhdfs_url)
        with self._lock:
            return self._snapshot_locked(topology)

    def _log(self, message: str, *, phase: str, progress: int) -> None:
        with self._lock:
            self._state.update(phase=phase, progress_pct=progress)
            self._state["logs"].append(message)

    def start(self) -> dict[str, Any]:
        if not self.is_available():
            raise RuntimeError(
                "HDFS DataNode failover drill requires WebHDFS and an explicitly owned Docker datanode-2 container; unavailable in read-only/Kubernetes deployments."
            )
        topology = read_hdfs_topology(self._webhdfs_url)
        with self._lock:
            if self._state["running"]:
                return self._snapshot_locked(topology)
            status, info = docker_api_request(
                self._socket_path, "GET", f"/containers/{self._target_container}/json"
            )
            service_label = (info.get("Config", {}).get("Labels") or {}).get("com.docker.compose.service")
            if status != 200 or service_label != "datanode-2":
                raise RuntimeError("Configured HDFS failover container ownership (datanode-2) could not be verified.")
            if not info.get("State", {}).get("Running"):
                raise RuntimeError("datanode-2 must be running before starting the failover drill.")
            if not topology["reachable"] or topology["live_datanodes"] < 2:
                raise RuntimeError(
                    f"Healthy 2-DataNode baseline required before drill (currently {topology['live_datanodes']} live)."
                )
            if topology["missing_blocks"] > 0:
                raise RuntimeError(f"HDFS reports {topology['missing_blocks']} missing blocks; cannot run failover drill.")
            self._started = time.monotonic()
            self._state.update(
                running=True,
                phase="baseline",
                failed_phase=None,
                progress_pct=10,
                elapsed_seconds=0.0,
                error=None,
                logs=deque(maxlen=40),
                evidence={
                    "baseline_live_datanodes": topology["live_datanodes"],
                    "baseline_replication_factor": topology["replication_factor"] or 2,
                    "degraded_confirmed": False,
                    "checksum_match": False,
                    "healed_confirmed": False,
                },
            )
            threading.Thread(
                target=self._run_drill,
                args=(str(info["Id"]), int(topology["live_datanodes"]), int(topology["under_replicated_blocks"])),
                daemon=True,
            ).start()
            return self._snapshot_locked(topology)

    def _run_drill(self, container_id: str, baseline_live: int, baseline_under: int) -> None:
        assert self._webhdfs_url is not None
        stopped = False
        current_phase = "baseline"
        try:
            target_path = _pick_iceberg_probe_file(self._webhdfs_url)
            base_host, base_bytes, base_sha = _webhdfs_open_with_host(self._webhdfs_url, target_path)
            with self._lock:
                self._state["evidence"].update(
                    target_path=target_path,
                    baseline_served_by=base_host,
                    baseline_bytes=base_bytes,
                    baseline_sha256=base_sha,
                )
            self._log(
                f"Baseline verified ({baseline_live}/{baseline_live} Live): read {base_bytes:,} B of {target_path} from {base_host} (sha256={base_sha[:12]}).",
                phase="baseline",
                progress=20,
            )

            current_phase = "stopping"
            self._log(
                f"Stopping {self._target_container} and waiting for NameNode dead-DataNode detection (~15s)...",
                phase="stopping",
                progress=35,
            )
            stopped = True
            stop_status, _ = docker_api_request(
                self._socket_path, "POST", f"/containers/{container_id}/stop?t=5", timeout=15.0
            )
            if stop_status not in (204, 304):
                raise RuntimeError(f"Docker stop failed for {self._target_container} (HTTP {stop_status})")

            deadline = time.monotonic() + self._dead_timeout
            degraded_topo: dict[str, Any] | None = None
            while time.monotonic() < deadline:
                topo = read_hdfs_topology(self._webhdfs_url)
                if topo["reachable"] and topo["live_datanodes"] <= baseline_live - 1 and topo["dead_datanodes"] >= 1:
                    degraded_topo = topo
                    break
                time.sleep(self._poll_interval)
            if degraded_topo is None:
                raise RuntimeError("Timed out waiting for NameNode JMX to mark datanode-2 dead.")

            with self._lock:
                self._state["evidence"].update(
                    degraded_confirmed=True,
                    degraded_live_datanodes=degraded_topo["live_datanodes"],
                    degraded_dead_datanodes=degraded_topo["dead_datanodes"],
                    degraded_live_nodes=degraded_topo["live_nodes"],
                    degraded_dead_nodes=degraded_topo["dead_nodes"],
                )
            self._log(
                f"NameNode confirmed degraded topology: {degraded_topo['live_datanodes']} live ({', '.join(degraded_topo['live_nodes'])}), "
                f"{degraded_topo['dead_datanodes']} dead ({', '.join(degraded_topo['dead_nodes'])}).",
                phase="reading",
                progress=60,
            )

            current_phase = "reading"
            deg_host, deg_bytes, deg_sha = _webhdfs_open_with_host(self._webhdfs_url, target_path)
            if deg_bytes != base_bytes or deg_sha != base_sha:
                raise RuntimeError(
                    f"Degraded read mismatch: got {deg_bytes} B ({deg_sha[:12]}), expected {base_bytes} B ({base_sha[:12]})."
                )
            with self._lock:
                self._state["evidence"].update(
                    degraded_served_by=deg_host,
                    degraded_bytes=deg_bytes,
                    degraded_sha256=deg_sha,
                    checksum_match=True,
                    read_errors=0,
                )
            self._log(
                f"Surviving Iceberg read verified: {deg_bytes:,} B served by {deg_host} (sha256={deg_sha[:12]}, 0 errors).",
                phase="reviving",
                progress=80,
            )

            current_phase = "reviving"
            start_status, _ = docker_api_request(
                self._socket_path, "POST", f"/containers/{container_id}/start", timeout=15.0
            )
            if start_status not in (204, 304):
                raise RuntimeError(f"Docker start failed for {self._target_container} (HTTP {start_status})")
            stopped = False

            heal_deadline = time.monotonic() + self._revive_timeout
            healed_topo: dict[str, Any] | None = None
            while time.monotonic() < heal_deadline:
                topo = read_hdfs_topology(self._webhdfs_url)
                if (
                    topo["reachable"]
                    and topo["live_datanodes"] >= baseline_live
                    and topo["dead_datanodes"] == 0
                    and topo["under_replicated_blocks"] <= baseline_under
                    and topo["missing_blocks"] == 0
                ):
                    healed_topo = topo
                    break
                time.sleep(self._poll_interval)
            if healed_topo is None:
                raise RuntimeError(f"datanode-2 restarted, but timed out waiting for {baseline_live}/{baseline_live} live and 0 under-replicated blocks.")

            with self._lock:
                self._state["evidence"].update(
                    healed_confirmed=True,
                    post_live_datanodes=healed_topo["live_datanodes"],
                    post_under_replicated_blocks=healed_topo["under_replicated_blocks"],
                    post_missing_blocks=healed_topo["missing_blocks"],
                )
            self._log(
                f"Revived & healed: {healed_topo['live_datanodes']}/{baseline_live} Live DataNodes, "
                f"{healed_topo['under_replicated_blocks']} under-replicated, {healed_topo['missing_blocks']} missing.",
                phase="completed",
                progress=100,
            )
        except Exception as exc:
            with self._lock:
                self._state["failed_phase"] = current_phase
                self._state["error"] = str(exc)
                self._state["phase"] = "failed"
                self._state["logs"].append(f"Failover drill error ({current_phase}): {exc}")
        finally:
            if stopped:
                try:
                    rev_status, _ = docker_api_request(
                        self._socket_path, "POST", f"/containers/{container_id}/start", timeout=15.0
                    )
                    if rev_status not in (204, 304):
                        raise RuntimeError(f"HTTP {rev_status}")
                    with self._lock:
                        self._state["logs"].append(f"Safety revival restarted {self._target_container}.")
                except Exception as rev_exc:
                    with self._lock:
                        self._state["evidence"]["revival_error"] = str(rev_exc)
                        self._state["logs"].append(f"CRITICAL: failed to restart {self._target_container}: {rev_exc}")
            with self._lock:
                self._state["running"] = False
                if self._started is not None:
                    self._state["elapsed_seconds"] = round(time.monotonic() - self._started, 2)
