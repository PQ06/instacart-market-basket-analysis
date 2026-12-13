"""Start or stop a Module 4D Web Control Room demo (fixture UI or full live Spark/Kafka stack)."""

from __future__ import annotations

import argparse
from datetime import datetime
import json
import os
from pathlib import Path
import re
import secrets
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
import uuid

ROOT = Path(__file__).resolve().parents[2]
COMPOSE_FILE = ROOT / "deploy" / "dashboard" / "compose.demo.yaml"
RUN_ID_PATTERN = re.compile(r"[a-f0-9]{12}\Z")
TASK_IMAGES = ("instacart-module4d-demo-api",)
LIVE_STREAM_CONTAINER = "instacart-stream-live"
LIVE_WEB_CONTAINER = "instacart-web-live"
LIVE_API_IMAGE = "instacart-module4d-api:live"

#: The demo's environment variables, cleared before a start so an inherited
#: value can never steer a new run.
DEMO_VARIABLES = (
    "MODULE4D_DEMO_TAG",
    "MODULE4D_DEMO_DATABASE",
    "MODULE4D_DEMO_ROOT_PASSWORD",
    "MODULE4D_DEMO_READONLY_USERNAME",
    "MODULE4D_DEMO_READONLY_PASSWORD",
    "MODULE4D_DEMO_TREND_NAMESPACE",
    "MODULE4D_DEMO_API_HOST_PORT",
)


class DemoError(RuntimeError):
    """A demo step could not complete."""


def env_file_for(run_id: str) -> Path:
    """Return the private environment file that owns one run."""
    return Path(tempfile.gettempdir()) / f"module4d-demo-{run_id}.env"


def project_for(run_id: str) -> str:
    """Return the Compose project name that owns one run."""
    return f"module4d-demo-{run_id}"


def compose_command(run_id: str, env_file: Path | None = None) -> list[str]:
    """Return the Compose invocation for one run."""
    actual_env = env_file or env_file_for(run_id)
    return [
        "docker",
        "compose",
        "--project-name",
        project_for(run_id),
        "--env-file",
        str(actual_env),
        "-f",
        str(COMPOSE_FILE),
    ]


def run(command: list[str], *, capture: bool = False) -> subprocess.CompletedProcess:
    """Run a command and fail with its output when it does not succeed."""
    result = subprocess.run(
        command,
        cwd=ROOT,
        check=False,
        capture_output=capture,
        text=True,
    )
    if result.returncode != 0:
        detail = (result.stderr or result.stdout or "").strip()
        raise DemoError(
            f"`{' '.join(command[:6])}` failed with exit code {result.returncode}: {detail[:400]}"
        )
    return result


def read_tag(env_file: Path) -> str:
    """Return the image tag recorded in the private environment file."""
    for line in env_file.read_text(encoding="utf-8").splitlines():
        if line.startswith("MODULE4D_DEMO_TAG="):
            return line.split("=", 1)[1]
    raise DemoError("the private environment file does not record a demo tag")


def create_environment_file(path: Path) -> None:
    """Write the private environment file that owns one demo run.

    The file is created with owner-only permissions and never overwritten.
    """
    tag = uuid.uuid4().hex[:12]
    values = {
        "MODULE4D_DEMO_TAG": tag,
        "MODULE4D_DEMO_DATABASE": f"module4d_demo_{tag}",
        "MODULE4D_DEMO_ROOT_PASSWORD": secrets.token_hex(32),
        "MODULE4D_DEMO_READONLY_USERNAME": "module4d_reader",
        "MODULE4D_DEMO_READONLY_PASSWORD": secrets.token_hex(32),
        "MODULE4D_DEMO_TREND_NAMESPACE": "module4d-demo",
        "MODULE4D_DEMO_API_HOST_PORT": "18000",
    }
    path = path.expanduser().resolve()
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(descriptor, "w", encoding="utf-8") as output:
        output.writelines(f"{key}={value}\n" for key, value in values.items())


def stop_demo(run_id: str, env_file: Path | None = None) -> None:
    """Stop the demo, remove its images and delete its private file."""
    if not RUN_ID_PATTERN.fullmatch(run_id):
        raise DemoError("run ID must be exactly 12 lowercase hexadecimal characters")
    actual_env = env_file or env_file_for(run_id)
    if not actual_env.is_file():
        raise DemoError(f"no private environment file exists for demo run {run_id}")
    try:
        run(compose_command(run_id, actual_env) + ["down", "--remove-orphans"])
    except DemoError as exc:
        raise DemoError(f"could not stop demo {run_id}; keeping its private file: {exc}") from exc
    tag = read_tag(actual_env)
    if not RUN_ID_PATTERN.fullmatch(tag):
        raise DemoError("the private environment file has an invalid image tag; keeping it")
    for name in TASK_IMAGES:
        inspect = subprocess.run(
            ["docker", "image", "inspect", f"{name}:{tag}"],
            check=False,
            capture_output=True,
        )
        if inspect.returncode == 0:
            remove = subprocess.run(
                ["docker", "image", "rm", "--force", f"{name}:{tag}"],
                check=False,
                capture_output=True,
            )
            if remove.returncode != 0:
                raise DemoError(f"could not remove the task-owned image {name}:{tag}")
    actual_env.unlink(missing_ok=True)
    print(f"Stopped and removed the task-owned demo {run_id}; tmpfs data was discarded.")


def start_demo(run_id: str | None = None, env_file: Path | None = None) -> str:
    """Start a complete demo session and return its run identifier."""
    for name in DEMO_VARIABLES:
        os.environ.pop(name, None)
    run_id = run_id or uuid.uuid4().hex[:12]
    if not RUN_ID_PATTERN.fullmatch(run_id):
        raise DemoError("run ID must be exactly 12 lowercase hexadecimal characters")
    env_file = env_file or env_file_for(run_id)
    env_file.unlink(missing_ok=True)
    try:
        create_environment_file(env_file)
        compose = compose_command(run_id, env_file)
        run(compose + ["config", "--quiet"])
        run(compose + ["build", "module4d-api"])
        run(compose + ["up", "-d", "module4d-mongo"])
        run(compose + ["run", "--rm", "fixture"])
        run(compose + ["up", "-d", "module4d-api"])
        run(compose + ["run", "--rm", "validator"])
    except Exception:
        print(f"Demo startup failed; cleaning only the task-owned run {run_id}.", file=sys.stderr)
        try:
            stop_demo(run_id, env_file)
        except DemoError:
            pass
        raise

    ports = {}
    for line in env_file.read_text(encoding="utf-8").splitlines():
        if "=" in line:
            key, _, value = line.partition("=")
            ports[key] = value
    api_port = ports.get("MODULE4D_DEMO_API_HOST_PORT", "18000")
    print(f"Module 4D Control Room is available at http://127.0.0.1:{api_port}/")
    print(f"API health: http://127.0.0.1:{api_port}/health")
    print(f"Run ID: {run_id}")
    print(f"Stop and discard the demo with: python scripts/dashboard/demo.py down {run_id}")
    return run_id


def _load_live_profile() -> dict[str, object]:
    if str(ROOT) not in sys.path:
        sys.path.insert(0, str(ROOT))
    from src.common.runtime import config_section, finite_number, positive_int, read_yaml_mapping

    root_cfg = read_yaml_mapping(ROOT / "config" / "pipeline.yaml")
    startup = dict(config_section(root_cfg, "dashboard", "startup"))
    for key in ("timeout_seconds", "warmup_events"):
        positive_int(startup[key], f"dashboard.startup.{key}")
    finite_number(startup["poll_interval_seconds"], "dashboard.startup.poll_interval_seconds", minimum=0.01)
    if not 50 <= startup["warmup_events"] <= 3000:
        raise DemoError("Startup warm-up must be within the scenario API's 50..3000 record limits")
    return root_cfg


def _ensure_full_dataset_prepared(scatter_weeks: int) -> None:
    """Verify full cleaned Parquet & synthesized event feed exist, bootstrapping empty workspaces."""
    if str(ROOT) not in sys.path:
        sys.path.insert(0, str(ROOT))
    from src.module1.stage_hdfs import validate_clean_parquets, validate_events_parquet

    clean_dir = ROOT / "data" / "clean"
    if not clean_dir.is_dir() or not any(clean_dir.iterdir()):
        raw_dir = ROOT / "data" / "raw"
        if not raw_dir.is_dir() or not any(raw_dir.glob("*.csv")):
            run([sys.executable, str(Path(__file__).resolve().parents[2] / "scripts" / "fetch_instacart.py")])
        run([
            sys.executable, "-m", "src.module1.clean",
            "--data-dir", str(ROOT / "data"),
            "--raw-dir", str(raw_dir),
            "--output-dir", str(clean_dir),
        ])
    try:
        validate_clean_parquets(clean_dir)
    except (FileNotFoundError, ValueError) as exc:
        raise DemoError(str(exc)) from exc
    feed_file = ROOT / "data" / "synthesized" / "latest" / "events.parquet"
    if not feed_file.is_file():
        run(
            [
                sys.executable, "-m", "src.module1.generate",
                "--data-dir", str(clean_dir),
                "--output-dir", str(ROOT / "data" / "synthesized" / "latest"),
                "--scatter-weeks", str(scatter_weeks),
                "--sort-by-event-time",
            ]
        )
    try:
        validate_events_parquet(feed_file)
    except (FileNotFoundError, ValueError) as exc:
        raise DemoError(str(exc)) from exc


def _active_run_is_ready(expected_run_id: str) -> bool:
    if not (
        (ROOT / "results" / "module1" / expected_run_id / "iceberg_commit.json").is_file()
        and (ROOT / "results" / "module2" / expected_run_id / "summary.json").is_file()
        and (ROOT / "results" / "module4" / expected_run_id / "performance.json").is_file()
    ):
        return False
    try:
        m2 = json.loads((ROOT / "results/module2" / expected_run_id / "summary.json").read_text())
        m4 = json.loads((ROOT / "results/module4" / expected_run_id / "summary.json").read_text())
    except (OSError, ValueError):
        return False
    if m2.get("status") != "passed" or m4.get("status") != "passed":
        return False
    check = subprocess.run(
        [
            "docker", "compose", "exec", "-T", "mongodb", "mongosh", "--quiet", "instacart", "--eval",
            (
                f"const d = db.module4_snapshot_readiness.findOne({{_id:'active'}}); "
                f"print(d && d.ready === true && d.run_id === '{expected_run_id}' ? 'READY' : 'MISSING');"
            ),
        ],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    return check.returncode == 0 and "READY" in check.stdout


def _warm_live_stream(port: int, settings: dict[str, object]) -> None:
    """Observe a processed primer and first publication before declaring readiness."""
    count = settings["warmup_events"]
    request = urllib.request.Request(
        f"http://127.0.0.1:{port}/api/v1/stream/trigger",
        data=json.dumps({"scenario": "normal", "count": count}).encode("utf-8"),
        headers={"Content-Type": "application/json"}, method="POST",
    )
    with urllib.request.urlopen(request, timeout=10) as response:
        receipt = json.load(response)
    if receipt["events_sent"] != count:
        raise DemoError("Startup warm-up did not acknowledge its requested record count")
    deadline = time.monotonic() + settings["timeout_seconds"]
    while time.monotonic() < deadline:
        try:
            with urllib.request.urlopen(
                f"http://127.0.0.1:{port}/api/v1/streaming/metrics?source_namespace=instacart-live", timeout=2,
            ) as response:
                metrics = json.load(response)["metrics"]
            watermark = metrics["event_time_watermark"] if isinstance(metrics, dict) else None
            if (watermark and datetime.fromisoformat(watermark.replace("Z", "+00:00")).timestamp() > 30
                    and metrics["session_totals"]["input_rows"] >= count
                    and metrics["session_totals"]["bundles_created"] > 0):
                return
        except (OSError, urllib.error.URLError):
            pass  # Initial telemetry can be unavailable; the readiness deadline remains binding.
        time.sleep(settings["poll_interval_seconds"])
    raise DemoError("Startup warm-up was not verified: waiting for processed input, an initialized watermark and a trend publication")


def start_live_demo(*, rebuild: bool = False) -> None:
    """Start the complete live Docker Compose stack on the unified full 206,209-user dataset."""
    pipeline = _load_live_profile()
    streaming_cfg = pipeline["streaming"]
    startup = pipeline["dashboard"]["startup"]
    live_stream = streaming_cfg["live"]
    scatter_weeks = int(pipeline["synthesis"]["scatter_weeks"])
    kafka_partitions = int(streaming_cfg["kafka_partitions"])
    run_id = "live"
    port = 18000

    _ensure_full_dataset_prepared(scatter_weeks)
    for subdir in ("namenode", "datanode", "datanode2", "mongodb"):
        (ROOT / ".docker-state" / subdir).mkdir(parents=True, exist_ok=True)
    stop_live_demo(down_compose=False)
    try:
        run(["docker", "compose", "build", "spark-master"])
        run(["docker", "build", "--target", "api", "-t", LIVE_API_IMAGE, "."])
        run(["docker", "compose", "up", "-d", "--wait", "kafka", "namenode", "datanode", "datanode-2", "spark-master", "spark-worker", "spark-worker-2", "mongodb"])
        compose = json.loads(run(["docker", "compose", "config", "--format", "json"], capture=True).stdout)
        network = compose["networks"]["default"]["name"]
        dn2_cid = run(["docker", "compose", "ps", "-q", "datanode-2"], capture=True).stdout.strip()
        dn2_name = run(["docker", "inspect", "--format", "{{.Name}}", dn2_cid], capture=True).stdout.strip().lstrip("/") if dn2_cid else ""

        need_batch = rebuild or not _active_run_is_ready(run_id)
        if need_batch:
            run(["docker", "compose", "exec", "-T", "namenode", "hdfs", "dfsadmin", "-safemode", "wait"])
            run(
                [
                    "docker", "compose", "exec", "-T", "spark-master", "python3",
                    "-m", "src.module1.stage_hdfs",
                    "--webhdfs", "http://namenode:9870",
                    "--no-rewrite-datanode-to-localhost",
                ]
            )

            run(
                [
                    "docker", "compose", "exec", "-T", "spark-master", "rm", "-rf",
                    f"results/module1/{run_id}",
                    f"results/module2/{run_id}",
                    f"results/module4/{run_id}",
                ]
            )
            run(
                [
                    "docker", "compose", "exec", "-T", "namenode", "hdfs", "dfs", "-rm", "-r", "-f",
                    "/instacart/warehouse",
                    f"/instacart/staging/{run_id}",
                    f"/instacart/checkpoints/module4/{run_id}",
                    f"/instacart/models/als/als-{run_id}",
                    f"/instacart/models/als/als-{run_id}.module4.json",
                    f"/instacart/models/ranker/als-{run_id}",
                    f"/instacart/models/graph/graph-{run_id}",
                    f"/instacart/models/graph/graph-{run_id}.module4.json",
                ]
            )
            run(
                [
                    "docker", "compose", "exec", "-T", "spark-master", "python3",
                    "-m", "src.module1.lakehouse_ingest",
                    "--master", "spark://spark-master:7077",
                    "--root", "hdfs://namenode:8020/instacart",
                    "--summary-out", f"results/module1/{run_id}/iceberg_commit.json",
                ]
            )
            run(
                [
                    "docker", "compose", "run", "--rm", "module2", "all",
                    "--run-id", run_id, "--output", "results/module2",
                ]
            )
            run(
                [
                    "docker", "compose", "run", "--rm", "module4", "all",
                    "--run-id", run_id, "--output", "results/module4",
                    "--model-version", f"als-{run_id}", "--graph-version", f"graph-{run_id}",
                ]
            )
        run(["docker", "compose", "exec", "-T", "namenode", "hdfs", "dfsadmin", "-safemode", "wait"])
        # Idempotently enforce 2x block replication on existing /instacart state without touching batch outputs.
        jmx_proc = subprocess.run(
            ["docker", "compose", "exec", "-T", "namenode", "curl", "-sf", "http://localhost:9870/jmx?qry=Hadoop:service=NameNode,name=FSNamesystemState"],
            cwd=ROOT, check=False, capture_output=True, text=True,
        )
        live_dns = 0
        if jmx_proc.returncode == 0 and jmx_proc.stdout:
            try:
                beans = json.loads(jmx_proc.stdout).get("beans") or []
                live_dns = int(beans[0].get("NumLiveDataNodes") or 0) if beans else 0
            except (ValueError, KeyError, TypeError):
                live_dns = 0
        has_instacart = subprocess.run(
            ["docker", "compose", "exec", "-T", "namenode", "hdfs", "dfs", "-test", "-d", "/instacart"],
            cwd=ROOT, check=False, capture_output=True, text=True,
        ).returncode == 0
        if live_dns >= 2 and has_instacart:
            run(["docker", "compose", "exec", "-T", "namenode", "hdfs", "dfs", "-setrep", "-R", "-w", "2", "/instacart"])
        run(
            [
                "docker", "compose", "exec", "-T", "mongodb", "mongosh", "--quiet", "instacart", "--eval",
                (
                    "db.realtime_trending_windows.deleteMany({source_namespace:'instacart-live'}); "
                    "db.realtime_trending.deleteMany({source_namespace:'instacart-live'}); "
                    "db.streaming_metrics.deleteMany({_id:'instacart-live'});"
                ),
            ]
        )
        run(
            [
                "docker", "compose", "run", "--rm", "--entrypoint", "python3", "module3", "-c",
                (
                    "import shutil; from pathlib import Path; "
                    "from src.module3.kafka_utils import create_topic; "
                    "shutil.rmtree(Path('/run/checkpoints/stream-live'), ignore_errors=True); "
                    f"create_topic('kafka:29092', 'instacart-purchase-events', partitions={kafka_partitions}, reset=True); "
                    f"create_topic('kafka:29092', {streaming_cfg['dlq_topic']!r}, partitions=1, reset=True)"
                ),
            ]
        )
        # A recreated topic starts a new source lifetime; derived Iceberg offsets
        # and cancellation state must be reset with it, even when batch is reused.
        run([
            "docker", "compose", "run", "--rm", "--entrypoint", "python3", "module3",
            "-m", "src.module3.cli", "iceberg-reset", "--run-id", "live-reset",
            "--output", "/tmp/live-reset",
        ])
        run(
            [
                "docker", "compose", "run", "-d", "--name", LIVE_STREAM_CONTAINER, "--entrypoint", "python3",
                "module3", "-m", "src.module3.cli", "run",
                "--run-id", "stream-live", "--output", "/tmp/m3-live",
                "--checkpoint-id", "stream-live", "--checkpoint-root", "/run/checkpoints",
                "--master", "spark://spark-master:7077", "--bootstrap-servers", "kafka:29092",
                "--topic", "instacart-purchase-events", "--starting-offsets", "earliest",
                "--window-short", str(live_stream["window_short"]),
                "--window-long", str(live_stream["window_long"]),
                "--slide", str(live_stream["slide"]),
                "--watermark", str(live_stream["watermark"]),
                "--trigger-interval", str(live_stream["trigger_interval"]),
                "--max-offsets-per-trigger", str(live_stream["max_offsets_per_trigger"]),
                "--publish-trend-bundles",
                "--trend-source-namespace", "instacart-live", "--trend-source-scope", "live_control_room",
                "--duration-seconds", "0",
            ]
        )
        run(
            [
                "docker", "run", "-d", "--name", LIVE_WEB_CONTAINER, "--hostname", LIVE_WEB_CONTAINER,
                "--network", network,
                "-p", f"127.0.0.1:{port}:8000",
                "-v", f"{ROOT}:/workspace",
                "-v", "/var/run/docker.sock:/var/run/docker.sock",
                "-w", "/workspace",
                "-e", "MODULE4D_MONGODB_URI=mongodb://mongodb:27017/instacart",
                "-e", "MODULE4D_MONGO_DATABASE=instacart",
                "-e", "MODULE4D_TREND_SOURCE_NAMESPACES=instacart-live",
                "-e", "MODULE4D_KAFKA_BOOTSTRAP=kafka:29092",
                "-e", "MODULE4D_KAFKA_TOPIC=instacart-purchase-events",
                "-e", f"MODULE4D_KAFKA_DLQ_TOPIC={streaming_cfg['dlq_topic']}",
                "-e", "MODULE4D_SPARK_MASTER=spark://spark-master:7077",
                "-e", f"MODULE4D_STREAM_CONTAINER={LIVE_STREAM_CONTAINER}",
                *(["-e", f"MODULE4D_HDFS_FAILOVER_CONTAINER={dn2_name}"] if dn2_name else []),
                "-e", "MODULE4D_SPARK_MASTER_UI=http://spark-master:8080/",
                "-e", "MODULE4D_WEBHDFS_URL=http://namenode:9870",
                LIVE_API_IMAGE, "uvicorn", "src.module4.dashboard.api:create_app", "--factory",
                "--host", "0.0.0.0", "--port", "8000",
            ]
        )
        deadline = time.monotonic() + startup["timeout_seconds"]
        while time.monotonic() < deadline:
            try:
                with urllib.request.urlopen(f"http://127.0.0.1:{port}/health", timeout=2) as resp:
                    if resp.status == 200:
                        break
            except (OSError, urllib.error.URLError):
                time.sleep(startup["poll_interval_seconds"])
        else:
            raise DemoError(f"Live Control Room did not respond healthy on http://127.0.0.1:{port}/health")
        _warm_live_stream(port, startup)
    except Exception:
        stop_live_demo(down_compose=False)
        raise

    print(f"Live Full-Stack Control Room is available at http://127.0.0.1:{port}/")
    print("Kafka Scenario Triggers enabled -> topic: instacart-purchase-events (Spark Streaming active)")
    print("Stop cleanly with: python scripts/dashboard/demo.py live-down")


def stop_live_demo(*, down_compose: bool = True) -> None:
    """Stop live streaming + Control Room containers and optionally shut down Compose services."""
    subprocess.run(["docker", "rm", "-f", LIVE_STREAM_CONTAINER, LIVE_WEB_CONTAINER], check=False, capture_output=True)
    if down_compose:
        run(["docker", "compose", "down", "--remove-orphans"])
        print("Stopped live Web Control Room, Spark Streaming consumer, and Compose services.")


def main(argv: list[str] | None = None) -> int:
    """Run the demo command."""
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    up = commands.add_parser("up", help="start a disposable synthetic fixture demo session")
    up.add_argument("--run-id", help="use this 12 hexadecimal run identifier")
    up.add_argument("--env-file", type=Path, help="write the private environment file here")
    down = commands.add_parser("down", help="stop a fixture demo session and discard its data")
    down.add_argument("run_id", help="the 12 hexadecimal run identifier")
    live_up = commands.add_parser("live-up", help="start the full live Compose stack (Kafka + Spark Streaming + GraphFrames + Web Control Room)")
    live_up.add_argument("--rebuild", action="store_true", help="force fresh full-scale HDFS staging and Module 2/4 rebuild")
    commands.add_parser("live-down", help="stop the full live Compose stack")
    arguments = parser.parse_args(argv)
    if arguments.command == "up":
        start_demo(arguments.run_id, arguments.env_file)
    elif arguments.command == "down":
        stop_demo(arguments.run_id)
    elif arguments.command == "live-up":
        start_live_demo(rebuild=arguments.rebuild)
    else:
        stop_live_demo(down_compose=True)
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except DemoError as error:
        print(f"error: {error}", file=sys.stderr)
        raise SystemExit(1) from None
