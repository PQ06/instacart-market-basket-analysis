"""Real Chromium UI checks for the 4-Tab Big-Data Control Room with deterministic API fixtures."""

from pathlib import Path
from urllib.parse import urlparse

import pytest

playwright = pytest.importorskip("playwright.sync_api")

from src.module4.dashboard.evidence import read_control_room_benchmarks  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
WEB = ROOT / "src/module4/dashboard/web"


@pytest.fixture
def console():
    with playwright.sync_playwright() as p:
        if not Path(p.chromium.executable_path).is_file():
            pytest.skip("Chromium is installed by the browser validation image")
        browser = p.chromium.launch(headless=True)
        page = browser.new_page(viewport={"width": 1440, "height": 1000})
        errors = []
        page.on("pageerror", lambda error: errors.append(str(error)))
        state = {"sent": False, "advance": False, "model_after": "model-a"}
        item = {
            "product_id": 101,
            "product_name": "Fixture apples",
            "rank": 1,
            "from_model": True,
            "from_trend": True,
            "normalized_model_score": 0.8,
            "trend_score": 0.6,
            "pagerank_norm": 0.4,
            "final_score": 0.65,
        }

        def route(request):
            path = urlparse(request.request.url).path
            if path == "/":
                request.fulfill(body=(WEB / "index.html").read_text(encoding="utf-8"), content_type="text/html; charset=utf-8")
                return
            if path.startswith("/static/"):
                file = WEB / path.rsplit("/", 1)[1]
                request.fulfill(
                    body=file.read_text(encoding="utf-8"),
                    content_type="text/javascript; charset=utf-8" if file.suffix == ".js" else "text/css; charset=utf-8",
                )
                return
            data = {}
            if path == "/health":
                data = {"status": "ok"}
            elif path.endswith("/catalog"):
                data = {
                    "sample_user_ids": [71],
                    "total_indexed_users": 1,
                    "trend_namespaces": ["ui-fixture"],
                    "active_graph_version": "graph-a",
                    "kafka_trigger_enabled": True,
                    "demo": {
                        "serving": {"rush_events": 1000, "observation_seconds": 0.2, "poll_interval_seconds": 0.01},
                        "stress": {"target_events": 12000, "rate_ev_s": 2000},
                    },
                }
            elif path.endswith("/benchmarks"):
                data = {"artifacts": state.get("artifacts", read_control_room_benchmarks(ROOT))}
            elif path.endswith("/als"):
                data = {"available": False}
            elif path.endswith("/engines"):
                data = state.get(
                    "engines",
                    {
                        "dataset_available": False,
                        "running": False,
                        "memory_limit_mib": 2048,
                        "timeout_seconds": 180,
                        "pandas": {"status": "unavailable"},
                        "spark": {"status": "unavailable"},
                    },
                )
            elif path.endswith("/checkpoint-recovery"):
                data = {"available": False, "running": False, "phase": "unavailable"}
            elif path.endswith("/stress"):
                data = {
                    "available": True,
                    "running": False,
                    "phase": "timed_out",
                    "elapsed_seconds": 50,
                    "events_sent": 12240,
                    "target_events": 12000,
                    "requested_rate_ev_s": 2000,
                    "base_events_sent": 12000,
                    "duplicate_events_sent": 240,
                    "poison_events_sent": 60,
                    "emit_rate_ev_s": 1900,
                    "progress_pct": 70,
                    "peak_kafka_lag": 9000,
                    "current_kafka_lag": 200,
                    "rocksdb_peak_rows": 4000,
                    "rocksdb_evicted_rows": 0,
                    "batches_observed": 3,
                    "logs": [],
                }
            elif path.endswith("/trigger"):
                state["sent"] = True
                state["trigger_count"] = state.get("trigger_count", 0) + 1
                data = {
                    "events_sent": 660,
                    "topic": "fixture.events",
                    "acknowledged_offsets": {"0": 7},
                    "duplicate_events": 60,
                    "beyond_watermark_events": 120,
                    "poison_events": 30,
                    "paired_cancel_events": 0,
                }
            elif path.endswith("/streaming/metrics"):
                data = {"available": True, "metrics": state.get("metrics_after" if state["sent"] else "metrics_before", {})}
            elif path.endswith("/serving/probe"):
                data = {
                    "source_namespace": "ui-fixture",
                    "model_version": "model-a",
                    "graph_version": "graph-a",
                    "total_requests": 30,
                    "concurrency": 4,
                    "warm_count": 24,
                    "cold_count": 6,
                    "wall_seconds": 0.14,
                    "throughput_rps": 214.3,
                    "p50_ms": 14.2,
                    "p95_ms": 19.8,
                    "max_ms": 23.4,
                    "mean_ms": 15.1,
                    "explain_plans": [
                        {
                            "collection": "user_recommendations",
                            "winning_stage": "IXSCAN",
                            "index_name": "uq_model_user_rank",
                            "keys_examined": 20,
                            "docs_examined": 20,
                            "returned_docs": 20,
                            "execution_time_ms": 1,
                        },
                        {
                            "collection": "realtime_trending_windows",
                            "winning_stage": "IXSCAN",
                            "index_name": "idx_source_namespace_window_end_desc",
                            "keys_examined": 1,
                            "docs_examined": 1,
                            "returned_docs": 1,
                            "execution_time_ms": 0,
                        },
                    ],
                }
            elif "/hybrid/serve/" in path:
                advanced = state["sent"] and state["advance"]
                data = {
                    "user_id": int(path.rsplit("/", 1)[1]),
                    "model_version": state["model_after"] if advanced else "model-a",
                    "graph_version": "graph-a",
                    "trend_window_end": "2026-12-12T12:00:10Z" if advanced else "2026-12-12T12:00:00Z",
                    "trend_available": True,
                    "source_namespace": "ui-fixture",
                    "mode": "cold_user_trend_only" if path.endswith("/999999999") else "hybrid",
                    "weights": {"model": 0.5, "graph": 0.2, "trend": 0.3},
                    "query_latency_ms": 3.2,
                    "index_used": "uq_model_user_rank",
                    "items": state.get("items", [item]),
                }
            elif "/graph/neighbors/" in path:
                data = {
                    "product_id": 101,
                    "product_name": "Fixture apples",
                    "pagerank": 0.4,
                    "neighbor_count": 0,
                    "top_neighbors": [],
                    "query_latency_ms": 1,
                }
            elif path.endswith("/dlq"):
                data = state.get("dlq", {"total_messages": 0, "records": [], "dlq_topic": "fixture.dlq"})
            elif path.endswith("/tables"):
                data = state.get("lakehouse_tables", {"catalog": "lakehouse", "namespace": "instacart", "tables": [], "live_webhdfs": False})
            elif path.endswith("/maintain"):
                data = state.get("lakehouse_maintain", {"available": False, "running": False})
            elif path.endswith("/status"):
                data = {"spark": {"available": False}, "kafka": {"available": False}}
            request.fulfill(json=data)

        page.route("**/*", route)
        page.goto("http://127.0.0.1:18189/", wait_until="networkidle")
        playwright.expect(page.locator("#hybrid-recs-list .rec-item")).to_have_count(1)
        yield page, state, errors
        browser.close()


def test_stale_window_timeout_cannot_claim_freshness(console):
    page, state, errors = console
    page.get_by_role("tab", name="4 · Lambda Serving").click()
    page.locator("#btn-target-rush").click()
    playwright.expect(page.locator("#serve-weights")).to_be_disabled()
    playwright.expect(page.locator("#rush-countdown-bar")).to_contain_text("Update not observed within")
    assert state["sent"]
    assert "UNCHANGED" not in page.locator("#rush-countdown-bar").inner_text()
    assert "Window finalized" not in page.locator("#rush-countdown-bar").inner_text()
    assert page.locator(".btn-buy").count() == 0
    assert not errors


def test_new_window_reports_the_actual_model_version(console):
    page, state, errors = console
    state.update(advance=True, model_after="model-b")
    page.get_by_role("tab", name="4 · Lambda Serving").click()
    page.locator("#btn-target-rush").click()
    playwright.expect(page.locator("#rush-countdown-bar")).to_contain_text("Batch model changed")
    playwright.expect(page.locator("#freshness-comparison")).to_contain_text("model-b")
    assert not errors


def test_tabs_show_honest_outcomes_and_fit_projector_and_mobile(console, tmp_path):
    page, state, errors = console
    tabs = [
        ("1 · Compute & Plans", "compute"),
        ("2 · Stream & Recovery", "stream"),
        ("3 · Lakehouse ACID", "lakehouse"),
        ("4 · Lambda Serving", "serving"),
    ]
    for title, name in tabs:
        page.get_by_role("tab", name=title).click()
        page.screenshot(path=str(tmp_path / f"{name}.png"), full_page=True)
        assert page.locator(".scenario-intro:visible").count() == 1
        assert page.evaluate("document.documentElement.scrollWidth <= window.innerWidth")

    page.get_by_role("tab", name="2 · Stream & Recovery").click()
    playwright.expect(page.locator("#stress-wave-box")).to_contain_text("Observation timed out")
    eviction = page.locator("#stress-wave-box .verdict-card").filter(has_text="Observed state eviction")
    assert "ok" not in eviction.get_attribute("class").split()

    for vp in ({"width": 1280, "height": 720}, {"width": 390, "height": 844}):
        page.set_viewport_size(vp)
        for title, _ in tabs:
            page.get_by_role("tab", name=title).click()
            assert page.evaluate("document.documentElement.scrollWidth <= window.innerWidth")
    assert not errors


def test_user_controls_and_score_lengths_follow_the_served_response(console):
    page, state, errors = console
    state["items"] = [
        {
            "product_id": 101, "product_name": "Apples", "rank": 1, "from_model": True,
            "normalized_model_score": 1, "pagerank_norm": 1, "trend_score": 0, "final_score": 0.7,
        },
        {
            "product_id": 102, "product_name": "Pears", "rank": 2, "from_model": True,
            "normalized_model_score": 0.3, "pagerank_norm": 0.25, "trend_score": 0, "final_score": 0.2,
        },
    ]
    page.get_by_role("tab", name="4 · Lambda Serving").click()
    page.locator("#shopper-id-input").fill("70")
    page.locator("#btn-lookup-user").click()
    playwright.expect(page.locator("#shopper-select")).to_have_value("70")
    widths = page.locator(".score-stack-fill").evaluate_all("els => els.map(e => e.getBoundingClientRect().width)")
    assert widths[0] / widths[1] == pytest.approx(3.5, rel=0.01)
    page.locator("#btn-cold-user").click()
    playwright.expect(page.locator("#shopper-select")).to_have_value("999999999")
    assert "unseen" in page.locator("#shopper-select option:checked").inner_text()
    assert page.locator('#shopper-select [data-custom="1"]').count() == 1
    playwright.expect(page.locator("#shopper-id-input")).to_have_value("999999999")
    playwright.expect(page.locator("#lambda-serve")).to_have_text("3.2 ms")
    assert not errors


def test_observation_interval_respects_offset_frontier_and_query_process(console):
    page, state, errors = console
    baseline = {
        "query_id": "query-a",
        "run_id": "process-a",
        "source_namespace": "ui-fixture",
        "session_totals": {"input_rows": 10, "dedup_dropped_rows": 2, "watermark_dropped_rows": 3, "dlq_events": 1},
    }
    state["metrics_before"] = baseline
    state["metrics_after"] = {
        **baseline,
        "session_totals": {"input_rows": 670, "dedup_dropped_rows": 62, "watermark_dropped_rows": 123, "dlq_events": 31},
        "kafka_end_offsets": {"fixture.events": {"0": 6}},
    }
    page.get_by_role("tab", name="2 · Stream & Recovery").click()
    page.locator('[data-scenario="out_of_order_late"]').click()
    page.locator("#btn-stream-refresh").click()
    receipt = page.locator("#last-trigger-receipt")
    playwright.expect(receipt).to_contain_text("+660 consumed")
    playwright.expect(receipt).to_contain_text("+60 duplicates dropped")
    playwright.expect(receipt).to_contain_text("Waiting for this wave")
    state["metrics_after"]["kafka_end_offsets"]["fixture.events"]["0"] = 7
    page.locator("#btn-stream-refresh").click()
    playwright.expect(receipt).to_contain_text("Acknowledged wave consumed")
    state["metrics_after"]["run_id"] = "process-b"
    page.locator("#btn-stream-refresh").click()
    playwright.expect(receipt).to_contain_text("no longer comparable")
    assert "+660 consumed" not in receipt.inner_text()
    assert not errors


def test_demand_double_click_dispatches_only_once(console):
    page, state, errors = console
    page.get_by_role("tab", name="4 · Lambda Serving").click()
    page.locator("#btn-target-rush").evaluate("button => {button.click(); button.click();}")
    playwright.expect(page.locator("#rush-countdown-bar")).to_contain_text("Update not observed within")
    assert state["trigger_count"] == 1
    assert not errors


def test_equivalent_query_gain_does_not_use_the_broader_full_scan(console):
    page, state, errors = console
    state["artifacts"] = {
        "live_module2_benchmarks": {
            "partition_pruning": {
                "equivalent_filters_equal": True,
                "date_filter": {"median_seconds": 2.0, "task_metrics": {"input_bytes": 100}},
                "partition_filter": {"median_seconds": 1.0, "task_metrics": {"input_bytes": 100}},
                "full_scan": {"median_seconds": 100.0, "task_metrics": {"input_bytes": 10000}},
            }
        }
    }
    page.reload(wait_until="networkidle")
    playwright.expect(page.locator("#kpi-prune")).to_have_text("2.00×")
    playwright.expect(page.locator("#catalyst-table-wrap")).to_contain_text("Same output ✓")
    playwright.expect(page.locator("#scan-scope-note")).to_contain_text("different queries")
    assert not errors


def test_late_user_response_cannot_replace_a_newer_selection(console):
    page, state, errors = console
    held = []
    pattern = "**/api/v1/hybrid/serve/70?*"
    page.route(pattern, lambda route: held.append(route))
    page.get_by_role("tab", name="4 · Lambda Serving").click()
    page.locator("#shopper-id-input").fill("70")
    page.locator("#btn-lookup-user").click()
    page.wait_for_timeout(100)
    assert held
    page.locator("#shopper-id-input").fill("72")
    page.locator("#btn-lookup-user").click()
    playwright.expect(page.locator("#shopper-select")).to_have_value("72")
    page.unroute(pattern)
    held[0].fulfill(json={"user_id": 70, "mode": "hybrid", "model_version": "model-a", "graph_version": "graph-a", "items": []})
    page.wait_for_timeout(300)
    playwright.expect(page.locator("#shopper-select")).to_have_value("72")
    playwright.expect(page.locator("#shopper-id-input")).to_have_value("72")
    assert not errors


def test_new_big_data_proofs_across_all_four_tabs(console):
    page, state, errors = console
    state["artifacts"] = {
        "live_module2_benchmarks": {
            "run_dir": "live",
            "join_benchmark": {
                "outputs_equal": True,
                "sort_merge": {"median_seconds": 16.0, "trials": [{"checksum": "aaaa11112222", "physical_plan": "SortMergeJoin [product_id]"}]},
                "broadcast_hash": {"median_seconds": 2.0, "trials": [{"checksum": "aaaa11112222", "physical_plan": "BroadcastHashJoin [product_id]"}]},
            },
        },
        "live_module4_graph_trials": {
            "trials": [
                {"min_edge_weight": 2, "edge_count": 500000, "directed_edge_count": 1000000},
                {"min_edge_weight": 10, "edge_count": 120000, "directed_edge_count": 240000, "catalog_product_coverage": 0.85, "status": "passed"},
            ]
        },
    }
    state["metrics_before"] = {
        "query_id": "q-1",
        "run_id": "r-1",
        "source_namespace": "ui-fixture",
        "batch_id": 5,
        "trigger_execution_ms": 1250,
        "processed_rows_per_second": 420.5,
        "state_rows_total": 1200,
        "input_to_output_latency": {"status": "measured", "latency_ms": {"minimum": 10000, "mean": 18500, "maximum": 27400}},
        "session_totals": {"input_rows": 100, "valid_records": 98, "invalid_records": 2, "dlq_events": 2},
        "recent_batches": [
            {"batch_id": 4, "proc_rate": 300, "trigger_ms": 900, "state_rows_total": 900, "state_rows_removed": 50},
            {"batch_id": 5, "proc_rate": 420, "trigger_ms": 1250, "state_rows_total": 1200, "state_rows_removed": 120},
        ],
    }
    state["lakehouse_tables"] = {
        "catalog": "lakehouse",
        "namespace": "instacart",
        "live_webhdfs": True,
        "tables": [
            {
                "table": "lakehouse.instacart.live_events",
                "exists": True,
                "current_snapshot_id": 9002,
                "total_records": 400,
                "total_data_files": 1,
                "total_size_bytes": 32768,
                "properties": {"instacart.live_semantics": "terminal-order-line", "instacart.kafka.next_offsets": '{"t":{"0":99}}'},
                "snapshots": [
                    {"snapshot_id": 9002, "parent_id": 9001, "operation": "overwrite", "added_records": 200, "deleted_records": 0, "added_files": 1, "deleted_files": 2, "total_records": 400, "total_data_files": 1, "committed_at_utc": "2026-12-13T10:00:00Z"}
                ],
            }
        ],
    }
    state["lakehouse_maintain"] = {
        "available": True,
        "running": False,
        "status": "completed",
        "elapsed_seconds": 12.4,
        "last_sync": {
            "purchases_synced": 199,
            "cancellations_applied": 199,
            "kafka_rows_scanned": 400,
            "incremental": True,
            "time_travel_diff": {
                "before_snapshot_id": 9001,
                "after_snapshot_id": 9002,
                "before_counts": {"purchase": 100, "cancel": 10},
                "after_counts": {"purchase": 100, "cancel": 209},
            },
        },
        "last_compact": {"before_data_files": 3, "after_data_files": 1},
        "logs": ["[12.40s] Iceberg sync + compaction complete."],
    }

    page.reload(wait_until="networkidle")
    # Tab 1: Catalyst Physical Plan drawer
    page.locator("#catalyst-plan-drawer summary").click()
    playwright.expect(page.locator("#catalyst-plans-box")).to_contain_text("BroadcastHashJoin")

    # Tab 2: Fixed latency_ms.maximum & 2 stacked SVGs
    page.get_by_role("tab", name="2 · Stream & Recovery").click()
    playwright.expect(page.locator("#stm-updated")).to_contain_text("max 27.4s")
    assert page.locator("#stream-sparkline svg").count() == 2

    # Tab 3: Lakehouse ACID time-travel diff & lineage properties
    page.get_by_role("tab", name="3 · Lakehouse ACID").click()
    playwright.expect(page.locator("#lakehouse-sync-box")).to_contain_text("VERSION AS OF")
    playwright.expect(page.locator("#lakehouse-lineage-box")).to_contain_text("terminal-order-line")
    playwright.expect(page.locator("#lakehouse-lineage-box")).to_contain_text('{"t":{"0":99}}')

    # Tab 4: 30-req IXSCAN probe & Graph threshold sensitivity
    page.get_by_role("tab", name="4 · Lambda Serving").click()
    page.locator("#btn-serving-probe").click()
    playwright.expect(page.locator("#serving-probe-box")).to_contain_text("Verified IXSCAN")
    playwright.expect(page.locator("#serving-probe-box")).to_contain_text("214.3 req/s")
    page.locator("#tab-serving details summary").click()
    playwright.expect(page.locator("#graph-trials-box")).to_contain_text("w ≥ 10")
    assert not errors
