# Instacart Market Basket Recommendation System

A distributed **Lambda + Apache Iceberg Lakehouse** big-data pipeline combining Spark batch analytics, Apache Iceberg `1.12.0` ACID tables on HDFS, Kafka + Spark Structured Streaming (`RocksDB`), ALS collaborative filtering, full-catalog GraphFrames PageRank, and a two-stage Spark MLlib LogisticRegression ranker (`unified_logreg`) — served through FastAPI and a 4-tab Web Control Room.

## Architecture

```
Six Instacart CSVs ─▶ Module 1 (Clean Parquet + 33.8M Events)
                         ├──▶ HDFS Apache Iceberg (lakehouse.instacart.*)
                         │       ├──▶ Module 2: Batch KPIs + user_features (Iceberg)
                         │       └──▶ Module 4: ALS + GraphFrames + 10-Feature Ranker ──▶ MongoDB
                         └──▶ Kafka (4 partitions + instacart.events.dlq)
                                 ├──▶ Module 3: RocksDB Signed Windows (+/-1) ──────────▶ MongoDB
                                 └──▶ Iceberg live_events (Append → MERGE Delete → Compact)
                                                                                         │
FastAPI + 4-Tab Web Control Room (:18000) ◀─────────────────────────────────────────┘
```

| Layer / Module | Scope & Key Design |
|---|---|
| **Module 1 — Ingestion & Lakehouse** | Validates and cleans 6 source tables (`3.42M` orders, `32.43M` prior rows, `1.38M` train rows, `49,688` products), synthesizes sorted event-time replay data (`206,209` users), and commits partitioned Apache Iceberg `1.12.0` tables (`HadoopCatalog`). |
| **Module 2 — Batch Analytics & Feature Store** | Computes prior product, department, user, and hour-of-day analytics; publishes MongoDB KPIs and Iceberg `lakehouse.instacart.user_features`; benchmarks BroadcastHashJoin vs. SortMergeJoin, Iceberg partition pruning (`BatchScan`), and executor scaling. |
| **Module 3 — Speed Layer & Live Lakehouse** | Deduplicates Kafka events by `event_id` in RocksDB watermarked state, supports signed `"purchase"` / `"cancel"` events (`+1` / `-1` floored at `0`), routes poison payloads to Kafka `instacart.events.dlq`, incrementally syncs/compacts Iceberg `live_events` (`terminal order-line MERGE → rewrite_data_files + expire_snapshots`), and writes SHA-256 `realtime_trending_windows` bundles. |
| **Module 4A/B/C/D — ML, Graph & Control Room** | Fits implicit ALS (`rank=32`, `strength_log`) + GraphFrames PageRank; trains a 10-feature Spark MLlib LogisticRegression ranker (`unified_logreg`, consuming Iceberg `user_features` cleanly without holdout leakage); evaluates `reordered` vs. `new_to_user` discovery + 5-arm hybrid weight sensitivity; serves warm and `cold_user_trend_only` shoppers through indexed MongoDB reads and FastAPI (`/`). |

## Quick Start

> **Shared-Cluster Truth Boundary:** Local/Codespace runs share one 4-core Spark Standalone cluster (`2` workers `× 3584m`; batch `2 × 2c × 1536m`, streaming `2 × 1c × 768m`). Heavy actions (`engine_benchmark`, `checkpoint_recovery`, `stress_wave`) use explicit admission control and surface live cluster state rather than implying isolated parallel Spark execution.

### 1. Full Live Stack (HDFS + Iceberg + Kafka + Spark Streaming + ML/Graph + Web UI)
One command prepares any missing Instacart source/cleaned/synthesized files automatically on first run and starts Docker Compose:
```bash
python3 scripts/dashboard/demo.py live-up
# Open http://127.0.0.1:18000/  (add --rebuild to force fresh HDFS staging + Module 2/4 rebuild)

python3 scripts/dashboard/demo.py live-down
```

`live-up` reuses the last successful batch when its artifacts and MongoDB readiness are present. Use `--rebuild` after changing cleaned inputs, schemas, or batch/model logic; regenerate the synthesized feed when changing its generation settings.

The four tabs form a linear systems argument:

- **1 · Compute & Plans:** compare equivalent join, date-filter, and cache execution plans alongside output parity before discussing time, shuffle, and input bytes. The full scan shows selectivity context; it answers a broader query. The live Pandas vs. Spark test compares sampled total RSS budgets, and a stopped Pandas run cannot establish cross-engine output equality.
- **2 · Stream & Recovery:** send dirty/late input or matched purchase/cancel pairs; follow Kafka acknowledgement, committed offset progress, conservation accounting, and RocksDB state eviction. Use stress and checkpoint recovery to inspect backlog drain, state eviction, and replay continuity. Interval deltas can include concurrent traffic; a drained offset frontier does not imply finalized event-time windows.
- **3 · Lakehouse ACID:** merge incremental Kafka purchases and terminal cancellations into Apache Iceberg, verify `VERSION AS OF` snapshot diffs, inspect snapshot lineage and Kafka offset bookmarks, and compact small Parquet files via `rewrite_data_files`.
- **4 · Lambda Serving:** keep the user and batch/graph versions fixed, run a 30-request concurrent MongoDB `IXSCAN` explain probe, or send a global demand surge and compare the newer finalized trend view. Request time is measured by the API; the demand-update timer starts after Kafka acknowledgement. Unseen users receive global trends until a later batch supplies personal history.

### 2. Fast Synthetic Fixture UI (~30s, isolated MongoDB + API)
```bash
python3 scripts/dashboard/demo.py up
# Open http://127.0.0.1:18000/

python3 scripts/dashboard/demo.py down <RUN_ID>
```

### 3. One-Command Kubernetes (Minikube) Acceptance
Runs the 7-pod infra stack (`namenode`, `datanode`, `kafka`, `mongodb`, `spark-master`, `2 × spark-worker`) and all 6 sequential Kubernetes Jobs (`step_input` → `step_module1` → `step_module2` → `step_module4` → `step_replay` → `step_hybrid`) in fixture mode, then tears down cleanly:
```bash
bash scripts/k8s/minikube_demo.sh --mode fixture
```

## 4-Tab Web Control Room Runbook

1. **`A · Batch efficiency`**
   - Inspects recorded batch/join/Iceberg/executor-scaling telemetry (wall time, bytes read, shuffle, spill, GC, task skew) and live WebHDFS Iceberg snapshots (`Sync & Compact Iceberg` runs `terminal order-line MERGE → rewrite_data_files + expire_snapshots` explicitly on demand).
   - Optional sequential **Spark vs. Pandas** benchmark runs both engines on the same join/aggregation under the configured sampled RSS budget (`2048 MiB`), reporting Spark driver + whole-worker RSS alongside single-process Pandas RSS.
2. **`B · Streaming resilience`**
   - **600-base-record data-quality wave** (plus 60 duplicate copies) and **400-record purchase/cancel wave** (199 matched pairs, one progress marker, one invalid action): checks schema validation, DLQ routing (`instacart.events.dlq`), deduplication and signed cancellation. Temporal scenarios require an initialized watermark; cancellation pairs must be accepted before their zero contribution is interpreted.
   - **Overload and catch-up (`12,000` base records at a planned `2,000` base records/s, plus `240` duplicate copies)**: reports confirmed Kafka ACKs (including partial failures), actual wire rate, per-partition backlog and state removals separately. Drained offsets do not establish state eviction or sustained processing capacity.
   - **Docker checkpoint recovery check**: seeds unique IDs, stops the explicitly owned `instacart-stream-live` container, queues replayed IDs + new events, and verifies query-ID continuity, partition fences, and duplicate suppression after restart (disabled on read-only/Kubernetes deployments).
3. **`C · Serving freshness`**
   - Loads a published warm user or **Cold User (`999999999`)** (`cold_user_trend_only`), triggers a `+1,000` target-product rush, waits for watermark finalization, and displays the live before/after Top-K rank diff with stacked `alpha | beta | gamma` score contributions plus supporting GraphFrames product context.

## Streaming & Lakehouse Contracts

- **Kafka Topics:** `instacart-purchase-events` (`4` partitions) and `instacart.events.dlq` (`1` partition).
- **Event Payload:** includes `event_id`, order/user/product IDs, `event_type` (`"purchase"` or `"cancel"`), catalog fields, `event_time_epoch_ms`, `event_time_iso`, and `ingestion_time_epoch_ms`. Quantity is not modeled. Both stream acceptance and DLQ selection use the same native Spark parser; quarantine sends require broker acknowledgements and may be redelivered after replay.
- **Live Streaming Windows (`streaming.live`):** `30s` / `120s` sliding windows, `10s` slide, `30s` watermark, `5s` trigger, `max_offsets_per_trigger: 3000`.
- **Incremental Iceberg Sync:** `lakehouse.instacart.live_events` stores one terminal state per `(order_id, product_id)`. A retained cancellation tombstone prevents replayed or late purchases from resurrecting a line; active purchases satisfy `event_type = 'purchase'`. Complete per-partition Kafka fences, including empty partitions, are stored in table properties. Table merge and offset metadata are separate commits; retries converge through the idempotent merge. `live-up` resets only this derived live table and its offsets with the recreated Kafka topic, even when reusing batch artifacts. `iceberg-reset` explicitly resets this state; historical batch tables are preserved.

## Single Source of Truth (`config/pipeline.yaml`)

All dataset, resource, model, streaming, and dashboard knobs live in [`config/pipeline.yaml`](config/pipeline.yaml):
- `profiles.full`: `executor_memory="1536m"`, `driver_memory="1280m"`, `total_cores=4`, `shuffle_partitions=24`
- Driver heaps are resolved before JVM startup from YAML; Compose does not supply a competing driver-memory flag. Retained summaries include the actual JVM maximum heap.
- A single configured ALS trial selects parameters without pilot/full-selection fits. ALS factors and PageRank outputs are materialized before their newly persisted backend RDDs are released; SQL-view cleanup is not used as a substitute.
- Both full-prior and internal-history graphs use the partition budget in models.graph.partitions. Dataset synthesis, analytics and model choices each have one canonical section; the full profile contains only shared batch resource settings. CI can explicitly use smaller fixture limits.
- Console logs keep warnings and errors, plus application stage summaries. Spark event logs remain available for detailed execution analysis; they are not live-demo presentation content.

- `models.als` & `models.ranker`: `rank=32`, `alpha=10.0`, `strength_col="strength_log"`, `max_iter=20`, `reg_param=0.05`, `max_train_users=15000`
- `models.hybrid`: default `(alpha=0.5, beta=0.2, gamma=0.3)`, `output_top_k=20`, and 5-arm `ablation_weights` sweep
- `streaming` & `streaming.live`: `30s/120s` live windows (`10s` slide, `30s` watermark, `5s` trigger, `max_offsets_per_trigger=3000`), `instacart.events.dlq`, `spark_total_cores=2`, `spark_executor_memory="768m"`
- `dashboard.{recovery,stress,serving,engine_benchmark}`: demo budgets, wave sizes, and timeouts
- `storage.iceberg`: `HadoopCatalog` (`lakehouse.instacart.*`), `live_events` compaction & snapshot retention

## Repository Layout

| Path | Purpose |
|---|---|
| [`config/pipeline.yaml`](config/pipeline.yaml) | Canonical configuration across all modules and dashboard |
| [`src/common/`](src/common/) | Runtime, validation, MongoDB, and Spark/Iceberg session utilities |
| [`src/module1/`](src/module1/), [`src/module2/`](src/module2/), [`src/module3/`](src/module3/) | Ingestion/Iceberg commit, batch analytics, and Kafka streaming/compaction |
| [`src/module4/`](src/module4/) | ALS, GraphFrames, 10-feature Stage-2 Ranker, hybrid serving, and FastAPI Control Room |
| [`scripts/`](scripts/) | Live Compose orchestration, Playwright E2E, and Kubernetes automation |
| [`deploy/`](deploy/) | Kubernetes manifests (`deploy/k8s/`) and dashboard Compose/requirements |
| [`docs/`](docs/) | [Presentation rehearsal guide](docs/PresentationScript.md), report manuscript, LaTeX sources and retained evidence |
| [`output/`](output/) | [PowerPoint with speaker notes](output/presentation.pptx), [audience slides](output/pdf/presentation.pdf), and [printed report](output/pdf/report.pdf) |
| [`tests/`](tests/) | Offline unit, API, Iceberg, Spark, and MongoDB verification suites |
