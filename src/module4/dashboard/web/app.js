(() => {
  "use strict";

  const state = {
    catalog: null,
    benchmarks: null,
    alsEval: null,
    cluster: null,
    lakehouseTables: [],
    selectedLakehouseTable: null,
    activeProductId: null,
    activeProductName: null,
    activeUserId: null,
    batchBaseline: {},
    streamTimer: null,
    streamInFlight: false,
    hybridInFlight: false,
    hybridRequestId: 0,
    clusterInFlight: false,
    probeInFlight: false,
    benchPollTimer: null,
    recoveryPollTimer: null,
    stressPollTimer: null,
    lakehouseTimer: null,
    hdfsFailoverPollTimer: null,
    rushInFlight: false,
    rushObserved: false,
    rushTargetPid: null,
    scenarioDispatching: false,
    injectionCount: 0,
    lastTrigger: null,
    dispatchTimers: [],
  };

  const $ = (id) => document.getElementById(id);

  function esc(value) {
    return String(value ?? "").replace(/[&<>"']/g, (ch) => ({
      "&": "&amp;",
      "<": "&lt;",
      ">": "&gt;",
      '"': "&quot;",
      "'": "&#39;",
    })[ch]);
  }

  function fmtNum(v, digits = 0) {
    if (v === null || v === undefined || Number.isNaN(Number(v))) return "—";
    return Number(v).toLocaleString("en-US", {
      minimumFractionDigits: digits,
      maximumFractionDigits: digits,
    });
  }

  function fmtBytes(bytes) {
    const n = Number(bytes);
    if (!Number.isFinite(n) || n <= 0) return "0 B";
    if (n >= 1024 ** 3) return `${(n / 1024 ** 3).toFixed(2)} GB`;
    if (n >= 1024 ** 2) return `${(n / 1024 ** 2).toFixed(2)} MB`;
    if (n >= 1024) return `${(n / 1024).toFixed(1)} KB`;
    return `${n} B`;
  }

  function ratioText(baseline, optimized) {
    if (!(baseline > 0 && optimized > 0)) return "—";
    const r = baseline / optimized;
    return r >= 100 ? `${fmtNum(Math.round(r))}×` : `${r.toFixed(2)}×`;
  }

  async function apiRequest(url, options = {}, timeoutMs = 15000) {
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), timeoutMs);
    try {
      const resp = await fetch(url, {
        ...options,
        headers: { Accept: "application/json", ...(options.headers || {}) },
        signal: controller.signal,
      });
      const data = await resp.json();
      if (!resp.ok) {
        const msg = data?.error?.message || `HTTP ${resp.status}`;
        throw new Error(msg);
      }
      return data;
    } finally {
      clearTimeout(timer);
    }
  }

  function apiGet(url, timeoutMs = 15000) {
    return apiRequest(url, {}, timeoutMs);
  }

  function renderTabs() {
    document.querySelectorAll(".tab").forEach((btn) => {
      btn.addEventListener("click", () => {
        const target = btn.dataset.tab;
        document.querySelectorAll(".tab").forEach((b) => {
          b.classList.toggle("active", b === btn);
          b.setAttribute("aria-selected", String(b === btn));
        });
        document.querySelectorAll(".tab-panel").forEach((panel) => {
          panel.classList.toggle("active", panel.id === `tab-${target}`);
        });
        if (target === "streaming") {
          refreshStreaming();
          refreshDlqInspector();
        }
        if (target === "lakehouse") {
          refreshLakehouseStatus();
          refreshHdfsFailover();
        }
        if (target === "serving") serveHybridUser();
      });
    });
  }

  function renderBars(container, rows) {
    container.innerHTML = "";
    if (!rows.length) {
      container.innerHTML = `<p class="muted">No finalized trend rows available yet.</p>`;
      return;
    }
    const peak = Math.max(...rows.map((r) => Number(r.value) || 0), 1e-9);
    rows.forEach((r) => {
      const row = document.createElement("div");
      row.className = "bar-row";
      const pct = Math.max(2, Math.min(100, (Number(r.value) / peak) * 100));
      row.innerHTML = `
        <span class="bar-label" title="${esc(r.label)}">${esc(r.label)}</span>
        <div class="bar-track"><div class="bar-fill" style="width:${pct.toFixed(1)}%"></div></div>
        <span class="bar-val">${esc(r.display ?? fmtNum(r.value, 4))}</span>
      `;
      container.appendChild(row);
    });
  }

  function extractPlanSnippet(planText, maxLines = 10) {
    if (!planText || typeof planText !== "string") return null;
    const lines = planText.split(/\r?\n/).map((l) => l.trimEnd()).filter(Boolean);
    const keyLines = lines.filter((l) =>
      /Join|Exchange|Scan|InMemory|Filter|Aggregate|Project|PartitionFilters|PushedFilters|AdaptiveSparkPlan|BatchScan/i.test(l)
    );
    const chosen = (keyLines.length ? keyLines : lines).slice(0, maxLines);
    return chosen.join("\n");
  }

  /* ---------------- TAB 1: COMPUTE & PLANS ---------------- */

  function renderTab1() {
    const arts = state.benchmarks?.artifacts || {};
    const comp = arts.storage_compression || {};
    const ing = arts.ingestion_manifest || {};
    const bench = arts.live_module2_benchmarks || arts.archived_benchmarks || {};
    const m4Spark = arts.live_module4_spark_metrics || {};
    const m4Graph = arts.live_module4_graph_validation || {};
    const batchRun = arts.live_module4_performance || {};
    const batchDuration = Date.parse(batchRun.finished_at_utc) - Date.parse(batchRun.started_at_utc);
    $("lambda-batch").textContent = batchRun.status === "passed" && batchDuration > 0
      ? `${(batchDuration / 60000).toFixed(1)} min` : "Not recorded";

    if (comp.compression_ratio) {
      $("kpi-compression").textContent = `${Number(comp.compression_ratio).toFixed(2)}×`;
      const evNote = ing.events ? ` (${fmtNum(ing.events)} events)` : "";
      $("kpi-compression-sub").textContent = `${comp.raw_csv_mb} MB CSV → ${comp.clean_parquet_mb} MB Parquet${evNote}`;
    } else if (ing.events) {
      $("kpi-compression").textContent = "Unavailable";
      $("kpi-compression-sub").textContent = `Manifest: ${fmtNum(ing.events)} events across ${fmtNum(ing.days)} dates`;
    }

    const getTm = (arm) => arm?.task_metrics || arm?.trials?.[0]?.task_metrics || {};
    const getMatched = (arm) => arm?.matched_rows || arm?.trials?.[0]?.result?.[0]?.events || null;

    const jb = bench.join_benchmark || {};
    const jbBroad = jb.broadcast_hash || {};
    const jbSort = jb.sort_merge || {};
    const jbBroadTm = getTm(jbBroad);
    const jbSortTm = getTm(jbSort);
    const jbRatio = jbBroad.median_seconds > 0 ? jbSort.median_seconds / jbBroad.median_seconds : 0;
    $("kpi-join").textContent = jbRatio ? `${jbRatio.toFixed(2)}×` : "—";
    const shufBroad = jbBroadTm.shuffle_read_bytes;
    const shufSort = jbSortTm.shuffle_read_bytes;
    const shufRatio = shufBroad > 0 && shufSort > 0 ? Math.round(shufSort / shufBroad) : 0;
    $("kpi-join-sub").textContent = jbBroad.median_seconds
      ? `${jbBroad.median_seconds.toFixed(2)}s vs ${jbSort.median_seconds.toFixed(2)}s${shufRatio ? ` · ${fmtNum(shufRatio)}× less shuffle` : ""}`
      : "vs. Sort-Merge Join";

    const pb = bench.partition_pruning || {};
    const pbPart = pb.partition_filter || {};
    const pbDate = pb.date_filter || {};
    const pbFull = pb.full_scan || {};
    const pbPartTm = getTm(pbPart);
    const pbDateTm = getTm(pbDate);
    const pbFullTm = getTm(pbFull);
    const inPart = pbPartTm.input_bytes;
    const inDate = pbDateTm.input_bytes;
    const inFull = pbFullTm.input_bytes;
    const matched = getMatched(pbPart);
    const dateRatio = pbPart.median_seconds > 0 && pbDate.median_seconds > 0
      ? pbDate.median_seconds / pbPart.median_seconds : null;
    $("kpi-prune").textContent = dateRatio ? `${dateRatio.toFixed(2)}×` : "—";
    $("kpi-prune-sub").textContent = dateRatio
      ? `${pbDate.median_seconds.toFixed(3)}s → ${pbPart.median_seconds.toFixed(3)}s · ${fmtBytes(inDate)} → ${fmtBytes(inPart)}${matched ? ` · ${fmtNum(matched)} rows` : ""}`
      : "Equivalent date & partition filter arms";

    const groups = Object.values(m4Spark).filter((v) => v && typeof v === "object" && "tasks" in v);
    const totalTasks = groups.reduce((acc, g) => acc + Number(g.tasks || 0), 0);
    const failedTasks = groups.reduce((acc, g) => acc + Number(g.failed_task_attempts || 0), 0);
    const totalInput = groups.reduce((acc, g) => acc + Number(g.input_bytes || 0), 0);
    const totalShuffle = groups.reduce((acc, g) => acc + Number(g.shuffle_read_bytes || 0), 0);
    $("kpi-stability").textContent = totalTasks ? `${fmtNum(totalTasks)} tasks` : "Unavailable";
    $("kpi-stability-sub").textContent = totalTasks
      ? `${failedTasks} failed · ${fmtBytes(totalInput)} read · ${fmtBytes(totalShuffle)} shuffle`
      : "No batch stage metrics mounted";

    if (bench.run_dir) {
      $("m2-run-tag").textContent = `${arts.live_module2_benchmarks ? "Stored" : "Archived"} run: ${bench.run_dir}`;
    }

    const cb = bench.cache_benchmark || {};
    const builds = (cb.materializations || []).map((row) => Number(row.seconds)).filter(Number.isFinite).sort((a, b) => a - b);
    const cacheBuild = builds.length ? builds[Math.floor(builds.length / 2)] : null;
    const comparisons = [
      {
        work: "Join",
        baseline: "Sort-merge",
        optimized: "Broadcast small dimensions",
        before: jbSort.median_seconds,
        after: jbBroad.median_seconds,
        parity: jb.outputs_equal === true,
        detail: `${ratioText(jbSortTm.shuffle_read_bytes, jbBroadTm.shuffle_read_bytes)} less shuffle`,
      },
      {
        work: "Date query",
        baseline: "Date predicate",
        optimized: "Explicit partition predicate",
        before: pbDate.median_seconds,
        after: pbPart.median_seconds,
        parity: pb.equivalent_filters_equal === true,
        detail: `${fmtBytes(inDate)} → ${fmtBytes(inPart)} read (Iceberg prunes both)`,
      },
      {
        work: "Repeated join",
        baseline: "Recompute",
        optimized: "Reuse persisted intermediate",
        before: cb.uncached?.median_seconds,
        after: cb.cached_reuse?.median_seconds,
        parity: cb.outputs_equal === true,
        detail: cacheBuild != null
          ? `Build + first use: ${cacheBuild.toFixed(3)}s (excluded from reuse ratio)`
          : "Build cost not recorded; reuse alone is not total cost",
      },
    ].filter((row) => row.before != null && row.after != null);

    $("catalyst-table-wrap").innerHTML = comparisons.length
      ? `<table>
          <thead><tr><th>Decision</th><th>Baseline → mechanism</th><th>Before → After (s)</th><th>Gain</th></tr></thead>
          <tbody>${comparisons.map((row) => {
            const peak = Math.max(Number(row.before), Number(row.after), 0.001);
            const pctB = Math.max(6, (Number(row.before) / peak) * 100);
            const pctA = Math.max(6, (Number(row.after) / peak) * 100);
            const parityTag = row.parity ? ` <span class="tag-pill tag-parity">Same output ✓</span>` : "";
            return `<tr>
              <td><strong>${esc(row.work)}</strong>${parityTag}</td>
              <td><span class="comparison-label">${esc(row.baseline)} → ${esc(row.optimized)}</span><span class="small-note muted">${esc(row.detail)}</span></td>
              <td>
                <div class="cmp-bars">
                  <div class="cmp-row"><div class="cmp-track"><div class="cmp-bar-before" style="width:${pctB.toFixed(1)}%"></div></div><span>${Number(row.before).toFixed(3)}s</span></div>
                  <div class="cmp-row"><div class="cmp-track"><div class="cmp-bar-after" style="width:${pctA.toFixed(1)}%"></div></div><strong>${Number(row.after).toFixed(3)}s</strong></div>
                </div>
              </td>
              <td><span class="gain-pill">${ratioText(row.before, row.after)}</span></td>
            </tr>`;
          }).join("")}</tbody>
        </table>
        <p class="small-note muted">Medians across alternating trials; shuffle/input bytes from first measured trial. Cache reuse excludes setup cost.</p>`
      : `<p class="muted">No comparable benchmark results recorded.</p>`;

    const scopeMsg = inFull > 0 && inPart > 0
      ? `Selectivity context: ${fmtBytes(inFull)} for the full 33.8M-row scan vs ${fmtBytes(inPart)} for the selected 7-day window (${ratioText(inFull, inPart)} fewer bytes). These answer different queries; this is not a same-answer speedup.`
      : "";
    $("scan-scope-note").textContent = scopeMsg;
    if ($("lh-selectivity-box")) {
      $("lh-selectivity-box").innerHTML = scopeMsg
        ? `<p style="margin:0">${esc(scopeMsg)}</p>
           <p class="small-note muted">Iceberg stores per-file column min/max bounds in manifest files, so both date-range and explicit partition predicates skip non-matching Parquet files before Spark reads data blocks.</p>`
        : `<p class="muted" style="margin:0">No partition-selectivity benchmark artifact mounted in this runtime.</p>`;
    }

    const steps = [
      { title: "1. Clean & Sort Dates", meta: ing.events ? `${fmtNum(ing.events)} events · ${ing.days} dates` : "Schema contract & event time" },
      { title: "2. Columnar Parquet", meta: comp.compression_ratio ? `${comp.raw_csv_mb} → ${comp.clean_parquet_mb} MB (${comp.compression_ratio}×)` : "Encoding comparison unavailable" },
      { title: "3. Catalyst Optimizer", meta: shufRatio ? `Broadcast join (${fmtNum(shufRatio)}× less shuffle)` : "BroadcastHashJoin + PartitionPruning" },
      { title: "4. Graph & HDFS Stage", meta: m4Graph.pair_expansion_count ? `${(m4Graph.pair_expansion_count / 1e6).toFixed(1)}M pairs · ${fmtNum(m4Graph.edge_count)} edges` : "Graph telemetry unavailable" },
    ];
    $("pipeline-flow-box").innerHTML = steps
      .map((s) => `<div class="pipe-step"><strong>${esc(s.title)}</strong><span>${esc(s.meta)}</span></div>`)
      .join("");

    renderCatalystPlanDrawer(jb, pb, cb);
    renderSparkStages(m4Spark, m4Graph);
    renderIntegrityAndEval(arts);
    renderGraphTrials(arts.live_module4_graph_trials);
  }

  function renderCatalystPlanDrawer(jb, pb, cb) {
    const box = $("catalyst-plans-box");
    if (!box) return;
    const sections = [
      {
        title: "Join strategy: SortMergeJoin vs. BroadcastHashJoin",
        leftLabel: "Sort-merge baseline",
        left: jb.sort_merge?.trials?.[0],
        rightLabel: "Broadcast optimized",
        right: jb.broadcast_hash?.trials?.[0],
      },
      {
        title: "Equivalent date filter: Date predicate vs. Partition predicate",
        leftLabel: "Date predicate",
        left: pb.date_filter?.trials?.[0],
        rightLabel: "Partition predicate",
        right: pb.partition_filter?.trials?.[0],
      },
      {
        title: "Repeated join: Uncached recompute vs. InMemoryTableScan",
        leftLabel: "Uncached recompute",
        left: cb.uncached?.trials?.[0],
        rightLabel: "Persisted reuse",
        right: cb.cached_reuse?.trials?.[0],
      },
    ].filter((s) => s.left?.physical_plan || s.right?.physical_plan);

    if (!sections.length) {
      box.innerHTML = `<p class="muted" style="margin:0">Stored physical plan traces are available when a full Module 2 run summary is mounted.</p>`;
      return;
    }

    box.innerHTML = sections.map((sec) => {
      const lHash = sec.left?.checksum ? sec.left.checksum.slice(0, 12) : null;
      const rHash = sec.right?.checksum ? sec.right.checksum.slice(0, 12) : null;
      const hashLine = lHash && rHash
        ? `<span class="tag-pill ${lHash === rHash ? "tag-parity" : "tag-drop"}">Output digest: ${esc(lHash)}… ${lHash === rHash ? "===" : "!=="} ${esc(rHash)}…</span>`
        : "";
      return `
        <div style="margin-bottom:0.85rem;">
          <div class="replay-head"><strong>${esc(sec.title)}</strong>${hashLine}</div>
          <div class="bench-logs-grid">
            <div>
              <div class="small-note muted" style="margin:0 0 0.25rem;">${esc(sec.leftLabel)}</div>
              <pre class="crash-log">${esc(extractPlanSnippet(sec.left?.physical_plan) || "Unavailable")}</pre>
            </div>
            <div>
              <div class="small-note muted" style="margin:0 0 0.25rem;">${esc(sec.rightLabel)}</div>
              <pre class="crash-log">${esc(extractPlanSnippet(sec.right?.physical_plan) || "Unavailable")}</pre>
            </div>
          </div>
        </div>`;
    }).join("");
  }

  function renderSparkStages(m4Spark, m4Graph) {
    const stageWrap = $("spark-stages-wrap");
    if (!stageWrap) return;
    const nodesLbl = m4Graph.vertex_count ? ` (${fmtNum(m4Graph.vertex_count)} Nodes)` : "";
    const stageCatalog = [
      ["module4.input_validation", "Input Scan & Split Validation"],
      ["module4.als.final", "Distributed Matrix Factorization"],
      ["module4.ranker", "Two-Stage Vectorized Feature Engineering & Scoring"],
      ["module4.graph.raw_edges", "Basket Co-Occurrence Pair Expansion"],
      ["module4.graph.final_metrics", `GraphFrames PageRank (Unweighted Topology)${nodesLbl}`],
      ["module4.mongo.recommendations", "Batch View Publication"],
      ["module4.mongo.graph", "Graph Node Publication"],
    ];
    const stageRows = stageCatalog
      .filter(([k]) => m4Spark[k] && typeof m4Spark[k] === "object")
      .map(([k, label]) => [label, m4Spark[k]]);
    const head = $("spark-stages-heading");
    if (head && m4Spark.run_dir) {
      head.textContent = `Distributed Spark Job Execution Telemetry (Run: ${m4Spark.run_dir})`;
    }
    stageWrap.innerHTML = stageRows.length
      ? `<table class="num-table">
          <thead><tr><th>Distributed Spark Stage</th><th>Tasks (Fails)</th><th>Input Read</th><th>Shuffle R / W</th><th>Spill (Mem / Disk)</th><th>GC | Skew</th><th>Executor Time</th></tr></thead>
          <tbody>${stageRows.map(([label, g]) => {
            const fails = Number(g.failed_task_attempts || 0);
            const failSpan = `<span class="${fails === 0 ? "zero-fail" : ""}">${fmtNum(fails)}</span>`;
            return `<tr>
              <td>${esc(label)}</td>
              <td>${fmtNum(g.tasks)} (${failSpan})</td>
              <td>${fmtBytes(g.input_bytes || 0)}</td>
              <td>${fmtBytes(g.shuffle_read_bytes || 0)} / ${fmtBytes(g.shuffle_write_bytes || 0)}</td>
              <td>${g.memory_bytes_spilled != null ? `${fmtBytes(g.memory_bytes_spilled)} / ${fmtBytes(g.disk_bytes_spilled || 0)}` : "—"}</td>
              <td>${g.jvm_gc_time_ms != null ? `${(Number(g.jvm_gc_time_ms) / 1000).toFixed(2)}s | ${g.task_skew_ratio != null ? `${Number(g.task_skew_ratio).toFixed(2)}×` : "—"}` : "—"}</td>
              <td><strong>${(Number(g.executor_run_time_ms || 0) / 1000).toFixed(1)}s</strong></td>
            </tr>`;
          }).join("")}</tbody>
        </table>`
      : `<p class="muted">No distributed Spark stage event metrics loaded yet.</p>`;
  }

  function renderIntegrityAndEval(arts) {
    const integrityWrap = $("integrity-contracts-wrap");
    if (integrityWrap) {
      const m4Split = arts.live_module4_split || {};
      const m4Ranker = arts.live_module4_ranker || {};
      const m4Ckpt = arts.live_module4_checkpoint || {};
      const m4Mongo = arts.live_module4_mongo_validation || {};
      const lakeSnaps = arts.live_lakehouse_snapshots || {};
      const snapEntries = Object.entries(lakeSnaps.tables || {}).filter(([, s]) => s && s.snapshot_id);
      const lakeLine = snapEntries.length
        ? `<li><strong>Iceberg ACID:</strong> <code>${esc(lakeSnaps.catalog || "lakehouse")}.${esc(lakeSnaps.namespace || "instacart")}</code> · ${snapEntries.length} tables (${snapEntries.slice(0, 3).map(([t, s]) => `${esc(t)}#${String(s.snapshot_id).slice(-6)}`).join(", ")})</li>`
        : `<li><strong>Iceberg snapshots:</strong> Unavailable (no snapshot receipt mounted).</li>`;
      const splitLine = m4Split.order_sets_disjoint != null
        ? `<li><strong>Holdout Split:</strong> <code>disjoint=${String(m4Split.order_sets_disjoint)}</code> · <code>train_overlap=${fmtNum(m4Split.official_train_overlap)}</code> · ${fmtNum(m4Split.training_orders)} train / ${fmtNum(m4Split.heldout_orders)} eval orders</li>`
        : `<li><strong>Holdout Split:</strong> Unavailable (no split receipt mounted).</li>`;
      const featCount = Array.isArray(m4Ranker.feature_columns) ? m4Ranker.feature_columns.length : null;
      const fsSource = m4Ranker.feature_store_source
        ? ` · Features: <code>${esc(m4Ranker.feature_store_source)}</code>${m4Ranker.user_features_snapshot_id ? `#${String(m4Ranker.user_features_snapshot_id).slice(-6)}` : ""}${featCount ? ` (${featCount})` : ""}`
        : "";
      const graphScope = m4Ranker.holdout_graph_scope ? ` · Graph: <code>${esc(m4Ranker.holdout_graph_scope)}</code>` : "";
      const rankerLine = m4Ranker.holdout_roc_auc != null
        ? `<li><strong>Stage-2 Ranker:</strong> ROC-AUC <strong>${Number(m4Ranker.holdout_roc_auc).toFixed(4)}</strong> (<code>${esc(m4Ranker.auc_evaluation_scope || "out_of_sample_user_fold")}</code>)${fsSource}${graphScope}${m4Ckpt.reused_als_model != null ? ` · ALS: <code>${m4Ckpt.reused_als_model ? "reused" : "trained"}</code>` : ""}</li>`
        : `<li><strong>Stage-2 Ranker:</strong> Unavailable (no ranker receipt mounted).</li>`;
      const mongoValid = Boolean(m4Mongo.recommendations?.published || m4Mongo.graph?.published || m4Mongo.single_writer_policy);
      const mongoPolicy = m4Mongo.single_writer_policy || (m4Mongo.recommendations?.validation_after_promote?.valid && m4Mongo.graph?.validation_after_promote?.valid ? "staged_atomic_swap (valid=true)" : "staged_swap");
      const mongoLine = mongoValid
        ? `<li><strong>MongoDB Atomic Swap:</strong> <code>${esc(mongoPolicy)}</code> · ${fmtNum(m4Mongo.recommendations?.documents)} user recs + ${fmtNum(m4Mongo.graph?.documents)} graph nodes</li>`
        : `<li><strong>MongoDB Atomic Swap:</strong> Unavailable (no publication receipt mounted).</li>`;
      integrityWrap.innerHTML = `<ul style="margin:0;padding-left:1.15rem">${lakeLine}${splitLine}${rankerLine}${mongoLine}</ul>`;
    }

    const evalWrap = $("eval-als-wrap");
    if (!evalWrap) return;
    const liveEval = arts.live_module4_evaluation;
    const evalDoc = liveEval || state.alsEval;
    const evalSourceLabel = liveEval ? `Stored run: ${liveEval.run_dir || "current"}` : "Archived full run";
    if ($("eval-als-heading")) $("eval-als-heading").textContent = `Workload Correctness: Offline Ranking Evaluation (${evalSourceLabel})`;
    const metricsMap = evalDoc?.cohorts?.all_official_train_users?.metrics || {};
    const modelOrder = [
      ["unified_ranker", "Unified Ranker"],
      ["als", "ALS Factors"],
      ["personal_frequency", "Personal Freq."],
      ["global_popularity", "Global Pop."],
    ].filter(([k]) => metricsMap[k]);
    const evalRows = [];
    for (const [mKey, mLabel] of modelOrder) {
      for (const kStr of ["10", "20"]) {
        const rec = metricsMap[mKey]?.[kStr];
        if (rec) evalRows.push([mLabel, kStr, rec]);
      }
    }
    const hist = evalDoc?.history_subgroups || {};
    const historyModel = metricsMap.unified_ranker ? "unified_ranker" : "als";
    const historyLabel = historyModel === "unified_ranker" ? "Unified ranker" : "ALS";
    const reordVal = hist.reordered?.[historyModel]?.["10"]?.recall_at_k;
    const newVal = hist.new_to_user?.[historyModel]?.["10"]?.recall_at_k;
    const histNote = reordVal != null || newVal != null
      ? `<p class="muted small-note"><strong>${historyLabel} recall@10 by history:</strong> Repeat = <strong>${reordVal != null ? Number(reordVal).toFixed(4) : "—"}</strong> · New to user = <strong>${newVal != null ? Number(newVal).toFixed(4) : "—"}</strong></p>`
      : "";
    evalWrap.innerHTML = evalRows.length
      ? `<table class="num-table">
          <thead><tr><th>Model</th><th>K</th><th>NDCG</th><th>MAP</th><th>Recall</th><th>Cov.</th><th>Gini</th><th>Entropy</th></tr></thead>
          <tbody>${evalRows.map(([mLabel, kStr, rec]) => `<tr>
            <td>${esc(mLabel)}</td><td>${esc(kStr)}</td>
            <td><strong>${fmtNum(rec.ndcg_at_k, 4)}</strong></td>
            <td>${fmtNum(rec.map_at_k, 4)}</td>
            <td>${fmtNum(rec.recall_at_k, 4)}</td>
            <td>${fmtNum(rec.catalog_coverage)}</td>
            <td>${rec.popularity_gini != null ? fmtNum(rec.popularity_gini, 3) : "—"}</td>
            <td>${rec.normalized_entropy != null ? fmtNum(rec.normalized_entropy, 3) : "—"}</td>
          </tr>`).join("")}</tbody>
        </table>${histNote}`
      : `<p class="muted">Evaluation metrics unavailable yet.</p>`;
  }

  function renderEngineBenchmark(data) {
    const box = $("pandas-vs-spark-box");
    const btn = $("btn-live-bench");
    if (!data || !box) return;

    const lim = data.memory_limit_mib;
    const pd = data.pandas || {};
    const sp = data.spark || {};
    if (btn) {
      btn.disabled = Boolean(data.running) || !data.dataset_available;
      btn.textContent = data.running ? "Comparison running…" : "Run comparison";
    }

    if (pd.status === "idle" && sp.status === "idle") {
      box.innerHTML = `<p class="muted" style="margin:0">Sequential Pandas vs. Spark 32.43M × 3.42M join/groupby under a <strong>${fmtNum(lim)} MiB sampled RSS budget</strong> and <strong>${fmtNum(data.timeout_seconds)}s deadline</strong>. Spark includes driver + worker RSS and requires idle workers.</p>`;
      return;
    }

    const pdPct = Math.min(100, (Number(pd.peak_rss_mib || 0) / lim) * 100);
    const spPct = Math.min(100, (Number(sp.peak_rss_mib || 0) / lim) * 100);
    const sparkBreakdown = (eng) => {
      const timing = eng.jvm_startup_seconds != null && eng.query_seconds != null
        ? ` (JVM ${Number(eng.jvm_startup_seconds).toFixed(1)}s + Query ${Number(eng.query_seconds).toFixed(1)}s)` : "";
      if (eng.driver_rss_mib != null && eng.executor_rss_mib != null) {
        return `${timing} · Peak ${fmtNum(eng.peak_rss_mib, 0)} MiB (Driver ${fmtNum(eng.driver_rss_mib, 0)} + Workers ${fmtNum(eng.executor_rss_mib, 0)})`;
      }
      return eng.peak_rss_mib ? `${timing} · Peak ${fmtNum(eng.peak_rss_mib, 0)} MiB Cluster RSS` : timing;
    };
    const statusBadge = (eng, isSpark) => {
      if (eng.status === "crashed") {
        const label = eng.peak_rss_mib > lim ? "SAMPLED RSS BUDGET EXCEEDED" : "PROCESS FAILED";
        return `<strong style="color:var(--danger)">${label} (exit ${eng.exit_code}) @ ${Number(eng.elapsed_seconds || 0).toFixed(2)}s · Peak ${fmtNum(eng.peak_rss_mib, 0)} MiB</strong>`;
      }
      if (eng.status === "completed") return `<strong style="color:var(--ok)">COMPLETED @ ${Number(eng.elapsed_seconds || 0).toFixed(2)}s${isSpark ? sparkBreakdown(eng) : ""}</strong>`;
      if (eng.status === "running") return `<strong style="color:var(--accent-dark)">RUNNING ${Number(eng.elapsed_seconds || 0).toFixed(1)}s · ${fmtNum(eng.current_rss_mib, 0)} MiB ${isSpark ? "Driver + Workers" : "RSS"}</strong>`;
      return `<span class="muted">${esc(eng.status)}</span>`;
    };

    if (!$("bench-log-pd")) {
      box.innerHTML = `
        <div class="replay-track">
          <div class="replay-head"><span>Pandas (${fmtNum(lim)} MiB sampled RSS cap)</span><span id="bench-pd-badge"></span></div>
          <div class="replay-bar"><div id="bench-pd-fill" class="replay-fill crash"></div></div>
          <div id="bench-pd-stage" class="replay-stage"></div>
        </div>
        <div class="replay-track">
          <div class="replay-head"><span>Spark (${fmtNum(lim)} MiB sampled Driver + Workers cap)</span><span id="bench-sp-badge"></span></div>
          <div class="replay-bar"><div id="bench-sp-fill" class="replay-fill spark"></div></div>
          <div id="bench-sp-stage" class="replay-stage"></div>
        </div>
        <div id="bench-verdict-grid" class="verdict-grid"></div>
        <p id="bench-result-check" class="muted small-note"></p>
        <details id="bench-plan-details" class="evidence-details hidden">
          <summary>Executed Spark physical plan</summary>
          <pre id="bench-spark-plan" class="crash-log" style="margin-top:0.45rem;"></pre>
        </details>
        <details class="evidence-details">
          <summary>Raw execution logs (Pandas &amp; Spark)</summary>
          <div class="bench-logs-grid">
            <div id="bench-log-pd" class="crash-log"></div>
            <div id="bench-log-sp" class="crash-log"></div>
          </div>
        </details>`;
    }

    $("bench-pd-badge").innerHTML = statusBadge(pd, false);
    $("bench-pd-fill").style.width = `${pdPct.toFixed(1)}%`;
    $("bench-pd-stage").textContent = [pd.summary || pd.logs?.[pd.logs.length - 1] || "Waiting", pd.last_stage ? `Stage: ${pd.last_stage}` : ""].filter(Boolean).join(" · ");
    $("bench-sp-badge").innerHTML = statusBadge(sp, true);
    $("bench-sp-fill").style.width = `${spPct.toFixed(1)}%`;
    const spGroups = sp.result?.groups != null ? `${fmtNum(sp.result.groups)} groups` : "";
    $("bench-sp-stage").textContent = [sp.summary || sp.logs?.[sp.logs.length - 1] || "Waiting", sp.last_stage ? `Plan: ${sp.last_stage}` : "", spGroups].filter(Boolean).join(" · ");

    const vGrid = $("bench-verdict-grid");
    if (vGrid) {
      const cards = [];
      if (pd.status === "crashed") {
        cards.push(`<div class="verdict-card bad"><span>Pandas bottleneck</span><strong>${esc(pd.last_stage || "in-memory load")} · Peak ${fmtNum(pd.peak_rss_mib, 0)} MiB</strong></div>`);
      }
      if (sp.status === "completed") {
        cards.push(`<div class="verdict-card ok"><span>Spark execution</span><strong>${esc(sp.last_stage || "Distributed join")} · ${spGroups || "verified"}</strong></div>`);
      }
      vGrid.innerHTML = cards.join("");
    }

    const planDetails = $("bench-plan-details");
    const planPre = $("bench-spark-plan");
    if (planDetails && planPre) {
      if (sp.physical_plan) {
        planDetails.classList.remove("hidden");
        planPre.textContent = sp.physical_plan;
      } else {
        planDetails.classList.add("hidden");
      }
    }

    const reconMsg = data.results_reconciled === true
      ? "All 6 aggregate checks match across both engines."
      : data.results_reconciled === false
        ? "Aggregate checks differ — invalid for timing comparison."
        : (pd.status === "crashed" && pd.peak_rss_mib > lim && sp.status === "completed" && sp.result
          ? `Pandas exceeded the ${fmtNum(lim)} MiB sampled RSS budget; Spark completed (${fmtNum(sp.result.groups)} groups, ${fmtNum(sp.result.purchases)} purchases). Cross-engine equality is unavailable because Pandas did not complete.`
          : (data.running ? "Running engines sequentially under equal memory caps…" : ""));
    const streamMsg = data.lifecycle_error || (data.stream_control && data.stream_control !== "unchanged" ? `Stream container: ${data.stream_control}.` : "");
    $("bench-result-check").textContent = [reconMsg, streamMsg].filter(Boolean).join(" ");

    const syncLog = (el, text) => {
      if (el.textContent === text) return;
      const atBottom = el.scrollHeight - el.scrollTop - el.clientHeight < 20;
      el.textContent = text;
      if (atBottom) el.scrollTop = el.scrollHeight;
    };
    syncLog($("bench-log-pd"), (pd.logs || []).join("\n") || "Pandas idle.");
    syncLog($("bench-log-sp"), (sp.logs || []).join("\n") || "Spark idle.");
  }

  async function refreshEngineBenchmark() {
    try {
      const data = await apiGet("/api/v1/benchmark/engines");
      renderEngineBenchmark(data);
      if (data.running && !state.benchPollTimer) {
        state.benchPollTimer = setInterval(async () => {
          try {
            const cur = await apiGet("/api/v1/benchmark/engines");
            renderEngineBenchmark(cur);
            if (!cur.running) {
              clearInterval(state.benchPollTimer);
              state.benchPollTimer = null;
            }
          } catch {
            clearInterval(state.benchPollTimer);
            state.benchPollTimer = null;
          }
        }, 600);
      }
    } catch (err) {
      $("pandas-vs-spark-box").innerHTML = `<p class="muted">Benchmark endpoint unavailable: ${esc(err.message)}</p>`;
    }
  }

  async function triggerEngineBenchmark() {
    const btn = $("btn-live-bench");
    if (btn?.disabled) return;
    if (btn) { btn.disabled = true; btn.textContent = "Starting comparison…"; }
    try {
      const data = await apiRequest("/api/v1/benchmark/engines", { method: "POST" });
      renderEngineBenchmark(data);
      refreshEngineBenchmark();
    } catch (err) {
      $("pandas-vs-spark-box").innerHTML = `<p class="muted">Cannot launch live benchmark: ${esc(err.message)}</p>`;
      if (btn) { btn.disabled = false; btn.textContent = "Run comparison"; }
    }
  }

  /* ---------------- TAB 2: STREAM & RECOVERY ---------------- */

  function renderStreamSparkline(batches) {
    const container = $("stream-sparkline");
    const pts = (batches || []).slice(-24);
    if (!pts.length) {
      container.innerHTML = `<p class="muted" style="padding:0.75rem 0;margin:0">Waiting for executed Spark micro-batches… Send a workload above.</p>`;
      return;
    }

    const w = 540, padL = 46, padR = 54, padT = 24, padB = 22;
    const plotW = w - padL - padR;
    const coord = (vals, peak, plotH) => vals.map((val, i) => ({
      x: padL + (vals.length === 1 ? plotW / 2 : (i / (vals.length - 1)) * plotW),
      y: padT + plotH - (val / peak) * plotH,
      val,
    }));
    const lineStr = (arr) => arr.map((p) => `${p.x.toFixed(1)},${p.y.toFixed(1)}`).join(" ");

    // Chart 1: Throughput Rate (ev/s) vs Trigger Compute (ms)
    const h1 = 132, pH1 = h1 - padT - padB;
    const maxRate = Math.max(...pts.map((p) => Number(p.proc_rate || p.input_rate || 0)), 1);
    const maxTrig = Math.max(...pts.map((p) => Number(p.trigger_ms || 0)), 1);
    const trigLabel = maxTrig >= 1000 ? `${(maxTrig / 1000).toFixed(1)}s` : `${fmtNum(maxTrig)}ms`;
    const rPts = coord(pts.map((p) => Number(p.proc_rate || p.input_rate || 0)), maxRate, pH1);
    const tPts = coord(pts.map((p) => Number(p.trigger_ms || 0)), maxTrig, pH1);

    // Chart 2: RocksDB Active State Keys & Evictions / Drops
    const h2 = 126, pH2 = h2 - padT - padB;
    const maxState = Math.max(...pts.map((p) => Number(p.state_rows_total || 0)), 1);
    const sPts = coord(pts.map((p) => Number(p.state_rows_total || 0)), maxState, pH2);
    const evictions = pts.map((p, i) => ({
      x: sPts[i].x,
      evicted: Number(p.state_rows_removed || 0),
      dropped: Number(p.dedup_dropped || 0) + Number(p.watermark_dropped || 0),
    }));
    const maxBar = Math.max(...evictions.map((e) => Math.max(e.evicted, e.dropped)), 1);
    const totalEvicted = evictions.reduce((acc, e) => acc + e.evicted, 0);

    container.innerHTML = `<div class="chart-stack">
      <svg viewBox="0 0 ${w} ${h1}" width="100%" height="${h1}" role="img" aria-label="Spark micro-batch throughput and trigger compute latency">
        <line x1="${padL}" y1="${padT}" x2="${padL}" y2="${padT + pH1}" stroke="#cbd5e1" stroke-width="1.2" />
        <line x1="${padL}" y1="${padT + pH1}" x2="${w - padR}" y2="${padT + pH1}" stroke="#cbd5e1" stroke-width="1.2" />
        ${rPts.length > 1 ? `<polyline fill="none" stroke="#0284c7" stroke-width="2.5" points="${lineStr(rPts)}" />` : ""}
        ${tPts.length > 1 ? `<polyline fill="none" stroke="#d97706" stroke-width="2.1" stroke-dasharray="5 3" points="${lineStr(tPts)}" />` : ""}
        ${rPts.map((p) => `<circle cx="${p.x.toFixed(1)}" cy="${p.y.toFixed(1)}" r="3.2" fill="#0284c7"><title>Processed: ${fmtNum(p.val, 1)} ev/s</title></circle>`).join("")}
        ${tPts.map((p) => `<circle cx="${p.x.toFixed(1)}" cy="${p.y.toFixed(1)}" r="2.8" fill="#d97706"><title>Trigger compute: ${fmtNum(p.val)} ms</title></circle>`).join("")}
        <text x="${padL}" y="14" fill="#0369a1" font-size="11" font-weight="700">━ Rate · Peak ${fmtNum(maxRate, 0)} ev/s</text>
        <text x="${w - padR}" y="14" fill="#b45309" font-size="11" font-weight="700" text-anchor="end">┄ Compute · Peak ${esc(trigLabel)}</text>
        <text x="${padL - 5}" y="${padT + 4}" fill="#475569" font-size="10" text-anchor="end">${fmtNum(maxRate, 0)}</text>
        <text x="${w - padR + 5}" y="${padT + 4}" fill="#b45309" font-size="10">${esc(trigLabel)}</text>
        <text x="${padL}" y="${h1 - 5}" fill="#64748b" font-size="10">Batches #${pts[0].batch_id} → #${pts[pts.length - 1].batch_id} (${pts.length} executed)</text>
      </svg>
      <svg viewBox="0 0 ${w} ${h2}" width="100%" height="${h2}" role="img" aria-label="RocksDB active state keys, evictions, and dropped records">
        <line x1="${padL}" y1="${padT}" x2="${padL}" y2="${padT + pH2}" stroke="#cbd5e1" stroke-width="1.2" />
        <line x1="${padL}" y1="${padT + pH2}" x2="${w - padR}" y2="${padT + pH2}" stroke="#cbd5e1" stroke-width="1.2" />
        ${evictions.map((e) => {
          const bars = [];
          if (e.evicted > 0) {
            const bh = Math.max(4, (e.evicted / maxBar) * (pH2 * 0.65));
            bars.push(`<rect x="${(e.x - 4).toFixed(1)}" y="${(padT + pH2 - bh).toFixed(1)}" width="5" height="${bh.toFixed(1)}" rx="1" fill="#0d9488" opacity="0.72"><title>RocksDB evicted: ${fmtNum(e.evicted)} keys</title></rect>`);
          }
          if (e.dropped > 0) {
            const bh = Math.max(4, (e.dropped / maxBar) * (pH2 * 0.65));
            bars.push(`<rect x="${(e.x + 1.5).toFixed(1)}" y="${(padT + pH2 - bh).toFixed(1)}" width="5" height="${bh.toFixed(1)}" rx="1" fill="#dc2626" opacity="0.78"><title>Dedup + late dropped: ${fmtNum(e.dropped)} rows</title></rect>`);
          }
          return bars.join("");
        }).join("")}
        ${sPts.length > 1 ? `<polyline fill="none" stroke="#0f766e" stroke-width="2.4" points="${lineStr(sPts)}" />` : ""}
        ${sPts.map((p) => `<circle cx="${p.x.toFixed(1)}" cy="${p.y.toFixed(1)}" r="3" fill="#0f766e"><title>RocksDB active: ${fmtNum(p.val)} keys</title></circle>`).join("")}
        <text x="${padL}" y="14" fill="#0f766e" font-size="11" font-weight="700">━ RocksDB Active · Peak ${fmtNum(maxState)} keys</text>
        <text x="${w - padR}" y="14" fill="#475569" font-size="11" font-weight="700" text-anchor="end">▮ Evicted (${fmtNum(totalEvicted)}) · ▮ Drops</text>
        <text x="${padL - 5}" y="${padT + 4}" fill="#0f766e" font-size="10" text-anchor="end">${fmtNum(maxState)}</text>
        <text x="${padL}" y="${h2 - 5}" fill="#64748b" font-size="10">Watermark-bounded state eviction keeps RocksDB memory stable</text>
      </svg>
    </div>`;
  }

  function renderCheckpointRecovery(data) {
    const box = $("recovery-box");
    const btn = $("btn-checkpoint-recovery");
    if (!box || !data) return;
    btn.disabled = data.running || !data.available;
    btn.textContent = data.running ? "Checking recovery…" : "Test checkpoint recovery";
    if (!data.available && data.phase === "unavailable") {
      box.innerHTML = `<p class="muted" style="margin:0">Unavailable in this deployment. Recovery requires the explicitly owned live Docker stream; Kubernetes and read-only deployments do not expose this control.</p>`;
      return;
    }
    const phaseIdx = { idle: -1, seeding: 0, stopping: 1, buffering: 2, restarting: 3, reconciling: 3, completed: 4, failed: 3 }[data.phase] ?? -1;
    const stepLabels = ["1. Seed IDs", "2. Stop Stream", "3. Buffer Dups", "4. Resume & Check"];
    const stepperHtml = `<div class="recovery-stepper">${stepLabels.map((lbl, idx) => {
      const cls = phaseIdx > idx ? "done" : (phaseIdx === idx ? "active" : "");
      return `<div class="rec-step ${cls}">${esc(lbl)}</div>`;
    }).join("")}</div>`;

    if (data.phase === "idle") {
      box.innerHTML = `${stepperHtml}<p class="muted small-note" style="margin-top:0.35rem">Controlled interruption: seed event IDs, stop the stream container, queue duplicates and new events in Kafka, then verify identical query identity, all partition offsets, and replay suppression after restart.</p>`;
      return;
    }

    const ev = data.evidence || {};
    const fences = ev.target_offsets || {};
    const consumed = ev.consumed_offsets || {};
    const reached = Object.keys(fences).length > 0 && Object.entries(fences).every(([part, offset]) => consumed[part] >= offset);
    box.innerHTML = `
      ${stepperHtml}
      <div class="replay-head"><strong>${esc(data.phase.replaceAll("_", " ").toUpperCase())}</strong><span>${Number(data.elapsed_seconds).toFixed(1)}s · ${fmtNum(data.buffered_events)} queued</span></div>
      <div class="verdict-grid">
        <div class="verdict-card ${ev.checkpoint_resumed ? "ok" : ""}"><span>Query continuity</span><strong>${ev.checkpoint_resumed ? "Same query identity" : "Not verified"}</strong></div>
        <div class="verdict-card ${reached ? "ok" : ""}"><span>Partition offsets</span><strong>${reached ? "All fences reached" : "Not verified"}</strong></div>
        <div class="verdict-card ${ev.state_restored ? "ok" : ""}"><span>RocksDB replay state</span><strong>${ev.state_restored ? `${fmtNum(ev.duplicates_suppressed)} dups suppressed` : "Not verified"}</strong></div>
      </div>
      <p class="muted small-note">${esc(ev.scope || "This check verifies checkpoint resumption and replay suppression; it does not claim end-to-end exactly-once sink delivery.")}</p>
      ${ev.restart_error ? `<p class="small-note" style="color:var(--danger);font-weight:700">${esc(ev.restart_error)}</p>` : ""}
      <details class="evidence-details"><summary>Recovery log &amp; partition offsets</summary>
        <pre class="crash-log" style="margin-top:0.4rem;">${esc((data.logs || []).join("\n"))}</pre>
        <p class="small-note">Targets: <code>${esc(JSON.stringify(fences))}</code><br>Consumed: <code>${esc(JSON.stringify(consumed))}</code></p>
      </details>`;
  }

  async function refreshCheckpointRecovery() {
    try {
      const data = await apiGet("/api/v1/cluster/checkpoint-recovery");
      renderCheckpointRecovery(data);
      if (data.running && !state.recoveryPollTimer) {
        state.recoveryPollTimer = setInterval(async () => {
          try {
            const cur = await apiGet("/api/v1/cluster/checkpoint-recovery");
            renderCheckpointRecovery(cur);
            refreshClusterStatus();
            if (!cur.running) {
              clearInterval(state.recoveryPollTimer);
              state.recoveryPollTimer = null;
              refreshStreaming();
            }
          } catch {
            clearInterval(state.recoveryPollTimer);
            state.recoveryPollTimer = null;
          }
        }, 1200);
      }
    } catch (err) {
      if ($("recovery-box")) $("recovery-box").innerHTML = `<span class="muted">Checkpoint recovery endpoint unavailable: ${esc(err.message)}</span>`;
    }
  }

  async function triggerCheckpointRecovery() {
    const btn = $("btn-checkpoint-recovery");
    if (btn?.disabled) return;
    if (btn) { btn.disabled = true; btn.textContent = "Starting recovery…"; }
    try {
      const data = await apiRequest("/api/v1/cluster/checkpoint-recovery", { method: "POST" });
      renderCheckpointRecovery(data);
      refreshCheckpointRecovery();
      refreshClusterStatus();
    } catch (err) {
      if ($("recovery-box")) $("recovery-box").innerHTML = `<span class="muted">Checkpoint recovery blocked/failed: ${esc(err.message)}</span>`;
      if (btn) { btn.disabled = false; btn.textContent = "Test checkpoint recovery"; }
      refreshClusterStatus();
    }
  }

  function renderStressWave(data) {
    const box = $("stress-wave-box");
    const btn = $("btn-stress-wave");
    if (!box || !data) return;
    if (btn) {
      btn.disabled = Boolean(data.running) || !data.available;
      btn.textContent = data.running
        ? "Stress wave running…"
        : `Stress · ${fmtNum(data.target_events)} @ ${fmtNum(data.requested_rate_ev_s)}/s`;
    }
    if (data.phase === "idle" || data.phase === "unavailable") {
      box.classList.add("hidden");
      return;
    }
    box.classList.remove("hidden");
    const lagDone = data.phase === "completed" && data.current_kafka_lag === 0;
    box.innerHTML = `
      <div class="replay-head">
        <span><strong>Overload &amp; catch-up</strong> · ${esc(String(data.phase).toUpperCase())} (${Number(data.elapsed_seconds || 0).toFixed(1)}s)</span>
        <span>${fmtNum(data.events_sent)} Kafka records acknowledged @ <strong>${fmtNum(data.emit_rate_ev_s, 0)} records/s</strong></span>
      </div>
      <p class="small-note muted">${fmtNum(data.base_events_sent)} base + ${fmtNum(data.duplicate_events_sent)} duplicate copies · ${fmtNum(data.poison_events_sent)} malformed · Planned rate: ${fmtNum(data.requested_rate_ev_s)} base/s.</p>
      <div class="replay-bar"><div class="replay-fill spark" style="width:${Number(data.progress_pct || 0)}%"></div></div>
      <div class="verdict-grid">
        <div class="verdict-card ${lagDone ? "ok" : ""}"><span>Wave offset backlog</span><strong>Peak ${fmtNum(data.peak_kafka_lag)} → ${fmtNum(data.current_kafka_lag)}</strong></div>
        <div class="verdict-card ${data.batches_observed > 1 ? "ok" : ""}"><span>Observed batches</span><strong>${fmtNum(data.batches_observed)} micro-batch(es)</strong></div>
        <div class="verdict-card ${data.rocksdb_peak_rows > 0 ? "ok" : ""}"><span>RocksDB State</span><strong>Peak ${fmtNum(data.rocksdb_peak_rows)} keys</strong></div>
        <div class="verdict-card ${data.rocksdb_evicted_rows > 0 ? "ok" : ""}"><span>Observed state eviction</span><strong>${fmtNum(data.rocksdb_evicted_rows)} keys evicted</strong></div>
      </div>
      <p class="small-note muted">${lagDone ? "Acknowledged wave drained." : (data.phase === "timed_out" ? "Observation timed out; the wave has not been verified as drained." : "Observing offset progress.")} ${data.rocksdb_evicted_rows > 0 ? "State removals observed." : "State eviction not observed."} Offset drain does not finalize event-time windows.</p>
      <div class="small-note muted">${esc((data.logs || []).slice(-1)[0] || "")}</div>`;
  }

  async function refreshStressWave() {
    try {
      const data = await apiGet("/api/v1/stream/stress");
      renderStressWave(data);
      if (data.running && !state.stressPollTimer) {
        state.stressPollTimer = setInterval(async () => {
          try {
            const cur = await apiGet("/api/v1/stream/stress");
            renderStressWave(cur);
            refreshStreaming();
            if (!cur.running) {
              clearInterval(state.stressPollTimer);
              state.stressPollTimer = null;
            }
          } catch {
            clearInterval(state.stressPollTimer);
            state.stressPollTimer = null;
          }
        }, 1200);
      }
    } catch {
      /* optional in read-only mode */
    }
  }

  async function triggerStressWave() {
    const btn = $("btn-stress-wave");
    if (btn?.disabled) return;
    if (btn) { btn.disabled = true; btn.textContent = "Starting stress wave…"; }
    const log = $("stream-dispatch-log");
    try {
      const data = await apiRequest("/api/v1/stream/stress", { method: "POST" });
      renderStressWave(data);
      if (log) log.textContent = `Stress wave started: ${fmtNum(data.target_events)} base events plus duplicates. Observe emission rate, backlog drain, and RocksDB state removals below.`;
      refreshStressWave();
    } catch (err) {
      if (log) log.textContent = `Stress wave blocked/failed: ${err.message}`;
      if (btn) btn.disabled = false;
      refreshStressWave();
    }
  }

  function renderReceipt(data, snapshot = null) {
    const box = $("last-trigger-receipt");
    const base = data.observation;
    let observation = `<p class="small-note muted">Awaiting completed-batch telemetry.</p>`;
    if (snapshot && base) {
      const sameProcess = snapshot.query_id === base.queryId && snapshot.run_id === base.runId
        && snapshot.source_namespace === base.namespace;
      const keys = ["input_rows", "dedup_dropped_rows", "watermark_dropped_rows", "dlq_events"];
      const deltas = keys.map((key) => Number(snapshot.session_totals?.[key] ?? 0) - Number(base.totals[key] ?? 0));
      if (sameProcess && deltas.every((n) => n >= 0)) {
        const offsets = snapshot.kafka_end_offsets?.[data.topic] || {};
        const fence = Object.entries(data.acknowledged_offsets || {});
        const drained = fence.length > 0 && fence.every(([partition, end]) => Number(offsets[partition] ?? -1) >= end);
        observation = `<div class="wave-counters">
            <span>+${fmtNum(deltas[0])} consumed</span>
            <span>+${fmtNum(deltas[1])} duplicates dropped</span>
            <span>+${fmtNum(deltas[2])} past-watermark dropped</span>
            <span>+${fmtNum(deltas[3])} quarantined</span>
          </div>
          <strong>${drained ? "Acknowledged wave consumed" : "Waiting for this wave's Kafka offset frontier"}</strong>
          <p class="small-note muted">Counter deltas cover this observation interval (including any concurrent traffic). The offset frontier verifies consumption; event-time finalization is separate.</p>`;
      } else {
        observation = `<p class="small-note muted">Query process changed; this counter baseline is no longer comparable. Send a new wave to observe a fresh interval.</p>`;
      }
    }
    const cancelNote = data.paired_cancel_events > 0
      ? ` · ${fmtNum(data.paired_cancel_events)} paired buy+cancel orders (net 0)` : "";
    box.innerHTML = `<strong>Injection #${fmtNum(data.injection)} · ${fmtNum(data.events_sent)} records acknowledged by Kafka</strong>
      <p class="small-note muted">Input composition: ${fmtNum(data.duplicate_events || 0)} duplicate copies · ${fmtNum(data.beyond_watermark_events || 0)} older than dispatch watermark · ${fmtNum(data.poison_events || 0)} malformed${cancelNote}. Inputs are not guaranteed drop counts.</p>
      ${observation}`;
    box.classList.remove("hidden", "muted");
  }

  function renderReconciliation(m) {
    const box = $("reconciliation-box");
    const pill = $("recon-pill");
    if (!box) return;
    const t = m?.session_totals || {};
    const input = Number(t.input_rows ?? 0);
    if (!input) {
      box.innerHTML = `<span class="muted">No micro-batch has consumed rows yet. Send a workload below; counters update when Spark commits the batch.</span>`;
      if (pill) { pill.textContent = "Awaiting batch"; pill.className = "badge-tag"; }
      return;
    }
    const valid = Number(t.valid_records ?? 0);
    const invalid = Number(t.invalid_records ?? 0);
    const dedup = Number(t.dedup_dropped_rows ?? 0);
    const wm = Number(t.watermark_dropped_rows ?? 0);
    const dlq = Number(t.dlq_events ?? 0);
    const schemaDelta = Math.abs(input - (valid + invalid));
    const dlqDelta = Math.abs(invalid - dlq);
    const okSchema = schemaDelta === 0;
    const okDlq = dlqDelta === 0;
    if (pill) {
      pill.textContent = okSchema && okDlq ? "Conservation Δ = 0" : "Review counters";
      pill.className = `badge-tag ${okSchema && okDlq ? "pill-ok" : "pill-bad"}`;
    }
    box.innerHTML = `
      <div class="verdict-grid">
        <div class="verdict-card ${okSchema ? "ok" : "bad"}"><span>Session accounting</span><strong>${fmtNum(input)} = ${fmtNum(valid)} + ${fmtNum(invalid)} (Δ ${fmtNum(schemaDelta)})</strong></div>
        <div class="verdict-card ${dedup > 0 ? "ok" : ""}"><span>Duplicates Suppressed (RocksDB)</span><strong>${fmtNum(dedup)} dropped</strong></div>
        <div class="verdict-card ${wm > 0 ? "ok" : ""}"><span>Beyond-Watermark Dropped</span><strong>${fmtNum(wm)} dropped</strong></div>
        <div class="verdict-card ${okDlq ? "ok" : "warn"}"><span>Session DLQ deliveries</span><strong>${fmtNum(dlq)} / ${fmtNum(invalid)} ${okDlq ? "matched" : "review"}</strong></div>
      </div>
      <p class="muted small-note">Completed-batch counters cover the active query process, not a single injection. Duplicates and watermark drops are operator-level totals.</p>`;
  }

  async function refreshStreaming() {
    if (state.streamInFlight) return;
    const ns = $("stream-namespace")?.value || state.catalog?.trend_namespaces?.[0];
    if (!ns) return;
    state.streamInFlight = true;
    try {
      const [sm, trends] = await Promise.all([
        apiGet(`/api/v1/streaming/metrics?source_namespace=${encodeURIComponent(ns)}`).catch(() => ({ available: false })),
        apiGet(`/api/v1/trends?source_namespace=${encodeURIComponent(ns)}&as_of_event_time=${encodeURIComponent(new Date().toISOString())}`).catch(() => ({ available: false, status: "missing" })),
      ]);

      const m = sm.available && sm.metrics ? sm.metrics : null;
      if (m) {
        const rate = Number(m.processed_rows_per_second || m.input_rows_per_second || 0);
        $("stm-rate-val").textContent = `${fmtNum(rate, 1)} ev/s`;
        const cap = m.max_offsets_per_trigger ? `cap ${fmtNum(m.max_offsets_per_trigger)}/batch` : "bounded";
        $("stm-rate-sub").textContent = `Batch #${m.batch_id ?? "—"} · ${m.trigger_interval || "5s"} (${cap}) · ${fmtNum(m.num_input_rows)} rows`;

        const wm = m.event_time_watermark ? new Date(m.event_time_watermark).toLocaleTimeString() : "—";
        $("stm-wm-val").textContent = wm;
        const bundles = m.session_totals?.finalized_bundles ?? 0;
        const memTxt = m.state_memory_bytes ? ` (${fmtBytes(m.state_memory_bytes)})` : "";
        $("stm-wm-sub").textContent = `RocksDB: ${fmtNum(m.state_rows_total)} keys${memTxt} · ${fmtNum(bundles)} finalized bundle(s)`;

        // Fix: read actual latency_ms.{mean, maximum} from src/module3/metrics.py
        const ioLat = m.input_to_output_latency;
        const meanClose = ioLat?.status === "measured" ? Number(ioLat.latency_ms?.mean) : null;
        const maxClose = ioLat?.status === "measured" ? Number(ioLat.latency_ms?.maximum) : null;
        const trigMs = Number(m.trigger_execution_ms || 0);
        $("stm-latency").textContent = Number.isFinite(meanClose)
          ? `${fmtNum(trigMs)} ms · ${fmtNum(meanClose / 1000, 1)}s close`
          : `${fmtNum(trigMs)} ms`;
        $("stm-updated").textContent = Number.isFinite(maxClose)
          ? `Spark compute ${fmtNum(trigMs)} ms · Window close mean ${fmtNum(meanClose / 1000, 1)}s / max ${fmtNum(maxClose / 1000, 1)}s`
          : `Spark triggerExecution ${fmtNum(trigMs)} ms · waiting for finalized window close sample`;

        $("stream-spark-pill").textContent = `Query ${String(m.query_id || "").slice(0, 8)} · Batch #${m.batch_id ?? "—"}`;
        renderReconciliation(m);
        renderStreamSparkline(m.recent_batches || []);
        if (state.lastTrigger) renderReceipt(state.lastTrigger, m);
      } else {
        $("stm-rate-val").textContent = "—";
        $("stm-wm-val").textContent = "—";
        $("stm-latency").textContent = "—";
        $("stream-spark-pill").textContent = "No metrics yet";
        renderReconciliation(null);
        renderStreamSparkline([]);
      }

      if (trends.available && trends.items?.length) {
        const hashShort = trends.content_sha256 ? ` · ${trends.content_sha256.slice(0, 8)}` : "";
        $("trend-window-pill").textContent = `Window end ${new Date(trends.window_end).toLocaleTimeString()}${hashShort}`;
        renderBars($("trend-bars"), trends.items.slice(0, 12).map((item) => ({
          key: String(item.product_id),
          label: `#${item.trend_rank} ${item.product_name || `Product #${item.product_id}`}`,
          value: item.trend_score,
          display: `${item.purchase_count_30m}/${item.purchase_count_120m} | ${Number(item.trend_score).toFixed(3)}`,
        })));
      } else {
        $("trend-window-pill").textContent = `Status: ${trends.status || "waiting"}`;
        $("trend-bars").innerHTML = `<p class="muted">No finalized window bundle yet (${esc(trends.reason || trends.status || "waiting")}).</p>`;
      }

      try {
        const cl = await apiGet("/api/v1/cluster/status");
        state.cluster = cl;
        updateClusterBadge(cl);
        renderControlPlane(cl);
        const kf = cl.kafka || {};
        $("kafka-lag-strip").innerHTML = kf.available
          ? `Topic <strong>${esc(kf.topic)}</strong> · <strong>${kf.partitions}</strong> partitions · End offsets: <code>${esc(JSON.stringify(kf.end_offsets))}</code> · Consumer lag: <strong>${fmtNum(kf.total_lag)}</strong>`
          : `<span class="muted">Kafka broker telemetry unavailable.</span>`;
      } catch {
        $("kafka-lag-strip").textContent = "Kafka partition lag check unavailable.";
      }
    } catch (err) {
      $("stream-dispatch-log").textContent = `Telemetry refresh warning: ${err.message}`;
    } finally {
      state.streamInFlight = false;
    }
  }

  async function dispatchStreamScenario(scenario, count = 600) {
    if (state.scenarioDispatching) return;
    state.scenarioDispatching = true;
    const triggers = [...document.querySelectorAll(".stream-trigger")];
    triggers.forEach((b) => { b.disabled = true; });
    const log = $("stream-dispatch-log");
    log.textContent = `Dispatching ${fmtNum(count)} ${scenario} events to Kafka…`;
    try {
      const namespace = $("stream-namespace").value;
      const baseline = await apiGet(`/api/v1/streaming/metrics?source_namespace=${encodeURIComponent(namespace)}`);
      if (!baseline.available || !baseline.metrics) throw new Error("Live metrics are needed before recording an observation interval");
      const data = await apiRequest("/api/v1/stream/trigger", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ scenario, count: Number(count) || 600 }),
      });
      const poisonNote = data.poison_events ? ` · ${data.poison_events} poison` : "";
      state.injectionCount += 1;
      data.injection = state.injectionCount;
      data.observation = {
        namespace,
        queryId: baseline.metrics.query_id,
        runId: baseline.metrics.run_id,
        totals: baseline.metrics.session_totals,
      };
      state.lastTrigger = data;
      log.textContent = `Dispatched ${fmtNum(data.events_sent)} events (${data.beyond_watermark_events} past-watermark, ${data.within_watermark_events} in-watermark, ${data.duplicate_events} duplicates${poisonNote}) to ${data.topic} at ${new Date(data.dispatched_at).toLocaleTimeString()}.`;
      renderReceipt(data);
      state.dispatchTimers.forEach(clearTimeout);
      state.dispatchTimers = [2500, 6000, 10000, 15000].map((ms) => setTimeout(() => {
        refreshStreaming();
        refreshDlqInspector();
      }, ms));
    } catch (err) {
      log.textContent = `Scenario trigger: ${err.message}`;
    } finally {
      state.scenarioDispatching = false;
      triggers.forEach((b) => { b.disabled = false; });
    }
  }

  function highlightDlqPayload(rawPayload) {
    const escaped = esc(String(rawPayload || "").slice(0, 110));
    return escaped.replace(/(MALFORMED|invalid_action|\bnull\b)/gi, `<span class="dlq-bad-token">$1</span>`);
  }

  async function refreshDlqInspector() {
    const box = $("dlq-inspector-box");
    const pill = $("dlq-count-pill");
    if (!box) return;
    try {
      const data = await apiGet("/api/v1/stream/dlq?limit=8");
      if (pill) pill.textContent = `${fmtNum(data.total_messages)} message(s)`;
      if (!data.records?.length) {
        box.innerHTML = `<span class="muted">DLQ topic <code>${esc(data.dlq_topic)}</code> is clean (0 quarantined records). Send a <strong>Data quality</strong> or <strong>Purchase &amp; cancel</strong> wave to route poison payloads here.</span>`;
        return;
      }
      box.innerHTML = `<table>
        <thead><tr><th>Offset</th><th>Reason</th><th>Quarantined Payload</th></tr></thead>
        <tbody>${data.records.map((r) => `<tr><td><code>p${r.partition}:${r.offset}</code></td><td><strong>${esc(r.reason)}</strong></td><td><code>${highlightDlqPayload(r.payload)}</code></td></tr>`).join("")}</tbody>
      </table>`;
    } catch (err) {
      if (pill) pill.textContent = "Unavailable";
      box.innerHTML = `<span class="muted">${esc(err.message)}</span>`;
    }
  }

  /* ---------------- TAB 3: LAKEHOUSE ACID ---------------- */

  function renderLakehouseLineage(tableObj) {
    const box = $("lakehouse-lineage-box");
    const head = $("lh-lineage-heading");
    if (!box) return;
    if (!tableObj) {
      box.innerHTML = `<p class="muted" style="margin:0">Select an initialized Iceberg table on the left to inspect its snapshot parent chain and table properties.</p>`;
      return;
    }
    const shortName = tableObj.table.split(".").pop();
    if (head) head.textContent = `Snapshot lineage · ${shortName}`;
    const props = tableObj.properties || {};
    const propsHtml = Object.keys(props).length
      ? `<div style="margin-bottom:0.65rem;">
          <div class="subhead" style="margin-top:0">Iceberg Table Properties</div>
          ${Object.entries(props).map(([k, v]) => `<div class="small-note" style="margin:0.15rem 0"><strong>${esc(k)}:</strong> <code>${esc(v)}</code></div>`).join("")}
        </div>`
      : "";
    const snaps = tableObj.snapshots || [];
    if (!snaps.length) {
      box.innerHTML = `${propsHtml}<p class="muted" style="margin:0">Table <code>${esc(tableObj.table)}</code> has no committed snapshots yet.</p>`;
      return;
    }
    const chainHtml = snaps.map((s) => {
      const isCurrent = s.snapshot_id === tableObj.current_snapshot_id;
      const parentTxt = s.parent_id != null ? `parent #${String(s.parent_id).slice(-6)}` : "root snapshot";
      const deltaTxt = [
        s.added_records ? `+${fmtNum(s.added_records)} rows` : "",
        s.deleted_records ? `-${fmtNum(s.deleted_records)} rows` : "",
        s.added_files ? `+${fmtNum(s.added_files)} files` : "",
        s.deleted_files ? `-${fmtNum(s.deleted_files)} files` : "",
      ].filter(Boolean).join(" · ");
      const ts = s.committed_at_utc ? new Date(s.committed_at_utc).toLocaleTimeString() : "—";
      return `<div class="snap-node ${isCurrent ? "active-snap" : ""}">
        <div class="replay-head" style="margin-bottom:0.15rem;">
          <span><strong>#${String(s.snapshot_id).slice(-8)}</strong> · <code>${esc(s.operation)}</code>${isCurrent ? ` <span class="tag-pill tag-parity">CURRENT</span>` : ""}</span>
          <span class="muted">${esc(ts)}</span>
        </div>
        <div class="small-note muted" style="margin:0">${esc(parentTxt)}${deltaTxt ? ` · ${esc(deltaTxt)}` : ""}${s.total_data_files != null ? ` · Total: ${fmtNum(s.total_records)} rows / ${fmtNum(s.total_data_files)} file(s)` : ""}</div>
      </div>`;
    }).join("");
    box.innerHTML = `${propsHtml}<div class="subhead" style="margin-top:0">Committed Snapshots (newest first)</div>${chainHtml}`;
  }

  async function refreshLakehouseStatus() {
    const box = $("lakehouse-status-box");
    if (!box) return;
    try {
      const [tablesRes, maintRes] = await Promise.all([
        apiGet("/api/v1/lakehouse/tables"),
        apiGet("/api/v1/lakehouse/maintain").catch(() => null),
      ]);
      const tables = tablesRes.tables || [];
      state.lakehouseTables = tables;
      if ($("lh-catalog-pill")) $("lh-catalog-pill").textContent = `${tablesRes.catalog || "lakehouse"}.${tablesRes.namespace || "instacart"}`;

      const activeTables = tables.filter((t) => t.exists);
      const liveEv = tables.find((t) => t.table.endsWith(".live_events"));
      const totalBytes = activeTables.reduce((acc, t) => acc + Number(t.total_size_bytes || 0), 0);

      if ($("lh-kpi-tables")) $("lh-kpi-tables").textContent = tables.length ? `${activeTables.length} / ${tables.length}` : "0";
      if ($("lh-kpi-tables-sub")) $("lh-kpi-tables-sub").textContent = tablesRes.live_webhdfs ? "Live WebHDFS Iceberg catalog" : "WebHDFS not configured in this runtime";
      if ($("lh-kpi-live-rows")) $("lh-kpi-live-rows").textContent = liveEv?.exists ? fmtNum(liveEv.total_records) : "—";
      if ($("lh-kpi-size")) $("lh-kpi-size").textContent = totalBytes > 0 ? fmtBytes(totalBytes) : "—";
      if ($("lh-kpi-files")) $("lh-kpi-files").textContent = liveEv?.exists ? fmtNum(liveEv.total_data_files) : "—";

      const btn = $("btn-lakehouse-maintain");
      if (btn && maintRes) {
        btn.disabled = Boolean(maintRes.running) || !maintRes.available;
        btn.textContent = maintRes.running ? "Sync & compaction running…" : "Sync & compact";
      }

      if (!state.selectedLakehouseTable || !tables.some((t) => t.table === state.selectedLakehouseTable)) {
        const preferred = (liveEv?.exists ? liveEv : activeTables[0]) || tables[0] || null;
        state.selectedLakehouseTable = preferred ? preferred.table : null;
      }

      const rows = tables.map((t) => {
        const ops = (t.snapshots || []).slice(0, 2).map((s) => esc(s.operation)).join(" ← ");
        const selected = t.table === state.selectedLakehouseTable ? "selected-row" : "";
        return `<tr class="clickable-row ${selected}" data-table="${esc(t.table)}">
          <td><code>${esc(t.table.split(".").pop())}</code></td>
          <td>${t.exists ? fmtNum(t.total_records) : "—"}</td>
          <td>${t.exists ? fmtNum(t.total_data_files) : "—"}</td>
          <td>${t.exists && t.total_size_bytes > 0 ? fmtBytes(t.total_size_bytes) : "—"}</td>
          <td>${ops || `<span class='muted'>${t.exists ? "committed" : "not initialized"}</span>`}</td>
        </tr>`;
      }).join("");
      box.innerHTML = tables.length
        ? `<table class="num-table">
            <thead><tr><th>Iceberg Table</th><th>Records</th><th>Files</th><th>Parquet Size</th><th>Latest Ops</th></tr></thead>
            <tbody>${rows}</tbody>
          </table>`
        : `<p class="muted" style="margin:0">No Iceberg table metadata available (WebHDFS offline or unconfigured).</p>`;

      box.querySelectorAll("tr.clickable-row").forEach((tr) => {
        tr.addEventListener("click", () => {
          state.selectedLakehouseTable = tr.dataset.table;
          box.querySelectorAll("tr.clickable-row").forEach((r) => r.classList.toggle("selected-row", r === tr));
          renderLakehouseLineage(state.lakehouseTables.find((t) => t.table === state.selectedLakehouseTable) || null);
        });
      });
      renderLakehouseLineage(tables.find((t) => t.table === state.selectedLakehouseTable) || null);

      const syncBox = $("lakehouse-sync-box");
      if (syncBox) {
        const sync = maintRes?.last_sync;
        const cmp = maintRes?.last_compact;
        if (cmp || sync) {
          const tt = sync?.time_travel_diff;
          const ttHtml = tt && (tt.before_snapshot_id != null || tt.after_snapshot_id != null)
            ? `<div class="tt-diff-box">
                <div class="tt-side">
                  <span class="eyebrow">VERSION AS OF (Before)</span>
                  <strong>${tt.before_snapshot_id != null ? `Snapshot #${String(tt.before_snapshot_id).slice(-8)}` : "Initial empty table"}</strong>
                  <span>purchase: <strong>${fmtNum(tt.before_counts?.purchase ?? 0)}</strong> · cancel tombstones: <strong>${fmtNum(tt.before_counts?.cancel ?? 0)}</strong></span>
                </div>
                <div class="tt-arrow" aria-hidden="true">→</div>
                <div class="tt-side">
                  <span class="eyebrow">VERSION AS OF (After ACID Merge)</span>
                  <strong>${tt.after_snapshot_id != null ? `Snapshot #${String(tt.after_snapshot_id).slice(-8)}` : "No snapshot"}</strong>
                  <span>purchase: <strong>${fmtNum(tt.after_counts?.purchase ?? 0)}</strong> · cancel tombstones: <strong>${fmtNum(tt.after_counts?.cancel ?? 0)}</strong></span>
                </div>
              </div>`
            : "";
          const logDrawer = maintRes?.logs?.length
            ? `<details class="evidence-details"><summary>Maintenance execution log</summary><pre class="crash-log" style="margin-top:0.4rem;">${esc(maintRes.logs.join("\n"))}</pre></details>`
            : "";
          const compacted = cmp && Number(cmp.after_data_files) < Number(cmp.before_data_files);
          syncBox.innerHTML = `
            <div class="verdict-grid">
              <div class="verdict-card ok"><span>Incremental Merge</span><strong>+${fmtNum(sync?.purchases_synced)} purchases · ${fmtNum(sync?.cancellations_applied)} cancel tombstones</strong></div>
              <div class="verdict-card ${compacted ? "ok" : ""}"><span>File Compaction</span><strong>${fmtNum(cmp?.before_data_files)} → ${fmtNum(cmp?.after_data_files)} file(s)${compacted ? "" : " (already compact)"}</strong></div>
              <div class="verdict-card"><span>Kafka Rows Scanned</span><strong>${fmtNum(sync?.kafka_rows_scanned)} (${sync?.incremental ? "incremental" : "full"})</strong></div>
            </div>
            ${ttHtml}${logDrawer}`;
        } else if (maintRes?.logs?.length) {
          syncBox.innerHTML = `<p class="small-note muted" style="margin:0">${esc(maintRes.logs[maintRes.logs.length - 1])}</p>`;
        } else {
          syncBox.textContent = "Ready to sync live Kafka purchases and cancellations into Iceberg and compact small files.";
        }
      }
    } catch (err) {
      box.innerHTML = `<span class="muted">Lakehouse inspect error: ${esc(err.message)}</span>`;
    }
  }

  async function triggerLakehouseMaintain() {
    const btn = $("btn-lakehouse-maintain");
    if (btn?.disabled) return;
    if (btn) { btn.disabled = true; btn.textContent = "Syncing & compacting…"; }
    const box = $("lakehouse-sync-box");
    try {
      await apiRequest("/api/v1/lakehouse/maintain", { method: "POST" });
      await refreshLakehouseStatus();
      if (!state.lakehouseTimer) {
        state.lakehouseTimer = setInterval(async () => {
          try {
            const st = await apiGet("/api/v1/lakehouse/maintain");
            await refreshLakehouseStatus();
            if (!st.running) {
              clearInterval(state.lakehouseTimer);
              state.lakehouseTimer = null;
            }
          } catch {
            clearInterval(state.lakehouseTimer);
            state.lakehouseTimer = null;
          }
        }, 1200);
      }
    } catch (err) {
      if (box) box.innerHTML = `<span class="muted">${esc(err.message)}</span>`;
      if (btn) { btn.disabled = false; btn.textContent = "Sync & compact"; }
    }
  }

  function renderHdfsFailover(data) {
    const box = $("hdfs-failover-box");
    const btn = $("btn-hdfs-failover");
    const pill = $("hdfs-health-pill");
    if (!box || !data) return;

    const topo = data.topology || {};
    const live = Number(topo.live_datanodes ?? 0);
    const dead = Number(topo.dead_datanodes ?? 0);
    const under = Number(topo.under_replicated_blocks ?? 0);
    const missing = Number(topo.missing_blocks ?? 0);
    const rep = topo.replication_factor;

    const totalDns = Math.max(live + dead, Number(data.evidence?.baseline_live_datanodes || 0), 2);
    if ($("hdfs-kpi-live")) {
      $("hdfs-kpi-live").textContent = topo.reachable ? `${live} / ${totalDns}` : "Offline";
      const liveNames = (topo.live_nodes || []).join(", ") || "none";
      const deadTxt = dead > 0 ? ` · ${dead} dead (${(topo.dead_nodes || []).join(", ")})` : " (0 dead)";
      $("hdfs-kpi-live-sub").textContent = topo.reachable ? `${liveNames}${deadTxt}` : "NameNode JMX unreachable";
    }
    if ($("hdfs-kpi-rep")) {
      $("hdfs-kpi-rep").textContent = rep ? `${rep}×` : "—";
      $("hdfs-kpi-rep-sub").textContent = rep ? `dfs.replication=${rep} across Iceberg warehouse` : "Waiting for warehouse probe";
    }
    if ($("hdfs-kpi-under")) {
      $("hdfs-kpi-under").textContent = topo.reachable ? fmtNum(under) : "—";
      $("hdfs-kpi-under-sub").textContent = topo.reachable
        ? `NameNode JMX block health (${fmtNum(missing)} missing)`
        : "NameNode JMX unreachable";
    }
    if (pill) {
      if (!topo.reachable) {
        pill.textContent = "Offline";
        pill.className = "pill pill-bad";
      } else if (data.running) {
        pill.textContent = "Drilling…";
        pill.className = "pill pill-warn";
      } else if (live >= 2 && dead === 0 && under === 0 && missing === 0) {
        pill.textContent = `Healthy · ${live}/${totalDns}`;
        pill.className = "pill pill-ok";
      } else {
        pill.textContent = `Degraded · ${live}/${totalDns}`;
        pill.className = "pill pill-warn";
      }
    }

    const activeOwner = data.control_plane?.active_owner;
    const lockedByOther = Boolean(activeOwner && activeOwner !== "hdfs_failover");
    if (btn) {
      btn.disabled = data.running || !data.available || lockedByOther || (data.phase === "idle" && topo.reachable && live < 2);
      btn.textContent = data.running ? "Running failover drill…" : "Run DataNode failover drill";
    }

    const scopeHtml = `<p class="muted small-note" style="margin-top:0.4rem;">Scope: proves single-DataNode container failover on one host; host/rack fault tolerance requires multi-host DataNodes (<code>dfs.replication=3</code>) and NameNode HA.</p>`;

    if (!data.available && data.phase === "unavailable") {
      box.innerHTML = `<p class="muted" style="margin:0">Unavailable in this deployment. Failover control requires WebHDFS and an explicitly owned Docker <code>datanode-2</code> container; live read-only topology KPIs remain active above.</p>${scopeHtml}`;
      return;
    }

    const phaseOrder = { idle: -1, baseline: 0, stopping: 1, reading: 2, reviving: 3, completed: 4 };
    const failedIdx = phaseOrder[data.failed_phase] ?? -1;
    const phaseIdx = data.phase === "failed" ? failedIdx : (phaseOrder[data.phase] ?? -1);
    const stepLabels = ["1. Baseline (2/2)", "2. Stop datanode-2", "3. Live Read Proof", "4. Revive & Heal"];
    const stepperHtml = `<div class="recovery-stepper">${stepLabels.map((lbl, idx) => {
      let cls = "";
      if (data.phase === "failed" && idx === failedIdx) cls = "failed";
      else if (phaseIdx > idx) cls = "done";
      else if (phaseIdx === idx) cls = "active";
      return `<div class="rec-step ${cls}">${esc(lbl)}</div>`;
    }).join("")}</div>`;

    if (data.phase === "idle") {
      const preflightNote = topo.reachable && live < 2
        ? `<p class="small-note" style="color:var(--warn);font-weight:700;margin-top:0.35rem;">Topology is currently degraded (${live}/2 live). Restore both DataNodes before starting the failover drill.</p>`
        : `<p class="muted small-note" style="margin-top:0.35rem;">Stops <code>datanode-2</code>, waits for NameNode dead detection (~15s), reads an Iceberg Parquet file directly from the surviving replica with SHA-256 verification, then revives <code>datanode-2</code> to 2/2.</p>`;
      box.innerHTML = `${stepperHtml}${preflightNote}${scopeHtml}`;
      return;
    }

    const ev = data.evidence || {};
    const degOk = Boolean(ev.degraded_confirmed);
    const readOk = Boolean(ev.checksum_match);
    const healOk = Boolean(ev.healed_confirmed);
    const bytesTxt = ev.degraded_bytes ? fmtBytes(ev.degraded_bytes) : "—";
    const hostTxt = ev.degraded_served_by || "surviving replica";
    box.innerHTML = `
      ${stepperHtml}
      <div class="replay-head"><strong>${esc(data.phase.toUpperCase())}</strong><span>${Number(data.elapsed_seconds).toFixed(1)}s</span></div>
      <div class="verdict-grid">
        <div class="verdict-card ${degOk ? "ok" : ""}"><span>Degraded Topology</span><strong>${degOk ? `${ev.degraded_live_datanodes} / 2 Live · ${ev.degraded_dead_datanodes} Dead` : "Waiting…"}</strong></div>
        <div class="verdict-card ${readOk ? "ok" : ""}"><span>Surviving Iceberg Read</span><strong>${readOk ? `${esc(hostTxt)} · ${bytesTxt} · 0 errors` : "Waiting…"}</strong></div>
        <div class="verdict-card ${healOk ? "ok" : ""}"><span>Post-Revival Health</span><strong>${healOk ? `${ev.post_live_datanodes} / 2 Live · ${fmtNum(ev.post_under_replicated_blocks)} under-rep` : "Waiting…"}</strong></div>
      </div>
      ${data.error ? `<p class="small-note" style="color:var(--danger);font-weight:700;margin-top:0.35rem;">${esc(data.error)}</p>` : ""}
      ${ev.revival_error ? `<p class="small-note" style="color:var(--danger);font-weight:700;margin-top:0.25rem;">Safety revival error: ${esc(ev.revival_error)}</p>` : ""}
      ${scopeHtml}
      <details class="evidence-details"><summary>Failover log, NameNode topology &amp; Parquet read receipt</summary>
        <pre class="crash-log" style="margin-top:0.4rem;">${esc((data.logs || []).join("\n"))}</pre>
        ${ev.target_path ? `<p class="small-note" style="margin-top:0.35rem;">Probe file: <code>${esc(ev.target_path)}</code><br>Baseline SHA-256: <code>${esc(String(ev.baseline_sha256 || "").slice(0, 16))}</code> · Degraded SHA-256: <code>${esc(String(ev.degraded_sha256 || "").slice(0, 16))}</code></p>` : ""}
      </details>`;
  }

  async function refreshHdfsFailover() {
    try {
      const data = await apiGet("/api/v1/lakehouse/hdfs-failover");
      renderHdfsFailover(data);
      if (data.running && !state.hdfsFailoverPollTimer) {
        state.hdfsFailoverPollTimer = setInterval(async () => {
          try {
            const cur = await apiGet("/api/v1/lakehouse/hdfs-failover");
            renderHdfsFailover(cur);
            refreshClusterStatus();
            if (!cur.running) {
              clearInterval(state.hdfsFailoverPollTimer);
              state.hdfsFailoverPollTimer = null;
              refreshLakehouseStatus();
            }
          } catch {
            clearInterval(state.hdfsFailoverPollTimer);
            state.hdfsFailoverPollTimer = null;
          }
        }, 1000);
      }
    } catch (err) {
      if ($("hdfs-failover-box")) $("hdfs-failover-box").innerHTML = `<span class="muted">HDFS failover endpoint unavailable: ${esc(err.message)}</span>`;
    }
  }

  async function triggerHdfsFailover() {
    const btn = $("btn-hdfs-failover");
    if (btn?.disabled) return;
    if (btn) { btn.disabled = true; btn.textContent = "Starting failover drill…"; }
    try {
      const data = await apiRequest("/api/v1/lakehouse/hdfs-failover", { method: "POST" });
      renderHdfsFailover(data);
      refreshHdfsFailover();
      refreshClusterStatus();
    } catch (err) {
      if ($("hdfs-failover-box")) $("hdfs-failover-box").innerHTML = `<span class="muted">HDFS failover blocked/failed: ${esc(err.message)}</span>`;
      if (btn) { btn.disabled = false; btn.textContent = "Run DataNode failover drill"; }
      refreshClusterStatus();
    }
  }

  /* ---------------- TAB 4: LAMBDA SERVING & GRAPH ---------------- */

  function renderGraphScaleBanner() {
    const m4g = state.benchmarks?.artifacts?.live_module4_graph_validation;
    const pStage = state.benchmarks?.artifacts?.live_module4_spark_metrics?.["module4.graph.final_metrics"];
    if (m4g) {
      const tasks = pStage ? ` · ${fmtNum(pStage.tasks)} Spark tasks (${pStage.failed_task_attempts || 0} fails)` : "";
      $("graph-scale-banner").innerHTML = `<strong>GraphFrames full catalog:</strong> ${fmtNum(m4g.vertex_count)} nodes · <strong>${fmtNum(m4g.edge_count)}</strong> co-purchase edges (${(m4g.pair_expansion_count / 1e6).toFixed(1)}M pairs${tasks})`;
    } else {
      $("graph-scale-banner").textContent = "Precomputed Spark GraphFrames neighborhood served from MongoDB.";
    }
  }

  function renderGraphTrials(trialsDoc) {
    const box = $("graph-trials-box");
    if (!box) return;
    const trials = Array.isArray(trialsDoc?.trials) ? trialsDoc.trials : (Array.isArray(trialsDoc) ? trialsDoc : []);
    if (!trials.length) {
      box.innerHTML = `<p class="muted small-note" style="margin:0">Graph threshold sensitivity trials are available when a full Module 4 run is mounted.</p>`;
      return;
    }
    box.innerHTML = `<table class="num-table">
      <thead><tr><th>Min w</th><th>Edges</th><th>Directed</th><th>Cov.</th><th>Role</th></tr></thead>
      <tbody>${trials.map((t) => {
        const cov = t.catalog_product_coverage != null ? `${(Number(t.catalog_product_coverage) * 100).toFixed(1)}%` : "—";
        const isSelected = t.catalog_product_coverage != null;
        return `<tr class="${isSelected ? "selected-row" : ""}">
          <td><strong>w ≥ ${fmtNum(t.min_edge_weight)}</strong></td>
          <td>${fmtNum(t.edge_count)}</td>
          <td>${fmtNum(t.directed_edge_count)}</td>
          <td>${cov}</td>
          <td>${isSelected ? `<span class="tag-pill tag-parity">Active</span>` : `<span class="muted">Tested</span>`}</td>
        </tr>`;
      }).join("")}</tbody>
    </table>`;
  }

  async function loadGraphNeighbors(productId, fallbackName = null) {
    state.activeProductId = productId;
    if (fallbackName) state.activeProductName = fallbackName;
    document.querySelectorAll(".rec-item").forEach((el) => el.classList.toggle("active", Number(el.dataset.pid) === productId));
    try {
      const data = await apiGet(`/api/v1/graph/neighbors/${productId}`);
      if (state.activeProductId !== productId) return;
      state.activeProductName = data.product_name;
      $("graph-focus-title").textContent = `${data.product_name} (#${data.product_id})${data.department ? ` · ${data.department}` : ""} · ${data.query_latency_ms} ms`;
      $("graph-metrics-pill").textContent = `PageRank ${data.pagerank.toFixed(3)} · ${data.neighbor_count} edges`;
      drawRadialGraph(data);
    } catch (err) {
      $("graph-focus-title").textContent = `${fallbackName || `Product #${productId}`}: neighborhood unavailable`;
      $("graph-metrics-pill").textContent = "Unavailable";
      $("graph-svg-wrap").innerHTML = `<p class="muted" style="padding:0.75rem">Graph lookup failed: ${esc(err.message)}</p>`;
    }
  }

  function wrapLabel(text, maxChars = 16) {
    const words = String(text || "").split(/\s+/).filter(Boolean);
    const lines = [];
    let current = "";
    for (const word of words) {
      if (!current) {
        current = word;
      } else if ((current + " " + word).length <= maxChars) {
        current += " " + word;
      } else {
        lines.push(current);
        current = word;
        if (lines.length === 1) break;
      }
    }
    if (current && lines.length < 2) lines.push(current);
    return lines.map((l) => (l.length > maxChars + 2 ? l.slice(0, maxChars + 1) + "…" : l));
  }

  function drawRadialGraph(data) {
    const wrap = $("graph-svg-wrap");
    const nbrs = (data.top_neighbors || []).slice(0, 8);
    const w = 540, h = 385, cx = w / 2, cy = h / 2, r = 114;
    const maxW = Math.max(...nbrs.map((n) => n.weight), 1);
    const lines = [];
    const nodes = [];

    nbrs.forEach((n, idx) => {
      const angle = (2 * Math.PI * idx) / Math.max(nbrs.length, 1) - Math.PI / 2;
      const cosA = Math.cos(angle);
      const sinA = Math.sin(angle);
      const nx = cx + r * cosA;
      const ny = cy + r * sinA;
      const strokeW = 1.6 + 4.2 * (n.weight / maxW);
      lines.push(`<line x1="${cx}" y1="${cy}" x2="${nx.toFixed(1)}" y2="${ny.toFixed(1)}" stroke="#0284c7" stroke-opacity="0.45" stroke-width="${strokeW.toFixed(1)}" />`);

      const mx = cx + r * 0.64 * cosA;
      const my = cy + r * 0.64 * sinA;
      const wLabel = fmtNum(n.weight);
      const pillW = Math.max(32, wLabel.length * 6.5 + 10);
      lines.push(`<rect x="${(mx - pillW / 2).toFixed(1)}" y="${(my - 8).toFixed(1)}" width="${pillW.toFixed(1)}" height="16" rx="4" fill="#f0f9ff" stroke="#bae6fd" stroke-width="1" />`);
      lines.push(`<text x="${mx.toFixed(1)}" y="${(my + 3.5).toFixed(1)}" fill="#0369a1" font-size="9.5" font-weight="700" text-anchor="middle">${wLabel}</text>`);

      const labelLines = wrapLabel(n.product_name, 15);
      let labelX = nx;
      let anchor = "middle";
      let baseY = sinA < -0.35 ? ny - 26 - (labelLines.length - 1) * 12 : ny + 32;
      if (Math.abs(cosA) > 0.65) {
        anchor = cosA > 0 ? "start" : "end";
        labelX = nx + (cosA > 0 ? 25 : -25);
        baseY = ny - (labelLines.length > 1 ? 3 : -3);
      }
      const tspans = labelLines.map((ln, li) =>
        `<tspan x="${labelX.toFixed(1)}" dy="${li === 0 ? 0 : 12}">${esc(ln)}</tspan>`
      ).join("");

      nodes.push(`
        <g class="graph-node" data-pid="${n.product_id}" style="cursor:pointer">
          <circle cx="${nx.toFixed(1)}" cy="${ny.toFixed(1)}" r="19" fill="#ffffff" stroke="#0d9488" stroke-width="2.2" />
          <text x="${nx.toFixed(1)}" y="${(ny + 3.5).toFixed(1)}" fill="#0f172a" font-size="9" font-weight="700" text-anchor="middle">#${n.product_id}</text>
          <text x="${labelX.toFixed(1)}" y="${baseY.toFixed(1)}" fill="#1e293b" font-size="10.5" font-weight="700" text-anchor="${anchor}">${tspans}</text>
          <title>${esc(n.product_name)} (${fmtNum(n.weight)} shared baskets) — click to pivot</title>
        </g>`);
    });

    const centerTitle = data.product_name.length > 22 ? data.product_name.slice(0, 21) + "…" : data.product_name;
    const centerPillW = Math.min(176, Math.max(58, centerTitle.length * 6.8 + 16));
    wrap.innerHTML = `
      <svg viewBox="0 0 ${w} ${h}" width="100%" height="${h}" role="img" aria-label="Co-purchase graph neighborhood for ${esc(data.product_name)}">
        ${lines.join("")}
        ${nodes.join("")}
        <circle cx="${cx}" cy="${cy}" r="25" fill="#0369a1" stroke="#0f172a" stroke-width="2" />
        <text x="${cx}" y="${cy + 3.5}" fill="#ffffff" font-size="10" font-weight="700" text-anchor="middle">#${data.product_id}</text>
        <rect x="${(cx - centerPillW / 2).toFixed(1)}" y="${cy + 27}" width="${centerPillW.toFixed(1)}" height="18" rx="4" fill="#e0f2fe" stroke="#7dd3fc" stroke-width="1" />
        <text x="${cx}" y="${cy + 40}" fill="#0369a1" font-size="11" font-weight="700" text-anchor="middle">${esc(centerTitle)}</text>
      </svg>`;
    wrap.querySelectorAll(".graph-node").forEach((node) => {
      node.addEventListener("click", () => loadGraphNeighbors(Number(node.dataset.pid)));
    });
  }

  async function runServingProbe() {
    if (state.probeInFlight) return;
    const btn = $("btn-serving-probe");
    const box = $("serving-probe-box");
    state.probeInFlight = true;
    if (btn) { btn.disabled = true; btn.textContent = "Probing 30 requests…"; }
    box.classList.remove("hidden");
    box.innerHTML = `<span class="muted">Running 30 concurrent live hybrid requests (4 threads) + MongoDB <code>.explain("executionStats")</code>…</span>`;
    try {
      const ns = $("stream-namespace")?.value || state.catalog?.trend_namespaces?.[0];
      const qs = ns ? `?source_namespace=${encodeURIComponent(ns)}` : "";
      const data = await apiRequest(`/api/v1/serving/probe${qs}`, { method: "POST" }, 25000);
      const allIxscan = (data.explain_plans || []).length > 0 && data.explain_plans.every((p) => p.winning_stage === "IXSCAN");
      const planRows = (data.explain_plans || []).map((p) => {
        const stageTag = p.winning_stage === "IXSCAN"
          ? `<span class="tag-pill tag-parity">IXSCAN</span>`
          : `<span class="tag-pill tag-drop">${esc(p.winning_stage)}</span>`;
        return `<tr>
          <td><code>${esc(p.collection)}</code></td>
          <td>${stageTag}</td>
          <td><code>${esc(p.index_name || "none")}</code></td>
          <td>${fmtNum(p.keys_examined)} / ${fmtNum(p.docs_examined)}</td>
          <td>${fmtNum(p.returned_docs)}</td>
          <td>${fmtNum(p.execution_time_ms)} ms</td>
        </tr>`;
      }).join("");
      box.innerHTML = `
        <div class="verdict-grid">
          <div class="verdict-card ok"><span>Concurrent Throughput (${data.concurrency} threads)</span><strong>${fmtNum(data.throughput_rps, 1)} req/s (${data.total_requests} reqs)</strong></div>
          <div class="verdict-card ok"><span>API Latency (p50 / p95 / max)</span><strong>${data.p50_ms} / ${data.p95_ms} / ${data.max_ms} ms</strong></div>
          <div class="verdict-card ${allIxscan ? "ok" : "warn"}"><span>MongoDB Explain Plan</span><strong>${allIxscan ? "Verified IXSCAN (0 COLLSCAN)" : "Check scan stage below"}</strong></div>
          <div class="verdict-card"><span>Workload Mix</span><strong>${fmtNum(data.warm_count)} warm · ${fmtNum(data.cold_count)} unseen cold</strong></div>
        </div>
        <div class="table-wrap"><table class="num-table">
          <thead><tr><th>Collection</th><th>Winning Stage</th><th>Index Used</th><th>Keys / Docs Examined</th><th>Returned</th><th>Mongo Exec</th></tr></thead>
          <tbody>${planRows}</tbody>
        </table></div>`;
    } catch (err) {
      box.innerHTML = `<span class="muted">Serving probe failed: ${esc(err.message)}</span>`;
    } finally {
      state.probeInFlight = false;
      if (btn) { btn.disabled = false; btn.textContent = "Run 30-req IXSCAN probe"; }
    }
  }

  async function triggerProductPurchase(productId, productName) {
    if (state.rushInFlight || !state.catalog?.kafka_trigger_enabled) return;
    const settings = state.catalog.demo.serving;
    const status = $("rush-countdown-bar");
    const comparison = $("freshness-comparison");
    state.rushInFlight = true;
    state.rushObserved = false;
    state.rushTargetPid = productId;
    const controls = [...document.querySelectorAll("#tab-serving input, #tab-serving select, #tab-serving button")];
    controls.forEach((el) => { el.disabled = true; });
    try {
      const before = await serveHybridUser();
      if (!before || $("serve-mode").value !== "hybrid") {
        status.textContent = "Select hybrid serving and load a user before sending demand.";
        return;
      }
      const beforeRank = before.items.find((item) => item.product_id === productId)?.rank;
      const describe = (data) => `<strong>${esc(data.model_version || "No batch model")}</strong><span>Graph: ${esc(data.graph_version || "none")}</span><span>Trend window: ${data.trend_window_end ? esc(new Date(data.trend_window_end).toLocaleTimeString()) : "unavailable"}</span><span>Target rank: ${fmtNum(data.items.find((item) => item.product_id === productId)?.rank)}</span>`;
      comparison.innerHTML = `<div class="comparison-card"><span class="eyebrow">Before</span>${describe(before)}</div><div class="comparison-card"><span class="eyebrow">After</span><strong>Waiting for a newer trend window</strong></div>`;
      const receipt = await apiRequest("/api/v1/stream/trigger", {
        method: "POST", headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ scenario: "peak_hour_rush", count: settings.rush_events, focus_product_id: productId }),
      });
      const started = Date.now();
      const deadline = started + settings.observation_seconds * 1000;
      let after = null;
      while (Date.now() < deadline) {
        status.textContent = `${fmtNum(receipt.events_sent)} events acknowledged for ${productName}. Waiting for event-time progress (${Math.round((Date.now() - started) / 1000)}s).`;
        await new Promise((resolve) => setTimeout(resolve, settings.poll_interval_seconds * 1000));
        after = await serveHybridUser(before.user_id, before.source_namespace);
        const newer = after?.trend_window_end && (!before.trend_window_end || Date.parse(after.trend_window_end) > Date.parse(before.trend_window_end));
        const target = after?.items.find((item) => item.product_id === productId);
        if (newer && target?.from_trend) {
          const sameModel = before.model_version === after.model_version;
          const sameGraph = before.graph_version === after.graph_version;
          const elapsed = ((Date.now() - started) / 1000).toFixed(1);
          state.rushObserved = true;
          $("lambda-stream").textContent = `${elapsed} s`;
          $("lambda-stream-note").textContent = "Observed Kafka ACK → newer finalized trend view for this demand burst.";
          const movement = beforeRank != null ? `Rank #${beforeRank} → #${target.rank}.` : `Target is now #${target.rank}.`;
          comparison.innerHTML = `<div class="comparison-card"><span class="eyebrow">Before</span>${describe(before)}</div><div class="comparison-card verdict-card ${sameModel && sameGraph ? "ok" : "warn"}"><span class="eyebrow">After · observed</span>${describe(after)}</div>`;
          status.textContent = `New trend view observed after ${elapsed}s. ${movement} Batch model ${sameModel ? "unchanged" : "changed"}; graph ${sameGraph ? "unchanged" : "changed"}. Personal learning remains offline.`;
          return;
        }
      }
      comparison.innerHTML = `<div class="comparison-card"><span class="eyebrow">Before</span>${describe(before)}</div><div class="comparison-card"><span class="eyebrow">Latest observation</span>${after ? describe(after) : "Unavailable"}</div>`;
      status.textContent = `Update not observed within ${settings.observation_seconds}s. Kafka acknowledgement does not prove a finalized window. Check streaming progress; event time must advance.`;
    } catch (err) {
      status.textContent = `Freshness check failed: ${err.message}`;
    } finally {
      state.rushInFlight = false;
      controls.forEach((el) => { el.disabled = false; });
      $("serve-weights").disabled = $("serve-mode").value === "batch_only";
    }
  }

  async function serveHybridUser(explicitUid = null, sourceNamespace = null) {
    const uid = Number(explicitUid || state.activeUserId || $("shopper-select").value);
    const mode = $("serve-mode")?.value || "hybrid";
    const weightSel = $("serve-weights");
    if (weightSel) weightSel.disabled = state.rushInFlight || mode === "batch_only";
    if (!Number.isSafeInteger(uid) || uid <= 0) return null;
    const requestId = ++state.hybridRequestId;
    state.hybridInFlight = true;
    const ns = sourceNamespace || $("stream-namespace").value || state.catalog?.trend_namespaces?.[0];
    const list = $("hybrid-recs-list");
    const [alphaVal, betaVal, gammaVal] = (weightSel?.value || "0.5,0.2,0.3").split(",");
    const weightQuery = mode === "hybrid"
      ? `&alpha=${encodeURIComponent(alphaVal)}&beta=${encodeURIComponent(betaVal)}&gamma=${encodeURIComponent(gammaVal)}`
      : "";
    try {
      const data = await apiGet(`/api/v1/hybrid/serve/${uid}?source_namespace=${encodeURIComponent(ns)}&mode=${encodeURIComponent(mode)}${weightQuery}`);
      const baselineKey = `${uid}:${data.model_version}:${data.graph_version}`;
      if (mode === "batch_only") {
        state.batchBaseline[baselineKey] = Object.fromEntries(data.items.map((it) => [it.product_id, it.rank]));
      } else if (data.mode !== "cold_user_trend_only" && !state.batchBaseline[baselineKey]) {
        const base = await apiGet(`/api/v1/hybrid/serve/${uid}?source_namespace=${encodeURIComponent(ns)}&mode=batch_only`);
        if (base.model_version !== data.model_version || base.graph_version !== data.graph_version) {
          throw new Error("Published sources changed during comparison; reload the user");
        }
        state.batchBaseline[baselineKey] = Object.fromEntries(base.items.map((it) => [it.product_id, it.rank]));
      }
      if (requestId !== state.hybridRequestId) return null;
      state.activeUserId = uid;
      $("shopper-id-input").value = String(uid);
      const selector = $("shopper-select");
      selector.querySelectorAll('[data-custom="1"]').forEach((option) => option.remove());
      if (![...selector.options].some((option) => option.value === String(uid))) {
        const option = new Option(`User #${uid} (${data.mode === "cold_user_trend_only" ? "unseen" : "lookup"})`, String(uid));
        option.dataset.custom = "1";
        selector.add(option);
      }
      selector.value = String(uid);
      $("lambda-serve").textContent = `${Number(data.query_latency_ms).toFixed(1)} ms`;
      if (!state.rushObserved) {
        $("lambda-stream").textContent = data.trend_window_end
          ? new Date(data.trend_window_end).toLocaleTimeString() : "No finalized view";
      }
      const baselineRanks = state.batchBaseline[baselineKey] || {};

      const tPill = $("hybrid-trend-pill");
      if (tPill) {
        tPill.textContent = mode === "batch_only"
          ? "Mode: Batch + Graph Only"
          : (data.mode === "cold_user_trend_only"
            ? `Unseen user · trend only (${new Date(data.trend_window_end).toLocaleTimeString()})`
            : (data.trend_available ? `Trend window (${new Date(data.trend_window_end).toLocaleTimeString()})` : "Trend unavailable"));
      }

      const liftedCount = mode === "hybrid"
        ? data.items.filter((it) => baselineRanks[it.product_id] != null && baselineRanks[it.product_id] > it.rank).length : 0;
      const newFromKafkaCount = mode === "hybrid"
        ? data.items.filter((it) => !it.from_model && it.from_trend).length : 0;
      const liftSummary = mode === "hybrid" && data.trend_available
        ? ` · vs batch-only: <strong>${liftedCount} promoted</strong>, <strong>${newFromKafkaCount} trend-only</strong>` : "";

      const w = data.weights || {};
      const aW = Number(w.model ?? 0);
      const bW = Number(w.graph ?? 0);
      const gW = Number(w.trend ?? 0);
      const verText = `Model: <code>${esc(data.model_version || "none")}</code> · Graph: <code>${esc(data.graph_version || "none")}</code> · Window: <code>${data.trend_window_end ? esc(new Date(data.trend_window_end).toLocaleTimeString()) : "none"}</code>`;
      $("serving-speed-strip").innerHTML = `
        <span><span class="metric-hi">Source reads + ranking: ${data.query_latency_ms} ms</span> · User #${uid} (${esc(data.mode)}) · Weights (α=${aW.toFixed(2)}, β=${bW.toFixed(2)}, γ=${gW.toFixed(2)})${liftSummary}</span>
        <span class="small-note" style="margin:0;">${verText}</span>`;

      const rushSel = $("rush-product-select");
      if (rushSel && data.items.length) {
        const prevChoice = Number(rushSel.value);
        rushSel.innerHTML = data.items.map((it) => `<option value="${it.product_id}">#${it.rank} · ${esc(it.product_name)} (#${it.product_id})</option>`).join("");
        const defaultIdx = Math.min(data.items.length - 1, 11);
        const keepPrev = data.items.some((it) => it.product_id === prevChoice);
        rushSel.value = String(keepPrev ? prevChoice : data.items[defaultIdx].product_id);
      }

      const maxScore = Math.max(0, ...data.items.map((item) => Number(item.final_score)));
      list.innerHTML = "";
      data.items.forEach((item, idx) => {
        const baseRank = baselineRanks[item.product_id];
        const delta = mode === "hybrid" && baseRank != null ? baseRank - item.rank : 0;
        const deltaBadge = mode === "hybrid" && !item.from_model && item.from_trend
          ? `<span class="tag-pill tag-new">NEW FROM STREAM</span>`
          : (delta > 0
            ? `<span class="tag-pill tag-climb">&#x25B2; +${delta}</span>`
            : (delta < 0 ? `<span class="tag-pill tag-drop">&#x25BC; ${delta}</span>` : ""));

        const cAlpha = aW * Number(item.normalized_model_score || 0);
        const cBeta = bW * Number(item.pagerank_norm || 0);
        const cGamma = gW * Number(item.trend_score || 0);
        const totC = Math.max(0.0001, cAlpha + cBeta + cGamma);
        const pA = (cAlpha / totC) * 100;
        const pB = (cBeta / totC) * 100;
        const pG = (cGamma / totC) * 100;

        const card = document.createElement("div");
        card.className = "rec-item"
          + (item.product_id === state.activeProductId ? " active" : "")
          + (item.product_id === state.rushTargetPid ? " target-highlight" : "");
        card.dataset.pid = String(item.product_id);
        card.dataset.rank = String(item.rank);
        card.innerHTML = `
          <div class="rec-top">
            <span class="rec-title">#${item.rank} · ${esc(item.product_name)}</span>
            <span class="rec-badges">
              ${deltaBadge}
              ${item.from_model ? `<span class="tag-pill">BATCH</span>` : ""}
              ${item.from_trend && item.from_model ? `<span class="tag-pill tag-spike">LIVE TREND</span>` : ""}
            </span>
          </div>
          <div class="score-stack" title="α Model ${cAlpha.toFixed(3)} · β Graph ${cBeta.toFixed(3)} · γ Trend ${cGamma.toFixed(3)}">
            <div class="score-stack-fill" style="width:${maxScore > 0 ? (Number(item.final_score) / maxScore * 100).toFixed(2) : 0}%">
              <span class="seg-alpha" style="width:${pA.toFixed(1)}%"></span>
              <span class="seg-beta" style="width:${pB.toFixed(1)}%"></span>
              <span class="seg-gamma" style="width:${pG.toFixed(1)}%"></span>
            </div>
          </div>
          <div class="muted small-note" style="margin:0">Score <strong>${item.final_score.toFixed(3)}</strong> · α Model ${cAlpha.toFixed(3)} · β Graph ${cBeta.toFixed(3)} · γ Trend ${cGamma.toFixed(3)}${item.department ? ` · ${esc(item.department)}` : ""}</div>`;
        card.addEventListener("click", () => loadGraphNeighbors(item.product_id, item.product_name));
        list.appendChild(card);
        if (idx === 0 && !state.activeProductId) loadGraphNeighbors(item.product_id, item.product_name);
      });
      return data;
    } catch (err) {
      if (requestId === state.hybridRequestId) {
        list.innerHTML = `<p class="muted">User #${esc(uid)}: ${esc(err.message)}</p>`;
        $("shopper-id-input").value = String(state.activeUserId || "");
      }
      return null;
    } finally {
      if (requestId === state.hybridRequestId) state.hybridInFlight = false;
    }
  }

  function pickRandomShopper() {
    const sel = $("shopper-select");
    const choices = [...sel.options].filter((option) => !option.dataset.custom && Number(option.value) !== state.activeUserId);
    if (!choices.length) return;
    state.activeProductId = null;
    serveHybridUser(Number(choices[Math.floor(Math.random() * choices.length)].value));
  }

  /* ---------------- CLUSTER STATUS & CONTROL PLANE ---------------- */

  function updateClusterBadge(cl) {
    const sp = cl?.spark || {};
    $("cluster-pill").textContent = sp.available
      ? `Workers: ${sp.alive_workers} (${sp.cores_used}/${sp.cores_total}c · ${(sp.memory_mib / 1024).toFixed(1)} GiB)`
      : "Workers: Offline";
  }

  function renderControlPlane(cl) {
    const cp = cl?.control_plane || null;
    if (!cp) {
      if ($("control-plane-box")) $("control-plane-box").innerHTML = `<span class="muted">Control plane unavailable.</span>`;
      return;
    }
    const budget = cp.resource_budget || {};
    const active = cp.active_exclusive_action;
    const activeLabel = active && cp.actions?.[active] ? cp.actions[active].label : "idle";
    if ($("ops-mode-pill")) {
      $("ops-mode-pill").textContent = `Owner: ${activeLabel}`;
      $("ops-mode-pill").className = `pill ${active ? "pill-warn" : "pill-muted"}`;
    }
    const rows = Object.values(cp.actions || {}).map((a) => {
      const stateCls = a.state === "ready" ? "pill-ok" : (a.state === "blocked" ? "pill-bad" : "pill-muted");
      const why = a.reason || (a.class === "stream_mutation" ? "Serialized stream input mutation." : "Serialized Spark cluster operation.");
      return `<tr><td>${esc(a.label)}</td><td>${a.class === "stream_mutation" ? "Stream inputs" : "Spark resources"}</td><td><span class="pill ${stateCls}">${esc(a.state)}</span></td><td class="muted">${esc(why)}</td></tr>`;
    }).join("");
    const sp = cl?.spark || {};
    const workers = (sp.workers || []).map((w) => `<li><code>${esc(w.host || w.id || "?")}</code> — ${fmtNum(w.cores_used || 0)}/${fmtNum(w.cores || 0)} cores</li>`).join("");
    const apps = (sp.active_apps || []).map((a) => `${esc(a.name || a.id)} [${esc(a.state || "?")}, ${fmtNum(a.cores || 0)}c]`).join("<br/>") || `<span class="muted">No active Spark apps.</span>`;
    if ($("control-plane-box")) {
      $("control-plane-box").innerHTML = `
        <div class="ops-summary">
          <span><strong>Cluster:</strong> ${fmtNum(budget.total_cluster_cores)} cores (${fmtNum(budget.streaming_reserved_cores)} streaming / ${fmtNum(budget.adhoc_job_cores)} ad-hoc)</span>
          <span><strong>Workers:</strong> ${fmtNum(sp.alive_workers || 0)} alive · ${fmtNum(sp.cores_used || 0)}/${fmtNum(sp.cores_total || 0)} cores used</span>
          <span><strong>Exclusive owner:</strong> ${esc(activeLabel)}</span>
        </div>
        <p class="muted small-note">${esc(cp.note || "")}</p>
        <div class="table-wrap" style="margin-top:0.5rem;"><table><thead><tr><th>Action</th><th>Class</th><th>Admission</th><th>Why</th></tr></thead><tbody>${rows}</tbody></table></div>
        <div class="two-col" style="margin-top:0.65rem;margin-bottom:0;">
          <div><div class="subhead">Active Spark apps</div><div class="small-note">${apps}</div></div>
          <div><div class="subhead">Workers &amp; capacity</div><ul class="small-note" style="margin:0.2rem 0 0 1rem;">${workers || "<li class='muted'>No workers reported.</li>"}</ul></div>
        </div>`;
    }
  }

  async function refreshClusterStatus() {
    if (state.clusterInFlight) return;
    state.clusterInFlight = true;
    try {
      const ns = $("stream-namespace")?.value || "instacart-live";
      const [cl, sm] = await Promise.all([
        apiGet("/api/v1/cluster/status"),
        apiGet(`/api/v1/streaming/metrics?source_namespace=${encodeURIComponent(ns)}`).catch(() => null),
      ]);
      state.cluster = cl;
      updateClusterBadge(cl);
      renderControlPlane(cl);
      const sp = cl.spark || {};
      const kf = cl.kafka || {};
      const mg = cl.mongo || {};
      const stm = sm?.metrics || {};
      if ($("kafka-lag-strip") && kf.available) {
        $("kafka-lag-strip").innerHTML = `Topic <strong>${esc(kf.topic)}</strong> · <strong>${kf.partitions}</strong> partitions · End offsets: <code>${esc(JSON.stringify(kf.end_offsets))}</code> · Consumer lag: <strong>${fmtNum(kf.total_lag)}</strong>`;
      }

      if ($("cluster-spark-box")) {
        $("cluster-spark-box").innerHTML = sp.available
          ? `<p style="margin-top:0"><strong>Workers (${sp.workers.length}):</strong> ${sp.cores_used}/${sp.cores_total} cores allocated (${sp.cores_total - sp.cores_used} free)</p>
             <table><thead><tr><th>Worker</th><th>Cores</th><th>Memory</th></tr></thead>
               <tbody>${sp.workers.map((w) => `<tr><td>${esc(w.host)}</td><td>${w.cores_used}/${w.cores}</td><td>${w.memory_used_mib}/${w.memory_mib} MiB</td></tr>`).join("")}</tbody>
             </table>
             <p class="subhead">Active Spark Applications (${sp.active_apps.length})</p>
             <table><thead><tr><th>App Name</th><th>Cores</th><th>Executor RAM</th><th>State</th></tr></thead>
               <tbody>${sp.active_apps.map((a) => `<tr><td>${esc(a.name)}</td><td>${a.cores}</td><td>${a.memory_per_executor_mib} MiB</td><td><strong>${esc(a.state)}</strong></td></tr>`).join("") || "<tr><td colspan='4'>None active</td></tr>"}</tbody>
             </table>`
          : `<p class="muted">Spark Master JSON not reachable from API host.</p>`;
      }

      if ($("cluster-kafka-box")) {
        const counts = Object.entries(mg.counts || {});
        const ready = mg.readiness || {};
        const cpInfo = stm.query_id
          ? `<code>${esc(stm.query_id.slice(0, 12))}…</code> · ${fmtNum(stm.state_rows_total)} state rows (${fmtBytes(stm.state_memory_bytes)})`
          : "Query telemetry unavailable";
        $("cluster-kafka-box").innerHTML = `
          <p style="margin-top:0"><strong>Kafka Offsets:</strong> <code>${esc(JSON.stringify(kf.end_offsets || {}))}</code> · <strong>Lag:</strong> <code>${esc(JSON.stringify(kf.lag_by_partition || {}))}</code></p>
          <p><strong>Stream query:</strong> ${cpInfo}</p>
          <p><strong>Active Live Run:</strong> <code>${esc(ready.run_id || "—")}</code> · model <code>${esc(ready.model_version || "—")}</code> · graph <code>${esc(ready.graph_version || "—")}</code></p>
          <table><thead><tr><th>MongoDB Collection</th><th>Live Docs</th><th>Indexes</th></tr></thead>
            <tbody>${counts.map(([c, n]) => `<tr><td>${esc(c)}</td><td><strong>${fmtNum(n)}</strong></td><td>${(mg.indexes?.[c] || []).length}</td></tr>`).join("")}</tbody>
          </table>`;
      }
    } catch (err) {
      if ($("cluster-spark-box")) $("cluster-spark-box").innerHTML = `<p class="muted">Cluster query error: ${esc(err.message)}</p>`;
    } finally {
      state.clusterInFlight = false;
    }
  }

  /* ---------------- INIT ---------------- */

  async function init() {
    renderTabs();

    $("btn-cluster-drawer")?.addEventListener("click", () => {
      const drawer = $("cluster-drawer");
      const btn = $("btn-cluster-drawer");
      const open = drawer.classList.toggle("hidden") === false;
      btn.setAttribute("aria-expanded", String(open));
      btn.textContent = open ? "Cluster ▴" : "Cluster ▾";
    });
    $("btn-control-refresh")?.addEventListener("click", refreshClusterStatus);
    $("btn-live-bench")?.addEventListener("click", triggerEngineBenchmark);
    $("btn-checkpoint-recovery")?.addEventListener("click", triggerCheckpointRecovery);
    $("btn-stress-wave")?.addEventListener("click", triggerStressWave);
    $("btn-stream-refresh")?.addEventListener("click", () => {
      refreshStreaming();
      refreshDlqInspector();
    });
    $("btn-cluster-refresh")?.addEventListener("click", () => {
      refreshClusterStatus();
      refreshDlqInspector();
      refreshLakehouseStatus();
    });
    $("btn-dlq-refresh")?.addEventListener("click", refreshDlqInspector);
    $("btn-lakehouse-refresh")?.addEventListener("click", () => {
      refreshLakehouseStatus();
      refreshHdfsFailover();
    });
    $("btn-lakehouse-maintain")?.addEventListener("click", triggerLakehouseMaintain);
    $("btn-hdfs-failover")?.addEventListener("click", triggerHdfsFailover);
    $("btn-serving-probe")?.addEventListener("click", runServingProbe);
    $("btn-random-user")?.addEventListener("click", pickRandomShopper);
    $("btn-cold-user")?.addEventListener("click", () => {
      state.activeProductId = null;
      state.activeProductName = null;
      if ($("serve-mode")) $("serve-mode").value = "hybrid";
      serveHybridUser(999999999);
    });
    $("btn-target-rush")?.addEventListener("click", () => {
      const sel = $("rush-product-select");
      const pid = Number(sel?.value);
      if (!pid) return;
      const label = sel.options[sel.selectedIndex]?.textContent || `Product #${pid}`;
      triggerProductPurchase(pid, label);
    });
    $("btn-lookup-user")?.addEventListener("click", () => {
      const raw = Number($("shopper-id-input")?.value);
      if (raw > 0) {
        state.activeProductId = null;
        state.activeProductName = null;
        serveHybridUser(raw);
      }
    });
    $("shopper-id-input")?.addEventListener("keydown", (ev) => {
      if (ev.key === "Enter") $("btn-lookup-user")?.click();
    });
    $("shopper-select")?.addEventListener("change", () => {
      state.activeProductId = null;
      state.activeProductName = null;
      serveHybridUser(Number($("shopper-select").value));
    });
    $("serve-mode")?.addEventListener("change", () => serveHybridUser(Number($("shopper-id-input")?.value) || null));
    $("serve-weights")?.addEventListener("change", () => serveHybridUser(Number($("shopper-id-input")?.value) || null));

    document.querySelectorAll(".stream-trigger").forEach((btn) => {
      btn.addEventListener("click", () => dispatchStreamScenario(btn.dataset.scenario, Number(btn.dataset.count) || 600));
    });

    state.streamTimer = setInterval(() => {
      if ($("tab-streaming").classList.contains("active") && $("stream-autopoll").checked) {
        refreshStreaming();
        refreshDlqInspector();
      }
    }, 5000);

    try {
      const h = await apiGet("/health");
      $("health-pill").textContent = h.status === "ok" ? "API Online" : "API Degraded";
      $("health-pill").className = "pill pill-ok";
    } catch {
      $("health-pill").textContent = "API Offline";
      $("health-pill").className = "pill pill-bad";
    }

    try {
      const [cat, bench, alsEval] = await Promise.all([
        apiGet("/api/v1/control-room/catalog"),
        apiGet("/api/v1/control-room/benchmarks"),
        apiGet("/api/v1/evaluation/als").catch(() => null),
      ]);
      state.catalog = cat;
      $("btn-target-rush").textContent = `Send ${fmtNum(cat.demo.serving.rush_events)} events`;
      $("btn-target-rush").disabled = !cat.kafka_trigger_enabled;
      $("btn-stress-wave").textContent = `Stress · ${fmtNum(cat.demo.stress.target_events)} @ ${fmtNum(cat.demo.stress.rate_ev_s)}/s`;
      state.benchmarks = bench;
      state.alsEval = alsEval;

      $("model-pill").textContent = cat.active_graph_version ? `Graph: ${cat.active_graph_version}` : "Graph: —";
      if (cat.spark_master_ui_url && /^https?:\/\/(localhost|127\.0\.0\.1)(:\d+)?(\/|$)/i.test(cat.spark_master_ui_url) && $("spark-ui-link")) {
        $("spark-ui-link").href = cat.spark_master_ui_url;
        $("spark-ui-link").classList.remove("hidden");
      }

      const nsSel = $("stream-namespace");
      nsSel.innerHTML = (cat.trend_namespaces || []).map((n) => `<option value="${esc(n)}">${esc(n)}</option>`).join("");

      const uSel = $("shopper-select");
      const users = cat.sample_user_ids || [];
      if ($("shopper-cohort-label") && cat.total_indexed_users > 0) {
        $("shopper-cohort-label").textContent = `Published users (${fmtNum(users.length)} of ${fmtNum(cat.total_indexed_users)})`;
      }
      uSel.innerHTML = users.map((u) => `<option value="${u}">Shopper #${u}</option>`).join("");
      if (users.length) {
        state.activeUserId = users[0];
        $("shopper-id-input").value = String(users[0]);
      }

      renderTab1();
      renderGraphScaleBanner();
      await Promise.all([
        refreshEngineBenchmark(),
        refreshCheckpointRecovery(),
        refreshStressWave(),
        refreshStreaming(),
        refreshClusterStatus(),
        refreshDlqInspector(),
        refreshLakehouseStatus(),
        refreshHdfsFailover(),
      ]);
      if (users.length) await serveHybridUser(users[0]);
    } catch (err) {
      $("health-pill").textContent = "Bootstrap Error";
      $("health-pill").className = "pill pill-bad";
      $("pandas-vs-spark-box").innerHTML = `<p class="muted">Bootstrap failed: ${esc(err.message)}</p>`;
    }
  }

  document.addEventListener("DOMContentLoaded", init);
})();
