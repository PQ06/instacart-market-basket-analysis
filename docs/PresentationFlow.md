---
title: "A Lambda Architecture for Trend-Aware Grocery Recommendation"
subtitle: "From next-basket recommendation to bounded Big-Data engineering"
author: "Group 03 · Big Data Storage and Processing (IT4043E) · HUST SOICT"
date: "December 2026"
theme: default
colortheme: default
fontsize: 11pt
classoption:
  - aspectratio=169
  - t
---

## Project overview: trend-aware grocery recommendation

\phase{1 · Project overview}
\begin{center}
\includegraphics[width=.84\linewidth,height=.38\textheight,keepaspectratio]{latex/figures/project-overview.pdf}
\end{center}

- **Predict regular groceries:** Remind returning shoppers of their weekly staples.
- **Suggest new products:** Help shoppers discover relevant new items.
- **React to live surges:** Surface items suddenly trending across the store.
- **Support new shoppers:** Serve useful top-20 lists even with zero history.

::: notes
Our project builds an online grocery recommendation system on the real Instacart dataset of 33.82 million purchases across 206,000 shoppers and 49,700 products. Shoppers buy repeat staples about 59 percent of the time and new items 41 percent of the time. Our system aims to deliver four simple product features: predicting weekly staples, suggesting new items, reacting to live store-wide demand surges within minutes, and serving useful top-20 lists to brand-new shoppers.
:::


## Problem characteristic: two time scales in one cart

\phase{2 · Problem \& data characteristics}
\begin{center}
\diagram{two-clocks}
\end{center}

- **Returning shoppers:** Weekly grocery habits shift slowly across months of past orders.
- **Live store surges:** Sudden demand spikes appear within minutes and matter to both returning and new shoppers.
- **System goal:** Combine both signals in one top-20 list without retraining batch models every minute.

::: notes
A regular shopper buys milk every week, while on a hot afternoon bottled water suddenly surges across the store. Those two signals run on completely different clocks: weekly history describes one household over months, while a sudden surge describes the whole store over minutes. Our goal is to serve both in one top-20 recommendation list, even for a brand-new shopper with zero history.
:::


## Data skew: 59% reorders & 81% head volume

\phase{2 · Problem \& data characteristics}
\begin{center}
\includegraphics[width=.84\linewidth,height=.44\textheight,keepaspectratio]{latex/figures/product-concentration.pdf}
\end{center}

- **Dataset scale:** **33.82M** purchase lines across **206,209** households and **49,688** distinct products.
- **Strong repeat & head skew:** **58.97%** of purchases are reorders, and the top **10%** of items drive **81.4%** of volume.
- **Multi-signal requirement:** Personal history predicts staples well, while ALS, graphs, and live trends cover discovery and new shoppers.

::: notes
Looking closely at the dataset explains the workload shape. Nearly 59 percent of purchases are repeat staples, so personal history is strong, yet it can never recommend a new product. Meanwhile, just 10 percent of products account for 81.4 percent of total volume. Supporting repeat habits, product discovery, and live store surges requires three separate workloads: historical aggregations, iterative collaborative and graph models, and real-time streaming.
:::


## Hidden quadratic skew: large baskets dominate pairs

\phase{2 · Problem \& data characteristics}
\begin{center}
\includegraphics[width=.86\linewidth,height=.46\textheight,keepaspectratio]{latex/figures/basket-expansion.pdf}
\end{center}

- **Large baskets explode pair counts:** Just **9.4%** of baskets (>20 items) produce **47.7%** of all **238.43M** co-purchase pairs.
- **All-pairs scoring is infeasible:** Scoring every household against every product creates **10.25B** pairs (>800 GB for 10 features).
- **Compute cost vs.\ row count:** Raw input size hides quadratic pair growth; expansion must be capped before model training.

::: notes
Row count alone is misleading in grocery analytics. A basket of m products creates m times (m minus 1) over 2 co-purchase pairs. Across 3.21 million prior baskets, the largest 9.4 percent of orders generate nearly half of all 238.43 million raw pairs, causing heavy shuffle skew. Scoring all 206,209 users against all 49,688 products would produce 10.25 billion rows. That physical reality drives every architecture choice that follows.
:::


## Technical overview: two core subsystems

\phase{3 · System architecture \& overview}
\begin{center}
\diagram{architecture}
\end{center}

- **System 1 · Storage, Lakehouse & Stream:** Lambda stack with **HDFS + Parquet + Iceberg 1.12**, **Kafka + RocksDB**, and **MongoDB**.
- **System 2 · User-Behavior Prediction:** Offline two-stage recommender (**ALS + GraphFrames + ranker**) and online hybrid blending.
- **15 GiB zero-swap host:** Lambda separates 10-pass batch snapshots from bounded streaming state inside **8.875 GiB** nominal caps.

::: notes
At a high level, our architecture splits cleanly into two subsystems under a Lambda design. System 1 is our Big-Data storage, lakehouse, and streaming platform: HDFS, Parquet, and Apache Iceberg manage versioned batch data; Kafka, Spark Streaming, and RocksDB process live surges; and MongoDB serves indexed snapshots. System 2 is the user-behavior prediction engine running on top of that platform. We present System 1 in depth first, then summarize System 2 concisely.
:::


## Problem-to-control mapping across both subsystems

\phase{3 · System architecture \& overview}
\begingroup\footnotesize
\renewcommand{\arraystretch}{1.18}
\begin{center}
\begin{tabular}{@{}>{\raggedright\arraybackslash}p{0.25\linewidth}>{\raggedright\arraybackslash}p{0.30\linewidth}>{\raggedright\arraybackslash}p{0.39\linewidth}@{}}
\toprule
\textbf{Subsystem \& Stage} & \textbf{Scale \& Real-World Problem} & \textbf{Big-Data Core Control} \\
\midrule
\textbf{S1 · Storage \& history}\newline 33.8M order lines & $\sim$60 open Parquet writers (OOM) \& 142 MB full scans & \textbf{HDFS + Iceberg 1.12:} sorted clustered writes (1/task) \& 108.6$\times$ manifest pruning \\
\textbf{S1 · Feature \& KPI joins}\newline 32.4M fact $\times$ dims & 292 MB fact shuffle \& 433 MB memory/disk spill & \textbf{Spark SQL:} Broadcast-Hash join (7.10$\times$ faster, 6.1 KB shuffle, 0 B spill) \\
\textbf{S1 · Live stream \& cancels}\newline bursts, dups, poison \& late & 3.3$\times$ traffic bursts, JVM state OOM \& stale cancels & \textbf{Kafka + RocksDB + Iceberg:} 3,000/5 s cap, off-heap state, DLQ \& tombstones \\
\textbf{S1 · Serving store}\newline 4.12M recs + live trends & Driver OOM on export, partial reads \& full scans & \textbf{MongoDB:} staged bulk write, atomic rename \& compound \texttt{IXSCAN} \\
\textbf{S2 · Behavior prediction}\newline 10.25B pairs \& 3.2M baskets & 238.4M skewed graph pairs \& leaked JVM RDDs & \textbf{Spark ML / Graph:} cap $\le$90/user, 96 graph partitions \& explicit RDD cleanup \\
\bottomrule
\end{tabular}
\end{center}
\endgroup

::: notes
This table maps every scale problem we encountered on 15 GiB RAM to the exact Big-Data control built for it, grouped by System 1 (storage, query optimization, streaming, and serving store) and System 2 (behavior prediction). Every tool in the stack eliminates one concrete failure mode.
:::


## Lakehouse storage stack: HDFS, Parquet & Apache Iceberg 1.12

\phase{3A · System 1: Storage, query \& stream}
\begingroup\footnotesize
\renewcommand{\arraystretch}{1.28}
\begin{center}
\begin{tabular}{@{}>{\raggedright\arraybackslash}p{0.21\linewidth}>{\raggedright\arraybackslash}p{0.33\linewidth}>{\raggedright\arraybackslash}p{0.39\linewidth}@{}}
\toprule
\textbf{Lakehouse Layer} & \textbf{Role in System 1} & \textbf{Engineering Benefit} \\
\midrule
\textbf{HDFS (\texttt{RF=2})}\newline NameNode + 2 DataNodes & Replicated block filesystem (3 $\times$ 512 MiB; 1 s heartbeats) & Survives a live DataNode kill with byte-identical reads (\texttt{RF=3} in multi-rack prod) \\
\textbf{Apache Parquet}\newline Columnar data files & Typed narrow schemas (int8/16/32, float32) & High columnar compression and column pruning on analytical scans \\
\textbf{Apache Iceberg 1.12}\newline Table format & Avro manifests, snapshots \& \texttt{HadoopCatalog} & File-level min/max pruning, atomic \texttt{MERGE INTO}, time-travel \& compaction \\
\textbf{Apache Spark 3.5.5}\newline Compute engine & Unified batch SQL, MLlib, GraphFrames \& streaming & Reads and writes Iceberg tables in parallel across 2 $\times$ 1,536 MiB executors \\
\bottomrule
\end{tabular}
\end{center}
\endgroup

::: notes
Starting with System 1, our Lakehouse combines four cleanly separated layers. HDFS provides distributed block storage. Parquet stores data in compressed columnar files with narrow numeric types. Apache Iceberg 1.12 sits between Parquet and Spark, adding Avro manifest metadata, atomic snapshot commits, row-level MERGE INTO cancellations, and small-file compaction. Spark executes batch SQL, machine learning, and streaming directly over these Iceberg tables.
:::


## Preventing write OOMs: sorted clustered Iceberg writes

\phase{3A · System 1: Storage, query \& stream}
\begin{center}
\diagram{lakehouse-write}
\end{center}

- **Unsorted fanout failure:** Writing 33.82M daily rows without sorting opened ~60 Parquet buffers per executor, crashing 1,536 MiB heaps.
- **Clustered sorted writes:** Repartitioning and sorting by day bounds each task to **1 open writer**, committing all 7 Iceberg tables in ~3 min.
- **HDFS Parquet lineage cuts:** Materializing wide intermediate stages to HDFS breaks long Spark DAGs without heavy disk-only RDD caching.

::: notes
At 33.82 million rows inside 1,536 MiB executors, default unsorted Iceberg writes opened roughly 60 Parquet buffers simultaneously and triggered immediate heap OOMs. Repartitioning and sorting input rows by day with Iceberg's clustered writer dropped that to exactly one open writer per task, committing all seven tables cleanly in about three minutes. We also materialize wide stage outputs to HDFS Parquet instead of caching wide RDDs.
:::


## Query optimization: Spark SQL joins & Iceberg pruning

\phase{3A · System 1: Storage, query \& stream}
\begin{center}
\diagram{catalyst-plan}
\end{center}

- **Broadcast-Hash join:** Broadcasting small catalog tables removes **292 MB** fact shuffle and **433 MB** spill (**7.10x faster** on 32.43M rows).
- **Iceberg manifest pruning:** Avro min/max bounds skip **64 of 67** files before opening Parquet footers (**108.6x less I/O**; closes plain Parquet's 22.25x date-filter gap).
- **Memory-aware caching:** Warm Linux page cache leaves only 63 ms between uncached and cached Iceberg reads, avoiding wasteful executor pinning.

::: notes
To optimize analytical queries, we focused on three physical execution bottlenecks. First, broadcasting small catalog dimension tables eliminates 292 megabytes of fact-table shuffle and 433 megabytes of spill, delivering a 7.10-times speedup on 32.43 million rows. Second, Iceberg's manifest evaluator prunes 64 of 67 data files before opening a single Parquet footer, cutting 7-day scan I/O by 108.6 times and eliminating plain Parquet's date-expression penalty. Third, we avoid caching DataFrames when the Linux OS page cache already makes repeated scans nearly identical.
:::


## Speed layer: detecting live surges with dual windows

\phase{3A · System 1: Storage, query \& stream}
\begin{center}
\includegraphics[width=.88\linewidth,height=.45\textheight,keepaspectratio]{latex/figures/demand-patterns.pdf}
\end{center}

- **Dual-horizon velocity:** Comparing signed **30 s** vs.\ **120 s** counts scores a sharp burst at **4.567** vs.\ **0.419** for steady demand on equal volume.
- **Single stateful operator:** Folding both horizons into one sliding window (**120 s** window, **10 s** slide) avoids duplicate Kafka reads and state stores.
- **Append-mode finalization:** Each window emits strictly once after event time passes `window end + 30 s`, handing a clean batch to top-20 ranking.

::: notes
In the speed layer, raw 2-minute volume cannot distinguish a sudden flash surge from steady background sales. Folding a 30-second short window and a 120-second long window into one signed streaming operator produces a 10.9-times contrast on identical volume. Running in append mode emits each window exactly once after the 30-second watermark passes, handing a complete batch to global top-20 ranking.
:::


## Bounded streaming: Kafka backpressure & off-heap RocksDB

\phase{3A · System 1: Storage, query \& stream}
\begin{center}
\diagram{backpressure}
\end{center}

- **Kafka admission cap:** Limiting micro-batches to **3,000 offsets / 5 s** lets **3.3x** traffic bursts wait safely in Kafka partitions.
- **Off-heap RocksDB state:** Each event updates **12** sliding panes (120 s / 10 s); RocksDB keeps state off the JVM heap inside **768 MiB**.
- **Lag drain $\neq$ state eviction:** Zero Kafka lag means Spark caught up to the queue; RocksDB evicts rows only when event-time watermarks advance.

::: notes
Keeping streaming stable inside 768 MiB executors requires separating ingress rate from state memory. Capping Kafka reads at 3,000 events per 5-second trigger absorbs 3.3-times bursts in Kafka partitions without overwhelming Spark. Because every event spans 12 overlapping sliding panes, storing window and deduplication state off-heap in RocksDB prevents JVM GC pauses. Note that draining Kafka lag is distinct from evicting RocksDB state: rows expire only when newer event timestamps advance the watermark.
:::


## Fault isolation & Lakehouse ACID: DLQ, checkpoints & cancels

\phase{3A · System 1: Storage, query \& stream}
\begin{center}
\diagram{lakehouse-acid}
\end{center}

- **Bad JSON and crashes:** Shared-schema DLQ quarantines corrupt records (at-most-once); Spark checkpoints recover deduplication after restarts.
- **Two-layer cancellations:** Cancels inside open **120 s** windows subtract to zero; late cancels write durable Iceberg `MERGE INTO` tombstones.
- **Time-travel & compaction:** `VERSION AS OF` audits cancelled rows; compaction merges small HDFS files while saved offsets keep retries idempotent.

::: notes
Real streams encounter corrupt JSON, duplicates, worker crashes, and cancellations arriving after a window closes. Corrupt payloads go to a dead-letter topic, while Spark checkpoints preserve query identity and deduplication across kill-restarts. Inside open windows, matched purchase and cancel events net to zero; after window closure, Iceberg MERGE INTO writes a permanent cancellation tombstone so replayed purchases can never bring back a cancelled line, verified with VERSION AS OF and maintained via small-file compaction.
:::


## Serving store: atomic MongoDB swap & compound IXSCAN

\phase{3A · System 1: Storage, query \& stream}
\begin{center}
\diagram{publication}
\end{center}

- **No half-updated snapshots:** Batch streams **4.12M** records in **5,000**-doc chunks into staging, builds indexes, then swaps atomically under a lease lock.
- **Online query optimization:** Compound B-tree indexes (`IXSCAN`) serve user and trend lookups in milliseconds with zero full-collection scans.
- **Zero Spark at request time:** Decoupling MongoDB serving from Spark isolates interactive API latency from batch and streaming workloads.

::: notes
To complete System 1's serving store, MongoDB serves precomputed batch snapshots and live trend bundles without ever invoking Spark online. Batch writes all 4.12 million recommendations into an isolated staging collection in 5,000-document chunks, builds and validates the compound B-tree indexes, promotes the collection via an atomic rename under a publication lease, and flips a readiness gate. At request time, every query uses an indexed IXSCAN rather than scanning the collection.
:::


## System stability: six independent durability boundaries

\phase{3A · System 1: Storage, query \& stream}
\begingroup\footnotesize
\renewcommand{\arraystretch}{1.16}
\begin{center}
\begin{tabular}{@{}>{\raggedright\arraybackslash}p{0.23\linewidth}>{\raggedright\arraybackslash}p{0.34\linewidth}>{\raggedright\arraybackslash}p{0.37\linewidth}@{}}
\toprule
\textbf{Stability Layer} & \textbf{Mechanism} & \textbf{Verified Guarantee} \\
\midrule
\textbf{HDFS Replication} & 2 DataNodes (\texttt{RF=2}), stale-node avoidance & Survives DataNode kill; byte-identical \texttt{SHA-256} read \\
\textbf{Process / Pod Restart} & Container recreated with a new process ID & Does \textbf{not} prove stream checkpoint continuity \\
\textbf{Spark Checkpoint} & Committed Kafka offsets + RocksDB state & Same query continues (520 unique, 20 dupes ignored) \\
\textbf{Kafka DLQ} & Driver re-reads corrupt payload offset range & Documented at-most-once if driver crashes mid-batch \\
\textbf{Iceberg Lakehouse} & ACID snapshots + cancel tombstones & Idempotent \texttt{MERGE INTO} converges safely on replay \\
\textbf{MongoDB Serving} & Validated staged collection + readiness flag & Atomic collection rename with no partial reads \\
\bottomrule
\end{tabular}
\end{center}
\endgroup

::: notes
Putting System 1's reliability together: we never claim a container restart equals end-to-end fault tolerance. Instead, six independent layers each protect one concrete failure mode: HDFS RF=2 survives a DataNode kill, Spark checkpoints recover streaming deduplication, Kafka DLQ quarantines corrupt JSON, Iceberg MERGE INTO guarantees idempotent historical reconciliation, and atomic MongoDB swaps prevent partial serving reads.
:::


## Behavior prediction: candidate bounding, ALS & graph

\phase{3B · System 2: User-behavior prediction}
\begin{center}
\diagram{candidates}
\end{center}

- **Zero-leakage split & 552x cap:** Chronological prior-only training; Stage-1 union (**35+20+15+20** = $\le$ 90/user) cuts **10.25B** pairs to $\le$ **18.56M**.
- **Distributed models:** Log-compressed implicit ALS (**16x16** blocks), **96**-partition GraphFrames PageRank, and single-pass L2 logistic ranker (10 features).
- **Explicit RDD cleanup:** PySpark unpersist misses internal Scala RDDs inside ALS and PageRank; explicit cleanup freed **9** GraphX and **2** MLlib RDDs.

::: notes
Moving to System 2, our offline prediction engine runs cleanly on top of the Iceberg lakehouse. Every feature and model trains strictly on chronological prior history with zero leakage. Stage-1 retrieval caps each shopper to at most 90 candidates from personal history, ALS, one-hop graph neighbors, and popularity, reducing 10.25 billion possible pairs to at most 18.56 million. GraphFrames PageRank runs on 96 partitions, ALS uses 16-by-16 blocks, and explicit scope cleanup releases 9 GraphX and 2 MLlib internal Scala RDDs after training.
:::


## Online recommendation: blending offline & live signals

\phase{3B · System 2: User-behavior prediction}
\begin{center}
\diagram{user-freshness}
\end{center}

- **Bounded online blend:** FastAPI reads at most **20** personal items and **20** live trending items ($\le$ **40** total) via MongoDB `IXSCAN`.
- **Returning shoppers:** Linear fusion ($\alpha\hat{s}+\beta\widehat{\mathrm{PR}}+\gamma\hat{T}$ with **0.5 / 0.2 / 0.3**) shifts rankings within seconds during store surges.
- **New shoppers (cold start):** Shoppers with zero personal history automatically receive live store trends (**0 / 0 / 1**).

::: notes
At request time, FastAPI reads at most 20 personal recommendations and 20 live trending products from MongoDB via indexed IXSCAN lookups and blends them directly. Returning shoppers combine personal score, product PageRank, and live trend velocity with weights 0.5, 0.2, and 0.3, while brand-new shoppers automatically receive live store trends without waiting for the next batch run.
:::


## Real systems results on Apache Iceberg 1.12.0

\phase{4 · Real observed results \& live proof}
\begin{center}
\includegraphics[width=.92\linewidth,height=.45\textheight,keepaspectratio]{latex/figures/iceberg-benchmarks.pdf}
\end{center}

- **Broadcast-Hash join:** **7.10x faster** (16.12 s $\rightarrow$ 2.27 s), removing **292 MB** fact shuffle and **433 MB** spill on identical outputs.
- **Iceberg manifest pruning:** **108.6x less I/O** (141.9 MB $\rightarrow$ 1.31 MB, 67 $\rightarrow$ 3 tasks), eliminating plain Parquet's date-filter penalty.
- **Full-scale stability:** Broadcast gave no gain at 795K rows; at **33.82M** rows all **9,170** tasks passed with **0** failures in **9.7 GiB** peak RAM.

::: notes
Here are the live measurements on our Iceberg 1.12.0 cluster, all verified with SHA-256 identical outputs across three runs. Broadcasting small catalog dimensions cuts join runtime 7.10 times by removing 292 megabytes of fact shuffle and 433 megabytes of spill, whereas at 795K rows broadcast gave no speedup at all. On the right, Iceberg's manifest evaluator skips 64 of 67 data files before opening a single Parquet footer. Across the full batch pipeline, all 9,170 Spark tasks finished with zero failures inside 9.7 GiB peak RAM.
:::


## Real recommendation quality & discovery results

\phase{4 · Real observed results \& live proof}
\begin{center}
\includegraphics[width=.90\linewidth,height=.45\textheight,keepaspectratio]{latex/figures/subgroups.pdf}
\end{center}

- **Combining signals improves ranking:** Stage-2 10-feature fusion reaches **0.422 NDCG@10** (**+9.1%** over personal frequency; **0.542** on reorders).
- **Discovering new products:** On unseen items, ALS matches global popularity (0.0265 vs.\ 0.0262) across **226x more products** (2,264 vs.\ 10).
- **Evaluation limit:** Offline 5-arm ablation uses historical popularity as a static trend proxy; live surge lift requires online A/B testing.

::: notes
To verify that the distributed pipeline also improves recommendations, we evaluated all 131,209 held-out shoppers chronologically. Combining all ten features lifts NDCG@10 by 9.1 percent over personal frequency and reaches 0.542 on repeat staples. On never-before-bought items, personal frequency drops to zero while ALS matches global popularity's accuracy across 226 times more distinct products, proving the collaborative and graph models deliver real discovery value.
:::


## Live 4-Tab Control Room walkthrough

\phase{4 · Real observed results \& live proof}

\vspace{0.35em}

1. **Tab 1 · Compute \& Plans:** Compare Iceberg join/scan plans and fair **Spark vs.\ Pandas** total memory under an equal **2,048 MiB** cap.
2. **Tab 2 · Stream \& Recovery:** Run **660** bad/duplicate records, **400** cancel pairs, a **12.2K** burst, and a **kill-restart** (same query continues, 20 replays ignored).
3. **Tab 3 · Lakehouse \& Storage:** Sync Kafka into Iceberg, inspect **`VERSION AS OF`** cancel tombstones, compact files, and run the **HDFS `RF=2` DataNode kill/read failover drill**.
4. **Tab 4 · Lambda Serving:** Run the 30-call MongoDB **`IXSCAN`** check and inject a **+1,000** surge to shift returning and new shopper (**999999999**) ranks.

\vspace{0.45em}
\sources{Shared-cluster admission control reserves 2 cores for streaming + 2 cores for ad-hoc jobs (HTTP 409 Conflict blocks overlapping runs).}

::: notes
Let us now switch live to the browser Control Room and run all four tabs in order: physical plans and fair memory comparison, streaming resilience and checkpoint recovery, Iceberg ACID time-travel and compaction, and live MongoDB IXSCAN serving under a +1,000-event demand surge.
:::


## Conclusion: scaling recommendations within 15 GiB

\phase{5 · Conclusion}

\vspace{0.35em}

- **Measure real work, not raw row counts:** Large baskets explode into millions of pairs; sliding windows replicate each stream event across **12** panes.
- **Cap work before adding hardware:** **90**-item candidate caps, **1-writer/task** sorted writes, and RDD cleanup keep **33.82M** rows inside **15 GiB**.
- **Test physical plans at full scale:** Broadcast joins won **7.10x** at 32.4M rows after showing no gain at 795K; Iceberg manifests cut 7-day reads **108.6x**.
- **Keep each system responsible for one job:** Kafka buffers bursts, Spark checkpoints recover streams, Iceberg stores durable history, and MongoDB serves indexed reads.

\vspace{0.45em}
\sources{Scope: deterministic synthetic replay timestamps on one 4-core / 15 GiB host; every control scales directly to multi-node YARN/K8s clusters.}

::: notes
To conclude: scaling a recommendation system on bounded hardware comes down to controlling the real unit of work. Raw row counts hide quadratic graph pairs, 12 overlapping stream panes, and 60 open Parquet writers. By bounding expansion early, validating physical execution plans at full scale, and keeping each storage and compute system focused on one clear role, our full 33.82M-row Lambda and Iceberg pipeline runs deterministically inside 15 GiB with zero failures. Thank you, and we welcome your questions.
:::


## Exact 15 GiB zero-swap memory budget

\phase{Appendix · Reference}
\begingroup\footnotesize
\renewcommand{\arraystretch}{1.15}
\begin{center}
\begin{tabular}{@{}lr>{\raggedright\arraybackslash}p{0.44\linewidth}@{}}
\toprule
\textbf{Container / workload} & \textbf{Nominal cap} & \textbf{Memory boundary}\\
\midrule
Kafka KRaft broker & 512 MiB & Bounded heap + 24 h / 2 GiB log retention\\
HDFS NameNode + 2 DataNodes & 1,536 MiB & $3 \times 512$ MiB heaps (\texttt{RF=2} replication \& 1 s heartbeats)\\
Spark Master + 2 Workers & 1,152 MiB & $3 \times 384$ MiB daemons ($2 \times 3{,}584$ MiB slots)\\
MongoDB 7.0 WiredTiger & 1,536 MiB & Explicit 1.5 GiB WiredTiger cache ceiling\\
Active Batch Spark job & 4,352 MiB & 1,280 MiB driver + $2 \times 1{,}536$ MiB executors\\
\midrule
\textbf{Total nominal $\rightarrow$ peak RSS} & \textbf{8.875 $\rightarrow$ 9.7 GiB} & \textbf{+0.8 GiB metaspace / Python / OS page cache (0 OOMs)}\\
\bottomrule
\end{tabular}
\end{center}
\endgroup


## Design alternatives and trade-offs

\phase{Appendix · Reference}
\begingroup\scriptsize
\renewcommand{\arraystretch}{1.15}
\begin{center}
\begin{tabular}{@{}>{\raggedright\arraybackslash}p{0.16\linewidth}>{\raggedright\arraybackslash}p{0.21\linewidth}>{\raggedright\arraybackslash}p{0.20\linewidth}>{\raggedright\arraybackslash}p{0.31\linewidth}@{}}
\toprule
\textbf{Layer} & \textbf{Selected} & \textbf{Alternative} & \textbf{Engineering reason}\\
\midrule
Architecture & Lambda + Iceberg & Pure Kappa & Global 10-pass ALS \& PageRank need fixed batch snapshots\\
Table format & Iceberg (\texttt{HadoopCatalog}) & Plain Parquet / REST & Fixes 22.25$\times$ scan gap \& adds \texttt{MERGE INTO}; REST for multi-writer prod\\
Stream state & RocksDB off-heap & JVM Heap state & Avoids GC pauses/OOMs across 12 panes in 768 MiB\\
Stage-2 ML & L2 Logistic Regression & GBDT / Neural & Single-pass distributed convex fit; zero driver collect\\
Serving & Staged swap + \texttt{IXSCAN} & Upserts / Spark & No partial reads; millisecond indexed lookups\\
\bottomrule
\end{tabular}
\end{center}
\endgroup


## Four-model comparison and weight sensitivity

\phase{Appendix · Reference}
\begin{center}
\includegraphics[width=.94\linewidth,height=.49\textheight,keepaspectratio]{latex/figures/model-ablation.pdf}
\end{center}

Offline ablation uses historical global popularity as a static trend proxy; live trend lift requires online causal testing.


## Strict chronological split (zero leakage)

\phase{Appendix · Reference}
\begin{center}
\diagram{temporal-split}
\end{center}

The held-out evaluation split (**1.38M** rows, **131,209** users) is never touched during feature extraction, ALS, graph, or ranker training.


## Single-host Kubernetes deployment topology

\phase{Appendix · Reference}
\begin{center}
\diagram{kubernetes}
\end{center}

Seven infrastructure pods plus one serving API validate containerized orchestration and all six sequential pipeline stages on Minikube.


## Selected references

\phase{Appendix · Reference}

- Instacart. *The Instacart Online Grocery Shopping Dataset 2017.*
- Marz, N. and Warren, J. *Big Data: Principles and Best Practices of Scalable Realtime Data Systems.* Manning, 2015.
- Hu, Y., Koren, Y., and Volinsky, C. *Collaborative Filtering for Implicit Feedback Datasets.* IEEE ICDM, 2008.
- Dave, A. et al. *GraphFrames: An Integrated API for Mixing Graph and Relational Queries.* GRADES, 2016.
- Armbrust, M. et al. *Spark SQL* (SIGMOD 2015) \& *Structured Streaming* (SIGMOD 2018); Apache Iceberg 1.12.0 Specification.
