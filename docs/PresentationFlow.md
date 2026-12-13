---
title: "A Lambda Architecture for Trend-Aware Grocery Recommendation"
subtitle: "Distributed storage, event-time state, Lakehouse ACID, and coherent serving"
author: "Group 03 · Big Data Storage and Processing (IT4043E) · HUST SOICT"
date: "December 2026"
theme: default
colortheme: default
fontsize: 11pt
classoption:
  - aspectratio=169
  - t
---

## Two clocks, one grocery cart on 15 GiB

\phase{1 · Problem \& architecture}
\begin{center}
\diagram{two-clocks}
\end{center}

**33.82M** lines (**59%** reorders, **81%** top-10% skew) require combining slow global batch ML with minute-level streaming inside **4 cores, 15 GiB RAM, 0 B swap**.

::: notes
Imagine a shopper who buys milk every week. This afternoon, bottled water suddenly surges across the store. Weekly habits describe one household across months; live demand describes the store over minutes. Why Lambda instead of pure Kappa? Because 10-pass global ALS and 10-iteration PageRank over 32.4 million lines cannot fit bounded streaming state without drifting. Our goal is running the full 33.82 million rows deterministically on a zero-swap 15 GiB host.
:::


## Lambda + Iceberg inside an 8.375 GiB daemon cap

\phase{1 · Problem \& architecture}
\begin{center}
\diagram{architecture}
\end{center}

Explicit daemon ceilings (**8.375 GiB** nominal: Kafka, HDFS, Spark, 1.5 GiB MongoDB) hold full-scale execution to **9.7 GiB peak** and **6.6 GiB live RAM**.

::: notes
Uncapped JVM defaults across Kafka, HDFS, and Spark reserve over 5 GiB before a single executor starts, causing instant Linux OOM kills when swap is zero. Bounding every container explicitly lets all 9,170 full-scale batch tasks finish with zero failures and over 5 GiB of headroom. Notice also the dashed orange path: Kafka feeds both live RocksDB windows and durable Iceberg cancellation tombstones.
:::


## Full-scale scars: writer OOMs & leaked JVM RDDs

\phase{2 · Bounded batch \& lakehouse engineering}
\begin{center}
\diagram{lakehouse-write}
\end{center}

Sorted clustered writes (**1 writer/task** vs.\ ~60) and scope-exit cleanup of leaked MLlib/GraphX RDDs (**9+2 freed**) eliminated every full-scale OOM.

::: notes
At toy scale, default Spark works fine. At 33.82 million rows inside 1,536 MiB executors, two hidden OOM traps hit us hard. First, unsorted daily Iceberg writes opened ~60 Parquet columnar buffers per executor; sorting by partition key with Iceberg's clustered writer dropped that to 1 writer per task, writing 7 tables in ~3 minutes. Second, PySpark DataFrame unpersist ignores internal Scala RDDs cached by ALS and GraphX; explicitly releasing those persistent RDDs on scope exit reclaimed 9 GraphX and 2 MLlib leaks.
:::


## Taming 238.4M graph pairs & bounding 10.25B joins

\phase{2 · Bounded batch \& lakehouse engineering}
\begin{center}
\includegraphics[width=.86\linewidth,height=.48\textheight,keepaspectratio]{latex/figures/basket-expansion.pdf}
\end{center}

**9.4%** of baskets (>20 items) generate **47.7%** of **238.43M** pairs; support $\ge 2$ + **96** partitions and **90/user** capping (**10.25B** $\rightarrow$ **18.56M**) unlock **+9.1%** NDCG@10.

\sources{Stage-2 ranker: 0.422 NDCG@10 (ROC-AUC 0.846); ALS matches popularity on unseen items across 226$\times$ more SKUs (2,264 vs.\ 10).}

::: notes
Counting input rows hides the real unit of work: baskets over 20 items are just 9.4% of orders, yet quadratic expansion makes them 47.7% of all 238.43 million co-purchase pairs. Filtering support >= 2 and repartitioning across 96 partitions tames GraphFrames PageRank, while capping Stage-1 retrieval at 90 candidates per user shrinks a 10.25-billion-pair cross-join down to 18.56 million pairs—lifting overall NDCG@10 by 9.1% over personal frequency while ALS expands discovery 226x over global popularity.
:::


## Physical plan proof on Apache Iceberg 1.12.0

\phase{2 · Bounded batch \& lakehouse engineering}
\begin{center}
\includegraphics[width=.94\linewidth,height=.48\textheight,keepaspectratio]{latex/figures/iceberg-benchmarks.pdf}
\end{center}

On `SHA-256`-identical outputs, broadcast cuts join time **7.10x** (**0 B** spill) and Iceberg manifests cut 7-day I/O **108.6x** (**1.31x** filter parity).

\sources{Controlled runs (AQE off per arm; median of 3). Counterexample: at 795K rows, broadcast gave no speedup (1.06 s vs.\ 1.04 s).}

::: notes
Both panels verify SHA-256 identical results with AQE disabled inside the benchmark arms to isolate the physical operator cleanly. On the left, broadcasting small dimensions removes 292 MB of fact shuffle and 433 MB of spill for a 7.10x speedup—whereas at 795K rows broadcast gave zero gain, proving why physical plans must be validated at scale. On the right, Iceberg's Avro manifest bounds prune 64 of 67 files before opening a single Parquet footer, eliminating plain Parquet's 22.25x date-expression gap.
:::


## Event-time bursts & 12-pane RocksDB state

\phase{3 · Event-time streaming, ACID \& serving}
\begin{center}
\includegraphics[width=.88\linewidth,height=.47\textheight,keepaspectratio]{latex/figures/demand-patterns.pdf}
\end{center}

One signed (**+1/-1**) **30 s / 120 s** RocksDB operator (**12 panes/SKU**) separates bursts (**4.567** vs.\ **0.419**) behind a **3,000/5 s** Kafka admission cap.

::: notes
Both products have 20 purchases over 120 seconds, but the 30-second sub-window separates an active burst (4.567) from steady background (0.419). Folding both horizons into one RocksDB operator eliminates a third state store and keeps state off the 768 MiB JVM heap across 12 overlapping 10-second panes. Crucially, draining Kafka lag behind our 3,000-offset admission cap does not evict RocksDB rows—only event-time watermark progress closes windows and retires state.
:::


## Lakehouse ACID: tombstones, time-travel & compaction

\phase{3 · Event-time streaming, ACID \& serving}
\begin{center}
\diagram{lakehouse-acid}
\end{center}

Deterministic `MERGE INTO` persists cancel tombstones with idempotent offset bookmarks, `VERSION AS OF` diffs, and small-file compaction.

::: notes
A cancellation needs two representations. Inside the 120-second window, +1 and -1 sum to zero for live demand. After a window closes, Iceberg MERGE INTO writes one terminal row per order-product pair where cancellations strictly dominate purchases—so replayed purchases can never resurrect a cancelled line. Even if a crash happens before the offset bookmark updates, retrying is provably safe because MERGE INTO is idempotent. Time-travel diffs verify exact counts, and compaction cleans up small HDFS streaming files.
:::


## Two-layer atomic serving & compound `IXSCAN`

\phase{3 · Event-time streaming, ACID \& serving}
\begin{center}
\diagram{user-freshness}
\end{center}

Staged MongoDB rename + readiness gate guarantees zero torn reads; compound `IXSCAN` blends $\le$ **40** candidates ($\alpha\hat{s}+\beta\widehat{\mathrm{PR}}+\gamma\hat{T}$) with zero Spark jobs.

\sources{4.12M recs published in 110.0 s (5,000-doc batches); compound B-tree index on (model version, user, rank). Warm: 0.5/0.2/0.3; Cold: 0/0/1.}

::: notes
At request time, FastAPI runs zero Spark jobs. Batch acquires a single-writer lease, streams 4.12 million recommendations into a staging collection, builds and validates the compound B-tree index on model_version, user_id, and als_rank, promotes via atomic rename, and flips the readiness gate only when both recs and graph pass. Requests hit an indexed IXSCAN, blending at most 40 candidates so a live surge shifts ranks immediately while batch models stay frozen.
:::


## Live 4-Tab Control Room walkthrough

\phase{4 · Live verification \& architectural synthesis}

\vspace{0.35em}

1. **Tab 1 · Compute \& Plans:** Verify identical outputs, Iceberg join/scan plans, and fair **Spark vs.\ Pandas** total RSS under an equal **2,048 MiB** cap.
2. **Tab 2 · Stream \& Recovery:** Inject **660** dirty/dup records, **400** purchase/cancel pairs, a **12.2K** burst, and a **kill-restart** (query identity + 20 replays suppressed).
3. **Tab 3 · Lakehouse ACID:** Sync Kafka into Iceberg, inspect **`VERSION AS OF`** cancellation tombstones, and run **small-file compaction**.
4. **Tab 4 · Lambda Serving:** Run the 30-call MongoDB **`IXSCAN`** probe and inject a **+1,000** surge to shift ranks for warm users and Cold User **999999999**.

\vspace{0.5em}
\sources{Shared-cluster admission control reserves 2 cores for streaming + 2 cores for ad-hoc jobs (HTTP 409 Conflict blocks overlapping runs).}

::: notes
Now we switch live to the browser for a 3-to-4-minute walkthrough across all four tabs in order: physical plans and fair RSS, streaming quality and checkpoint recovery, Iceberg ACID time-travel and compaction, and live MongoDB IXSCAN serving under a +1,000-event rush. Notice our admission-control plane blocks conflicting heavy runs so every telemetry reading on screen is real and attributable.
:::


## Respecting the real unit of work

\phase{4 · Live verification \& architectural synthesis}

\vspace{0.35em}

- **Bound expansion early:** 1 basket line $\rightarrow$ dozens of graph pairs; 1 stream event $\rightarrow$ 12 RocksDB panes; cap retrieval ($\le 90$) and writers (**1/task**) before scaling hardware.
- **Measure plans at scale:** Broadcasting failed at 795K rows yet won **7.10x** at 32.4M; Iceberg manifests cut 7-day I/O **108.6x**; warm OS page caches beat blind Spark caching.
- **Separate every state owner:** Container restart $\neq$ checkpoint recovery $\neq$ Kafka lag drain $\neq$ Iceberg tombstone $\neq$ atomic serving visibility.
- **Verify live, never by mocks:** All **33.82M** rows (**9,170** tasks, **0** failures, **9.7 GiB** peak RAM) run end-to-end on one bounded host and scale unchanged to multi-node clusters.

\vspace{0.45em}
\sources{Scope: synthetic replay timestamps; single-host 4-core / 15 GiB evaluation testbed; multi-node throughput requires independent hosts \& REST/Nessie catalog.}

::: notes
To close: the core lesson of this project is respecting the real unit of work—one order line expands quadratically into graph pairs, one event lives in 12 sliding panes, and an empty Kafka queue does not close an event-time window. Every systems control we proved on 33.82 million rows inside 15 GiB transfers directly to multi-node production clusters. Happy to take questions and jump to any backup slide.
:::


## Backup: exact 15 GiB zero-swap memory budget

\phase{Backup · Supporting detail}
\begingroup\footnotesize
\renewcommand{\arraystretch}{1.15}
\begin{center}
\begin{tabular}{@{}lr>{\raggedright\arraybackslash}p{0.48\linewidth}@{}}
\toprule
\textbf{Container / workload} & \textbf{Nominal cap} & \textbf{Memory boundary}\\
\midrule
Kafka KRaft broker & 512 MiB & Bounded heap + 24 h / 2 GiB log retention\\
HDFS NameNode + DataNode & 1,024 MiB & $2 \times 512$ MiB heaps for blocks \& Iceberg metadata\\
Spark Master + 2 Workers & 1,152 MiB & $3 \times 384$ MiB daemons ($2 \times 3{,}584$ MiB slots)\\
MongoDB 7.0 WiredTiger & 1,536 MiB & Explicit 1.5 GiB WiredTiger cache ceiling\\
Active Batch Spark job & 4,352 MiB & 1,280 MiB driver + $2 \times 1{,}536$ MiB executors\\
\midrule
\textbf{Total nominal $\rightarrow$ peak RSS} & \textbf{8.375 $\rightarrow$ 9.7 GiB} & \textbf{+1.3 GiB metaspace / Python / OS page cache (0 OOMs)}\\
\bottomrule
\end{tabular}
\end{center}
\endgroup


## Backup: design alternatives & trade-offs

\phase{Backup · Supporting detail}
\begingroup\scriptsize
\renewcommand{\arraystretch}{1.15}
\begin{center}
\begin{tabular}{@{}>{\raggedright\arraybackslash}p{0.16\linewidth}>{\raggedright\arraybackslash}p{0.21\linewidth}>{\raggedright\arraybackslash}p{0.20\linewidth}>{\raggedright\arraybackslash}p{0.31\linewidth}@{}}
\toprule
\textbf{Layer} & \textbf{Selected} & \textbf{Alternative} & \textbf{Engineering reason}\\
\midrule
Architecture & Lambda + Iceberg & Pure Kappa & Global 10-pass ALS \& PageRank need batch snapshots\\
Table format & Iceberg (\texttt{HadoopCatalog}) & Plain Parquet / REST & Fixes 22.25$\times$ scan gap \& adds \texttt{MERGE INTO}; REST for multi-writer prod\\
Stream state & RocksDB off-heap & JVM Heap state & Avoids GC pauses/OOMs across 12 panes in 768 MiB\\
Stage-2 ML & L2 Logistic Regression & GBDT / Neural & Single-pass distributed convex fit; zero driver collect\\
Serving & Staged rename + \texttt{IXSCAN} & Upserts / Spark & Zero torn reads; millisecond indexed lookups\\
\bottomrule
\end{tabular}
\end{center}
\endgroup


## Backup: multi-signal accuracy & discovery

\phase{Backup · Supporting detail}
\begin{center}
\includegraphics[width=.92\linewidth,height=.49\textheight,keepaspectratio]{latex/figures/subgroups.pdf}
\end{center}

Stage-2 leads reordered items (**0.542**); on unseen items, ALS matches global popularity (**0.0265** vs.\ **0.0262**) across **226x** more SKUs (**2,264** vs.\ **10**).


## Backup: 4-model overall & 5-arm weight sensitivity

\phase{Backup · Supporting detail}
\begin{center}
\includegraphics[width=.94\linewidth,height=.49\textheight,keepaspectratio]{latex/figures/model-ablation.pdf}
\end{center}

Offline ablation uses historical global popularity as a static trend proxy; verifying live trend accuracy requires online causal testing.


## Backup: chronological split & Stage-1 bounding

\phase{Backup · Supporting detail}
\begin{center}
\diagram{temporal-split}
\end{center}

The official held-out evaluation split (**1.38M** rows, **131,209** users) is never touched during feature extraction, ALS fitting, graph construction, or ranker training.


## Backup: five independent fault boundaries

\phase{Backup · Supporting detail}
\begin{center}
\diagram{recovery}
\end{center}

Checkpoints protect query identity and dedup; driver DLQ re-reads are documented at-most-once; Iceberg tombstones persist post-window cancellations.


## Backup: 8-pod single-host Kubernetes topology

\phase{Backup · Supporting detail}
\begin{center}
\diagram{kubernetes}
\end{center}

Seven infrastructure pods plus one serving API validate containerized orchestration and all six sequential pipeline stages on Minikube.


## Selected references

\phase{Backup · Supporting detail}

- Instacart. *The Instacart Online Grocery Shopping Dataset 2017.*
- Marz, N. and Warren, J. *Big Data: Principles and Best Practices of Scalable Realtime Data Systems.* Manning, 2015.
- Hu, Y., Koren, Y., and Volinsky, C. *Collaborative Filtering for Implicit Feedback Datasets.* IEEE ICDM, 2008.
- Dave, A. et al. *GraphFrames: An Integrated API for Mixing Graph and Relational Queries.* GRADES, 2016.
- Armbrust, M. et al. *Spark SQL* (SIGMOD 2015) \& *Structured Streaming* (SIGMOD 2018); Apache Iceberg 1.12.0 Specification.
