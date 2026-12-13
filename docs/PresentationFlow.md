---
title: "A Lambda Architecture for Trend-Aware Grocery Recommendation"
subtitle: "Distributed storage, event-time state, and coherent serving under bounded resources"
author: "Instacart project team · Big Data Storage and Processing (IT4931)"
date: ""
theme: default
colortheme: default
fontsize: 11pt
classoption:
  - aspectratio=169
  - t
---

## Two clocks, one grocery cart on 15 GiB

\phase{1 · Problem \& workload-to-systems map}
\begin{center}
\diagram{two-clocks}
\end{center}

**Why this is a big-data problem:** Reconciling **33.8M** historical basket lines (**206K** households) with minute-by-minute store surges inside **4 cores, 15 GiB RAM, 0 B swap** requires bounded compute, event-time state, and coherent serving.

::: notes
Open with the core tension: household staples change weekly, while store demand can spike in minutes. Our focus is big-data engineering on a 4-core, 15 GiB host, with grocery recommendation providing the workload that drives every systems decision.
:::


## 33.8M rows: 59% reorders & 81% head skew

\phase{1 · Problem \& workload-to-systems map}
\begin{center}
\includegraphics[width=.86\linewidth,height=.50\textheight,keepaspectratio]{latex/figures/product-concentration.pdf}
\end{center}

**Why one signal is not enough:** **58.97%** of purchases are reorders and the top **10%** of SKUs make up **81.4%** of volume. Covering habits, discovery, and live surges requires **tabular history + iterative ALS/graph + live streaming**.

\sources{Full prior profile: 32.43M prior lines (206,209 users, 49,688 products) + 1.38M held-out train lines (131,209 labeled users).}

::: notes
Point directly to the curve: repeat habits cover warm staples, while discovering new items and catching live surges require collaborative filtering, graph features, and streaming windows. That workload mix dictates the infrastructure.
:::


## Workload-to-infrastructure mapping

\phase{1 · Problem \& workload-to-systems map}
\begin{center}
\diagram{scaling-wall}
\end{center}

**Direct 1-to-1 mapping:** Every distributed component in our stack solves a specific physical bottleneck triggered by the **33.8M**-row, **15 GiB** workload.

::: notes
Walk left to right across the four rows in about 25 seconds. Each storage, compute, and streaming component directly solves a measured bottleneck from this workload.
:::


## Lambda + Iceberg inside a 15 GiB budget

\phase{2 · Bounded batch \& lakehouse engineering}
\begin{center}
\diagram{architecture}
\end{center}

**How it generalizes:** Each layer scales independently via partitioned storage, Kafka topics, and versioned serving; only our single-host testbed binds daemon heaps inside **15 GiB RAM / 0 B swap**.

::: notes
Uncapped JVM defaults across Kafka, HDFS, and Spark daemons reserve over 5 GiB before a single executor starts, causing Linux OOM kills on a 0 B swap host. Explicit heap ceilings (8.375 GiB combined JVM + WiredTiger cap) leave roughly 4-6 GiB worst-case host RSS headroom during full-scale batch execution.
:::


## Why fuse signals: ALS wins 44.1x discovery

\phase{2 · Bounded batch \& lakehouse engineering}
\begin{center}
\includegraphics[width=.88\linewidth,height=.50\textheight,keepaspectratio]{latex/figures/subgroups.pdf}
\end{center}

**Live full-scale proof (131,209 users):** ALS beats frequency **44.1x** on new items (`0.0265` vs `0.0006`); fusing all 10 features in `unified_logreg` (`ROC-AUC = 0.846`) lifts overall `NDCG@10` **+9.1%** over frequency (**0.422** vs `0.387`, **32,800** SKUs).

\sources{Official held-out train split (K=10). Reorder Recall@20 reaches 0.748; 5-arm ablation sweep confirms 0.422 (pure model) vs 0.325 (0.5/0.2/0.3 balanced).}

::: notes
If asked why we didn't stop at simple personal frequency: frequency dominates overall because groceries repeat, but fails completely on discovery. ALS beats it 44x on new-to-user items, proving why multi-signal fusion is mandatory.
:::


## Bounding ML: 10.25B pairs down to 90/user

\phase{2 · Bounded batch \& lakehouse engineering}
\begin{center}
\diagram{candidates}
\end{center}

**How we avoid 820 GB feature joins:** Stage-1 union (**35** hist + **20** ALS + **15** graph + **20** pop) bounds Stage-2 `unified_logreg` (**10** features, zero-leakage split) to $\le$ **18.56M** pairs (**15K** fit $\rightarrow$ **206K** score).

::: notes
Scoring all 206K users against 49.7K products creates 10.25 billion pairs (over 800 GB in FP64). Capping Stage 1 at 90 candidates per user keeps feature engineering inside 1,536 MiB executors while preserving strict chronological splits.
:::


## Taming graph skew, writer OOMs & RDD leaks

\phase{2 · Bounded batch \& lakehouse engineering}
\begin{center}
\includegraphics[width=.86\linewidth,height=.48\textheight,keepaspectratio]{latex/figures/basket-expansion.pdf}
\end{center}

**Three batch fixes:** **96** edge partitions tame **238.4M** pairs; sorted Iceberg `fanout=false` cuts **~60** writers to **1/task**; `algorithm_stage()` frees leaked MLlib/GraphX `getPersistentRDDs()`.

::: notes
Look at the orange bar: the largest 9.4% of baskets generate 47.7% of all 238.4M graph pairs. Pair that with two real OOM bugs we hit and fixed: unsorted Iceberg FanoutDataWriter OOM in Stage 30, and PySpark .unpersist() failing to free internal ALS/GraphX RDDs.
:::


## Physical proof: 47,809x less shuffle & 108x I/O

\phase{2 · Bounded batch \& lakehouse engineering}
\begingroup\footnotesize
\begin{center}
\begin{tabular}{@{}>{\raggedright\arraybackslash}p{0.25\linewidth}>{\raggedright\arraybackslash}p{0.21\linewidth}>{\raggedright\arraybackslash}p{0.21\linewidth}>{\raggedright\arraybackslash}p{0.22\linewidth}@{}}
\toprule
\textbf{Iceberg 1.12.0 benchmark} & \textbf{Baseline arm} & \textbf{Optimized arm} & \textbf{Physical proof}\\
\midrule
Star-schema join (32.43M fact) & Sort-Merge 16.12\,s (292\,MB shuffle) & Broadcast 2.27\,s (6.1\,KB shuffle) & \textbf{7.10$\times$ faster}; 47,809$\times$ less shuffle; 0\,B spill\\
7-day selective scan (33.8M rows) & Full scan 1.68\,s (141.9\,MB, 67 tasks) & Date/Part 0.14 / 0.11\,s (1.31\,MB, 3 tasks) & \textbf{108.6$\times$ less I/O} via Iceberg manifest stats\\
Partitioned ingest (33.8M rows) & Default FanoutWriter (OOM at 1,536m) & Clustered + sorted (\texttt{fanout=false}) & \textbf{1 open writer/task}; 7 tables in $\sim$3\,min\\
\bottomrule
\end{tabular}
\end{center}
\endgroup

**Physical result:** On `SHA-256`-verified identical outputs, **7x--108x** gains come from removing **433 MB** of spill and **99%** of scanned bytes before adding hardware.

\sources{Live Iceberg 1.12.0 full-data cluster (4 cores, 2x1,536 MiB exec, 24 shuffle partitions, median of 3 runs). Historical Parquet charts in Backup.}

::: notes
Every row produces SHA-256 identical results. Under plain Parquet, date expressions couldn't prune directories; Iceberg 1.12.0 manifest stats prune automatically from 141.9 MB down to 1.31 MB across just 3 tasks.
:::


## Event-time bursts & dual RocksDB backpressure

\phase{3 · Event-time streaming, faults \& serving}
\begin{center}
\includegraphics[width=.86\linewidth,height=.48\textheight,keepaspectratio]{latex/figures/demand-patterns.pdf}
\end{center}

**How state stays bounded:** `maxOffsetsPerTrigger=3,000` (**~600/s**) absorbs **2,000/s** bursts in Kafka; chained RocksDB dedup + one signed (`+1/-1`) **30 s / 120 s** window (**4.567** vs **0.419**) evicts only on **event-time watermarks**.

::: notes
Two key points here: combining 30s and 120s inside one aggregation avoids a third RocksDB store, and draining Kafka lag is separate from evicting RocksDB state. Only event-time watermark progress retires state rows.
:::


## Four independent fault and recovery boundaries

\phase{3 · Event-time streaming, faults \& serving}
\begin{center}
\diagram{recovery}
\end{center}

**State isolation:** Verify each state owner separately. Checkpoints preserve `query_id` (**520** unique / **20** dedup), a separate incremental Iceberg `MERGE INTO` job writes cancel tombstones, and polling-based DLQ re-reads are documented **at-most-once**.

::: notes
Never equate restarting a container with end-to-end exactly-once recovery. Note two clean boundaries: RocksDB net-0 cancel holds inside the 120s window (later cancels reconcile in the separate Iceberg batch sync), and our driver polling DLQ re-read is documented at-most-once on driver crash.
:::


## Atomic generation swaps & millisecond serving

\phase{3 · Event-time streaming, faults \& serving}
\begin{center}
\diagram{user-freshness}
\end{center}

**Zero torn reads:** Batch promotes validated staging collections via atomic rename; live trends flip one MongoDB pointer atomically, blending $\le$ **40** items via $\alpha\hat{s}+\beta\widehat{\mathrm{PR}}+\gamma\hat{T}$ (`0.5, 0.2, 0.3` warm / `0, 0, 1` cold).

\sources{Controlled 48-event proof: versioned visibility in 12.29 s and 7.33 s. Online 0.2 PR provides a centrality prior for Trend-only items.}

::: notes
Online serving runs zero Spark jobs. Atomic MongoDB updates prevent torn reads on active collections, and cold shoppers receive live store trends immediately.
:::


## Live Demo A: equal answers, speed & total RSS

\phase{4 · Live verification \& architectural synthesis}
\begin{center}
\diagram{engine-demo}
\end{center}

- **Setup:** Pause streaming (`cluster_exclusive`), run Pandas vs Spark under an equal **2,048 MiB** RSS cap.
- **Pass bar:** Verify identical answers first, then compare Pandas RSS against **Spark Driver + Worker RSS**.

::: notes
Transition to the live Control Room now (target minute 6-7). Demo A proves we never cheat benchmarks: equal memory limit, output equality verified first, and total distributed RSS reported honestly.
:::


## Live Demo B: DLQ, cancel, 3.3x burst & restart

\phase{4 · Live verification \& architectural synthesis}
\begin{center}
\diagram{live-stream-proof}
\end{center}

- **Setup:** Inject **600+60** bad/dup wave, **199** purchase/cancel pairs, **12K+240** burst (**3.3x**), and kill-restart at **20** seed events.
- **Pass bar:** Malformed $\rightarrow$ `events.dlq`, net cancel **= 0**, lag drain + RocksDB eviction, `same query_id` (**520** unique / **20** dedup).

::: notes
Demo B proves all three streaming contracts live: data quality isolation, signed cancellation symmetry with Iceberg tombstones, and real backpressure plus checkpointed recovery across a hard kill-restart.
:::


## Live Demo C: shifting Top-20 without retraining

\phase{4 · Live verification \& architectural synthesis}
\begin{center}
\diagram{freshness-demo}
\end{center}

- **Setup:** Freeze `model_version` and `graph_version`; inject **+1,000** rush events into Kafka.
- **Pass bar:** Only `trend_version` advances; stacked $\alpha|\beta|\gamma$ bars explain exact rank shifts for warm users and Cold User **999999999**.

::: notes
Demo C closes the loop back to Slide 1: live demand shifts recommendations within seconds without touching the batch model, and every rank change is mathematically attributable to the 0.5 / 0.2 / 0.3 weights.
:::


## Five generalized big-data principles

\phase{4 · Live verification \& architectural synthesis}
\begingroup\footnotesize
\begin{center}
\begin{tabular}{@{}>{\raggedright\arraybackslash}p{0.23\linewidth}>{\raggedright\arraybackslash}p{0.34\linewidth}>{\raggedright\arraybackslash}p{0.35\linewidth}@{}}
\toprule
\textbf{Distributed problem} & \textbf{Root cause} & \textbf{General big-data solution}\\
\midrule
Partitioned write OOM & Unsorted streaming writes multiply open columnar buffers/task & Repartition + sort by partition key (\texttt{fanout=false} $\rightarrow$ 1 writer/task)\\
Iterative Spark leaks & DataFrame \texttt{.unpersist()} ignores MLlib/GraphX backend RDDs & Break lineages to Parquet \& release backend RDDs on scope exit\\
Physical plan variance & Unpruned Parquet scans \& sort-merge shuffle dominate I/O & Broadcast dimensions (47,809$\times$ less shuffle) \& Iceberg manifests (108.6$\times$ I/O)\\
Bounded stream state & Overlapping sliding windows inflate off-heap RocksDB state & Combine short/long horizons in 1 operator; decouple offset cap vs. watermark\\
Coherence \& recovery & Pod restart $\neq$ checkpoint recovery $\neq$ torn serving reads & Audit each state owner (tombstones, \texttt{query\_id}, SHA-256 pointer swap)\\
\bottomrule
\end{tabular}
\end{center}
\endgroup

**Portability:** Every control here holds whether deployed on 4 containers or a 100-node YARN/Kubernetes cluster. Testbed sizing is kept separate from big-data architecture.

::: notes
This slide is what professors remember: five real systems bugs we actually encountered on 33.8M rows, why they happened under the hood, and the exact invariant that eliminated each one permanently.
:::


## Engineering conclusions & experimental scope

\phase{4 · Live verification \& architectural synthesis}
\begingroup\small
\begin{center}
\begin{tabular}{@{}>{\raggedright\arraybackslash}p{0.24\linewidth}>{\raggedright\arraybackslash}p{0.33\linewidth}>{\raggedright\arraybackslash}p{0.35\linewidth}@{}}
\toprule
\textbf{System obligation} & \textbf{Adopted mechanism} & \textbf{Verified outcome}\\
\midrule
Bounded batch \& lakehouse & Iceberg \texttt{ClusteredWriter}, $\le$90 retrieval, 96 graph partitions, \texttt{algorithm\_stage} & 33.82M rows on 4c/15\,GiB; 7.10$\times$ join, 47,809$\times$ shuffle cut, 108.6$\times$ I/O\\
Verifiable streaming state & 3,000/5\,s Kafka cap, dual RocksDB 30\,s/120\,s windows, \texttt{MERGE} tombstones & Exact dedup, net-0 cancel, \texttt{same query\_id} restart, explicit DLQ boundary\\
Coherent live serving & Immutable MongoDB generations, atomic swap, $O(40)$ online blend & Zero torn reads; \texttt{unified\_logreg} NDCG@10 = \textbf{0.422} (+9.1\%); 4.12M rows in 110\,s\\
\bottomrule
\end{tabular}
\end{center}
\endgroup

**Experimental scope:** Synthetic replay timestamps, single-host **4-core / 15 GiB** container budget, and live Control Room proofs without claiming multi-node horizontal scale.

::: notes
Thank the committee and offer to jump directly to any Backup slide (historical Parquet benchmarks, cache break-even, temporal split, Kubernetes topology, or pipeline.yaml parameters) during Q&A.
:::


## Backup: strict chronological split (zero leakage)

\phase{Backup · Supporting detail}
\begin{center}
\diagram{temporal-split}
\end{center}

`order_products__train` (**1.38M** rows, **131,209** users) is never touched during feature extraction, ALS fitting, graph construction, or ranker training.


## Backup: decoupled offline & online inference

\phase{Backup · Supporting detail}
\begin{center}
\diagram{inference}
\end{center}

Batch publishes **4.12M** rows (**206,209 x 20**) via `toLocalIterator()` (`5,000`-doc batches); FastAPI blends at most **40** candidates per request.


## Backup: event-time watermark & backpressure

\phase{Backup · Supporting detail}
\begin{center}
\diagram{backpressure}
\end{center}

Offset admission (`3,000 / 5 s`) protects executors during **2,000/s** bursts; only event-time watermark progression evicts RocksDB state.


## Backup: atomic generation publication flow

\phase{Backup · Supporting detail}
\begin{center}
\diagram{publication}
\end{center}

New generations are written completely and validated against compatible `model/graph/trend` versions before flipping one atomic pointer.


## Backup: historical Parquet join comparison (7.63x)

\phase{Backup · Supporting detail}
\begin{center}
\includegraphics[width=.84\linewidth,height=.48\textheight,keepaspectratio]{latex/figures/joins.pdf}
\end{center}

Pre-Iceberg plain-Parquet baseline (**32.43M** prior fact rows): Broadcast-Hash achieved **7.63x** median speedup (`2.304 s` vs `17.582 s`).


## Backup: historical Parquet pruning gap (22.25x)

\phase{Backup · Supporting detail}
\begin{center}
\includegraphics[width=.84\linewidth,height=.48\textheight,keepaspectratio]{latex/figures/pruning.pdf}
\end{center}

Without Iceberg manifests, date expressions scanned all plain-Parquet directories (`1.667 s` vs `0.075 s`). Iceberg `1.12.0` eliminates this automatically (`0.143 s`, **108.6x** less I/O).


## Backup: cache amortization break-even (n = 2)

\phase{Backup · Supporting detail}
\begin{center}
\includegraphics[width=.84\linewidth,height=.48\textheight,keepaspectratio]{latex/figures/cache.pdf}
\end{center}

Cold Parquet reuse (`0.088 s` vs `2.110 s`, **23.96x**) breaks even at **n = 2** identical uses; on containerized Iceberg, warm Linux OS page caches compress this gap.


## Backup: recency decay vs purchase frequency

\phase{Backup · Supporting detail}
\begin{center}
\includegraphics[width=.84\linewidth,height=.48\textheight,keepaspectratio]{latex/figures/recency.pdf}
\end{center}

With half-life **h = 5**, two recent purchases (B: orders 9, 10) outrank three older purchases (A: orders 2, 5, 9).


## Backup: Kubernetes single-host deployment

\phase{Backup · Supporting detail}
\begin{center}
\diagram{kubernetes}
\end{center}

Eight-pod Minikube manifest (`deploy/k8s/`) validates the identical decoupled topology in fixture mode on one host.


## Backup: single-source-of-truth parameters

\phase{Backup · Supporting detail}
\begingroup\small
\begin{center}
\begin{tabular}{@{}>{\raggedright\arraybackslash}p{0.34\linewidth}>{\raggedright\arraybackslash}p{0.25\linewidth}>{\raggedright\arraybackslash}p{0.34\linewidth}@{}}
\toprule
\textbf{Control (\texttt{config/pipeline.yaml})} & \textbf{Value} & \textbf{Owned boundary}\\
\midrule
Batch Spark (\texttt{profiles.full}) & 4 cores; 2$\times$1,536m; 24 parts & Sequential batch execution\\
Live streaming (\texttt{streaming.live}) & 2 cores; 2$\times$768m; 3,000/5\,s & Backpressure \& dual RocksDB\\
Ingestion \& Iceberg & 65,536 rows; \texttt{fanout=false} & Constant RAM; 1 writer/task\\
Stage-1 \& Graph bounds & 35/20/15/20; 96 edge parts & $\le$90/user; 238.4M-pair skew\\
Daemons (\texttt{compose.yaml}) & 512m Kafka/HDFS; 384m Spark & Zero OOM on 15\,GiB / 0\,B swap\\
\bottomrule
\end{tabular}
\end{center}
\endgroup


## Selected references

\phase{Backup · Supporting detail}

- Instacart. *The Instacart Online Grocery Shopping Dataset 2017.*
- Marz, N. and Warren, J. *Big Data: Principles and Best Practices of Scalable Realtime Data Systems.* Manning, 2015.
- Hu, Y., Koren, Y., and Volinsky, C. *Collaborative Filtering for Implicit Feedback Datasets.* IEEE ICDM, 2008.
- Page, L., Brin, S., Motwani, R., and Winograd, T. *The PageRank Citation Ranking.* Stanford InfoLab, 1999.
- Apache Spark 3.5.5 Structured Streaming & State Store Documentation; Apache Iceberg 1.12.0 Table & Maintenance Specification.
