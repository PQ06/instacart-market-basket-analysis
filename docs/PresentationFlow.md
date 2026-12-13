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

## The problem: two clocks in one grocery cart

\phase{1 · Problem \& use-case}
\begin{center}
\diagram{two-clocks}
\end{center}

- **Warm shoppers:** Weekly habits change slowly across months of past orders.
- **Live store surges:** Sudden demand spikes emerge within minutes and matter to both warm and brand-new shoppers.
- **Core goal:** Combine both signals in one top-20 list without retraining batch models every minute.

::: notes
Start with a simple story. Imagine a shopper who buys milk every week. On a hot afternoon, bottled water suddenly surges across the store. Those two signals live on completely different clocks: weekly history describes one household over months, while a sudden surge describes the whole store over minutes. Our goal is to serve both cleanly in one top-20 recommendation list, even for a brand-new shopper with zero history.
:::


## Data characteristics: why one model is not enough

\phase{2 · Data \& problem characteristics}
\begin{center}
\includegraphics[width=.84\linewidth,height=.45\textheight,keepaspectratio]{latex/figures/product-concentration.pdf}
\end{center}

- **Scale:** **33.82M** purchase lines across **206,209** households and **49,688** products.
- **Skewed habits:** **58.97%** are reorders and the top **10%** of items drive **81.4%** of volume.
- **Hidden expansion:** Just **9.4%** of baskets (>20 items) create **47.7%** of all **238.4M** co-purchase pairs.

::: notes
Before choosing any Big-Data tool, look at what the data actually looks like. Nearly 59% of purchases are repeat staples, so personal history is strong—but it cannot discover new items. Meanwhile, the top 10% of products dominate 81% of volume, and large baskets create massive quadratic pair explosion. Supporting repeat habits, long-tail discovery, and live surges forces three different workloads: historical features, iterative ALS and graph algorithms, and real-time streaming.
:::


## 1:1 mapping: ML workflow to Big-Data controls

\phase{3 · Techniques \& why they fit}
\begin{center}
\diagram{scaling-wall}
\end{center}

- Every ML product requirement triggers a concrete physical bottleneck at **33.82M** rows on **15 GiB RAM (0 B swap)**.
- Each distributed component in our stack solves one specific failure mode rather than adding complexity for its own sake.

::: notes
This slide is the bridge between our ML product and our Big-Data stack. Read left to right: storing 33.8M daily events hits Parquet writer OOMs and full scans, which Iceberg solves. Scoring 10.25 billion user-item pairs and 238 million graph pairs blows up memory, which candidate bounding, broadcast joins, and 96 graph partitions solve. Live bursts and cancellations overwhelm naive streams, which Kafka backpressure, RocksDB, and Iceberg tombstones solve. Finally, serving 4.12M recommendations safely requires staged atomic MongoDB swaps.
:::


## Why Lambda + Apache Iceberg fits this workload

\phase{3 · Techniques \& why they fit}
\begin{center}
\diagram{architecture}
\end{center}

- **Why Lambda (not pure Kappa):** 10-pass global ALS and 10-iteration PageRank require immutable batch snapshots, not unbounded stream state.
- **Why Iceberg (not plain Parquet):** Adds manifest-level pruning, atomic `MERGE INTO` cancellations, and small-file compaction.
- **Bounded host:** Explicit container caps (**8.375 GiB** nominal) keep full execution safely inside **15 GiB** with zero swap.

::: notes
Why choose Lambda plus Iceberg instead of a streaming-only Kappa design? Because global matrix factorization and stationary PageRank iterate over 32.4 million historical lines—keeping exact global state inside a stream is impractical on bounded memory. Pairing HDFS and Apache Iceberg for batch with Kafka and RocksDB for streaming isolates both clocks cleanly, while explicit memory caps across every daemon prevent Linux OOM kills on our zero-swap host.
:::


## Batch & Lakehouse: bounding scale & preventing OOMs

\phase{3 · Techniques \& why they fit}
\begin{center}
\diagram{lakehouse-write}
\end{center}

- **Candidate bounding:** Stage-1 union (**90** items/user) cuts **10.25B** possible pairs down to $\le$ **18.56M** before ranking.
- **Sorted clustered writes:** Repartitioning by day drops open writers from ~60/executor to **1/task**, fixing ingest OOMs.
- **JVM lifecycle hygiene:** Staging wide DAGs to Parquet and releasing leaked MLlib/GraphX RDDs (**9+2** freed) stabilizes memory.

::: notes
At toy scale, default Spark runs fine. At 33.82 million rows inside 1,536 MiB executors, three things broke. First, we capped Stage-1 retrieval at 90 candidates per user so feature joins stay under 18.56 million pairs instead of 10.25 billion. Second, unsorted daily Iceberg writes opened ~60 Parquet buffers and crashed with heap OOM; sorting with Iceberg's clustered writer dropped that to 1 writer per task. Third, DataFrame unpersist ignores internal Scala RDDs cached by ALS and GraphX, so we explicitly free them on scope exit.
:::


## Speed layer & Lakehouse ACID: bursts & cancellations

\phase{3 · Techniques \& why they fit}
\begin{center}
\diagram{lakehouse-acid}
\end{center}

- **Bounded stream state:** Kafka admission (**3,000 / 5 s**) absorbs bursts; one signed **30 s / 120 s** RocksDB operator (**12** panes/SKU) keeps state off-heap.
- **Dual cancellation model:** Matched pairs cancel to zero inside open windows; late cancels persist as durable Iceberg tombstones.
- **ACID maintenance:** `VERSION AS OF` verifies snapshot diffs; compaction merges small HDFS files while retries stay idempotent.

::: notes
A real streaming store faces bursts, duplicates, poison records, and cancellations. We cap Kafka ingestion at 3,000 offsets per 5-second trigger and fold both 30-second and 120-second signed counts into one off-heap RocksDB operator so JVM heaps stay calm. Crucially, cancellations need two homes: inside the open 120-second window, +1 and -1 sum to zero; after a window closes, Iceberg MERGE INTO writes a durable cancellation tombstone so replayed purchases can never resurrect a cancelled order line.
:::


## Serving layer: atomic updates & indexed reads

\phase{3 · Techniques \& why they fit}
\begin{center}
\diagram{user-freshness}
\end{center}

- **Zero torn reads:** Batch validates complete staging collections before an atomic MongoDB rename and readiness flip.
- **Zero Spark at request time:** Compound B-tree `IXSCAN` lookups blend at most **40** candidates ($\alpha\hat{s}+\beta\widehat{\mathrm{PR}}+\gamma\hat{T}$).
- **Warm & cold support:** Warm shoppers blend history + graph + trends (`0.5 / 0.2 / 0.3`); new shoppers get live trends (`0 / 0 / 1`).

::: notes
Online serving never triggers a Spark job. Batch publishes all 4.12 million recommendations into a staging collection, builds and validates the compound B-tree index, promotes it via atomic rename, and flips a readiness gate. At request time, FastAPI reads at most 20 personal items and 20 trending items via indexed IXSCAN lookups—so a store surge shifts recommendations within seconds while batch models remain untouched.
:::


## Real systems results on Apache Iceberg 1.12.0

\phase{4 · Real observed results \& live proof}
\begin{center}
\includegraphics[width=.92\linewidth,height=.45\textheight,keepaspectratio]{latex/figures/iceberg-benchmarks.pdf}
\end{center}

- **Broadcast join:** **7.10x faster** (`16.12 s` $\rightarrow$ `2.27 s`), removing **292 MB** fact shuffle and **433 MB** spill on identical outputs.
- **Iceberg manifest pruning:** **108.6x less I/O** (`141.9 MB` $\rightarrow$ `1.31 MB`, `67` $\rightarrow$ `3` tasks), eliminating plain Parquet's date-filter penalty.
- **Full-scale stability:** **9,170** batch tasks, **0** failures, **9.7 GiB** peak RAM (**6.6 GiB** live). *(At 795K rows, broadcast gave no gain.)*

::: notes
Now look at the real numbers on our full cluster, all verified with SHA-256 identical outputs. Broadcasting small dimension tables cuts join time 7.10x by eliminating 292 MB of shuffle and 433 MB of spill—whereas on a smaller 795K-row test broadcast gave zero speedup, proving why physical plans must be measured at scale. On the right, Iceberg manifests prune 64 of 67 data files before opening a single Parquet footer. Across the full 33.82M-row run, all 9,170 tasks finished with zero failures inside 9.7 GiB peak RAM.
:::


## Real recommendation quality & discovery results

\phase{4 · Real observed results \& live proof}
\begin{center}
\includegraphics[width=.90\linewidth,height=.45\textheight,keepaspectratio]{latex/figures/subgroups.pdf}
\end{center}

- **Multi-signal lift:** Stage-2 10-feature fusion reaches **0.422 NDCG@10** (**+9.1%** over personal frequency; **0.542** on reorders).
- **Long-tail discovery:** On unseen items, ALS matches global popularity (`0.0265` vs.\ `0.0262`) across **226x more products** (**2,264** vs.\ **10**).
- **Honest trade-off:** Offline 5-arm ablation uses historical popularity as a static trend proxy; live surge lift requires online A/B testing.

::: notes
Do these Big-Data pipelines actually improve the recommendation product? On 131,209 held-out shoppers, fusing all ten features lifts overall NDCG@10 by 9.1% over personal frequency and reaches 0.542 on reordered staples. Even more clearly, personal frequency collapses on items a user has never bought before, while ALS matches global popularity's accuracy across 226 times more distinct products. That validates why investing in ALS and graph infrastructure pays off.
:::


## Live 4-Tab Control Room walkthrough

\phase{4 · Real observed results \& live proof}

\vspace{0.35em}

1. **Tab 1 · Compute \& Plans:** Compare Iceberg join/scan plans and fair **Spark vs.\ Pandas** total RSS under an equal **2,048 MiB** cap.
2. **Tab 2 · Stream \& Recovery:** Run **660** dirty/dup records, **400** cancel pairs, a **12.2K** burst, and a **kill-restart** (query identity + 20 replays suppressed).
3. **Tab 3 · Lakehouse ACID:** Sync Kafka into Iceberg, inspect **`VERSION AS OF`** cancellation tombstones, and run **small-file compaction**.
4. **Tab 4 · Lambda Serving:** Run the 30-call MongoDB **`IXSCAN`** probe and inject a **+1,000** surge to shift warm and Cold User **999999999** ranks.

\vspace{0.45em}
\sources{Shared-cluster admission control reserves 2 cores for streaming + 2 cores for ad-hoc jobs (HTTP 409 Conflict prevents overlapping runs).}

::: notes
Now let us switch live to the browser and walk through all four Control Room tabs in sequence: physical plans and fair RSS, streaming resilience and checkpoint recovery, Iceberg ACID time-travel and compaction, and live MongoDB IXSCAN serving under a +1,000-event demand surge.
:::


## Conclusion: respecting the real unit of work

\phase{5 · Conclusion}

\vspace{0.35em}

- **Start from data skew, not raw row counts:** One basket line explodes into dozens of graph pairs; one stream event spans **12** sliding panes.
- **Bound work before adding hardware:** Candidate capping ($\le 90$), clustered writers (**1/task**), and RDD cleanup keep **33.82M** rows inside **15 GiB**.
- **Verify physical plans at scale:** Broadcast won **7.10x** at 32.4M rows after failing at 795K; Iceberg manifests cut 7-day I/O **108.6x**.
- **Separate every state owner:** Container restart $\neq$ checkpoint recovery $\neq$ Kafka lag drain $\neq$ Iceberg tombstone $\neq$ atomic serving swap.

\vspace{0.45em}
\sources{Scope: deterministic synthetic replay timestamps on one 4-core / 15 GiB host; every control scales directly to multi-node YARN/K8s clusters.}

::: notes
To conclude: the core Big-Data lesson from this project is respecting the real unit of work. Counting input rows hides quadratic graph pairs, 12 overlapping stream panes, and 60 open Parquet writers. By bounding expansion early, validating physical plans at real scale, and isolating each state owner cleanly, our full 33.82M-row Lambda and Iceberg pipeline runs deterministically inside 15 GiB with zero failures. Thank you—happy to take questions.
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


## Backup: quadratic basket-to-pair skew

\phase{Backup · Supporting detail}
\begin{center}
\includegraphics[width=.86\linewidth,height=.48\textheight,keepaspectratio]{latex/figures/basket-expansion.pdf}
\end{center}

Baskets larger than 20 items are only **9.4%** of orders but generate **47.7%** of all **238.43M** raw co-purchase pairs.


## Backup: dual-horizon streaming burst contrast

\phase{Backup · Supporting detail}
\begin{center}
\includegraphics[width=.88\linewidth,height=.48\textheight,keepaspectratio]{latex/figures/demand-patterns.pdf}
\end{center}

Identical 120-second volume ($C_l=20$) yields **4.567** for a 30-second burst vs.\ **0.419** for dispersed demand inside one RocksDB operator.


## Backup: 4-model overall & 5-arm weight sensitivity

\phase{Backup · Supporting detail}
\begin{center}
\includegraphics[width=.94\linewidth,height=.49\textheight,keepaspectratio]{latex/figures/model-ablation.pdf}
\end{center}

Offline ablation substitutes historical global popularity as a static trend proxy; live trend lift requires online causal testing.


## Backup: strict chronological split (zero leakage)

\phase{Backup · Supporting detail}
\begin{center}
\diagram{temporal-split}
\end{center}

The official held-out evaluation split (**1.38M** rows, **131,209** users) is never touched during feature extraction, ALS, graph, or ranker training.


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
