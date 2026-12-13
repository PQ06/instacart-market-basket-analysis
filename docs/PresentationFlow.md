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

- **Warm shoppers:** Weekly grocery habits shift slowly across months of historical orders.
- **Live store surges:** Sudden demand spikes emerge within minutes and matter to both warm and brand-new shoppers.
- **Engineering goal:** Blend both clocks inside one top-20 list without retraining batch models every minute.

::: notes
Start with a simple story. A regular shopper buys milk every week, while on a hot afternoon bottled water suddenly surges across the store. Those two signals live on completely different clocks: weekly history describes one household over months, while a sudden surge describes the whole store over minutes. Our goal is to serve both cleanly in one top-20 recommendation list, even for a brand-new shopper with zero purchase history.
:::


## Data skew: 59% reorders & 81% head volume

\phase{2 · Data \& problem characteristics}
\begin{center}
\includegraphics[width=.84\linewidth,height=.46\textheight,keepaspectratio]{latex/figures/product-concentration.pdf}
\end{center}

- **Full scale:** **33.82M** purchase lines across **206,209** households and **49,688** distinct products.
- **Heavy repeat & head skew:** **58.97%** of purchases are reorders, and the top **10%** of SKUs drive **81.4%** of volume.
- **Why one heuristic fails:** Personal history predicts staples well, but collaborative filtering, graph structure, and live trends are required for discovery and cold shoppers.

::: notes
Before choosing any Big-Data tool, look closely at the dataset itself. Nearly 59 percent of purchases are repeat staples, so personal history is strong, yet it can never discover a new product. Meanwhile, just 10 percent of products account for 81.4 percent of total volume. Supporting repeat habits, long-tail discovery, and sudden store surges forces three distinct workloads: historical aggregations, iterative collaborative and graph modeling, and real-time stream processing.
:::


## Hidden quadratic skew: large baskets dominate pairs

\phase{2 · Data \& problem characteristics}
\begin{center}
\includegraphics[width=.86\linewidth,height=.46\textheight,keepaspectratio]{latex/figures/basket-expansion.pdf}
\end{center}

- **Quadratic pair blowup:** Just **9.4%** of baskets (>20 items) generate **47.7%** of all **238.43M** raw co-purchase pairs.
- **Dense scoring wall:** Scoring every household against every SKU would materialize **10.25B** user-product pairs (>800 GB for 10 features).
- **Key insight:** Input row counts hide the real compute unit; Big-Data controls must bound quadratic expansion before training.

::: notes
Row count alone is misleading in grocery analytics. A basket of m products emits m times (m minus 1) over 2 co-purchase pairs. Across 3.21 million prior baskets, the largest 9.4 percent of orders generate nearly half of all 238.43 million raw pairs, creating severe shuffle skew. Even worse, scoring all 206,209 users against all 49,688 products would produce 10.25 billion rows. That physical reality drives every systems choice that follows.
:::


## Why Lambda + Apache Iceberg fits this workload

\phase{3 · Techniques \& why they fit}
\begin{center}
\diagram{architecture}
\end{center}

- **Why Lambda (not pure Kappa):** 10-pass global ALS and 10-iteration PageRank need immutable batch snapshots, not unbounded stream state.
- **Why Iceberg (not plain Parquet):** Adds manifest-level pruning, atomic `MERGE INTO` cancellations, and small-file compaction.
- **Bounded host:** Explicit container caps (**8.375 GiB** nominal) keep full-scale execution safely inside **15 GiB** with zero swap.

::: notes
Why choose Lambda plus Apache Iceberg instead of a streaming-only Kappa design? Because global matrix factorization and stationary PageRank iterate ten times over 32.4 million historical lines, so maintaining exact global iterative state inside a stream is impractical on bounded memory. Pairing HDFS and Iceberg for batch with Kafka and RocksDB for streaming isolates both clocks cleanly, while explicit container caps prevent kernel OOM kills on our zero-swap host.
:::


## 1:1 mapping: each ML stage to its Big-Data control

\phase{3 · Techniques \& why they fit}
\begingroup\footnotesize
\renewcommand{\arraystretch}{1.18}
\begin{center}
\begin{tabular}{@{}>{\raggedright\arraybackslash}p{0.23\linewidth}>{\raggedright\arraybackslash}p{0.31\linewidth}>{\raggedright\arraybackslash}p{0.40\linewidth}@{}}
\toprule
\textbf{ML / Product Stage} & \textbf{Scale \& Real-World Hazard} & \textbf{Big-Data Core Control} \\
\midrule
\textbf{1. Ingestion \& History}\newline 33.8M order lines & $\sim$60 open Parquet writers (OOM) \& 142 MB unpruned scans & \textbf{HDFS + Iceberg 1.12:} clustered writer (1/task) \& 108.6$\times$ manifest pruning \\
\textbf{2. Feature \& KPI Joins}\newline 32.4M fact $\times$ dims & 292 MB fact shuffle \& 433 MB memory/disk spill & \textbf{Spark SQL:} Broadcast-Hash join (7.10$\times$ faster, 6.1 KB shuffle, 0 B spill) \\
\textbf{3. ALS, Graph \& Ranker}\newline 10.25B pairs \& 3.2M baskets & 238.4M skewed graph pairs \& leaked MLlib/GraphX RDDs & \textbf{Spark ML / Graph:} $\le$90/user cap, 96 edge partitions \& scope RDD release \\
\textbf{4. Live Trends \& Cancels}\newline bursts, dups, poison \& late & 3.3$\times$ burst backlog, JVM state OOM \& resurrected cancels & \textbf{Kafka + RocksDB + Iceberg:} 3,000/5 s cap, 12-pane state, DLQ \& tombstones \\
\textbf{5. Online Top-20 Serving}\newline 4.12M recs + live trends & Driver collect blowup, torn reads \& full collection scans & \textbf{MongoDB + FastAPI:} atomic rename, compound \texttt{IXSCAN} \& $\le$40 blend \\
\bottomrule
\end{tabular}
\end{center}
\endgroup

::: notes
This table gives the exact 1-to-1 mapping from every ML product stage to the physical bottleneck it hits on 15 GiB RAM and the specific Big-Data control we built for it. Every component in our stack, from HDFS and Iceberg through Spark SQL, Spark ML, Kafka, RocksDB, and MongoDB, exists to eliminate one concrete failure mode rather than adding complexity for its own sake.
:::


## Bounding ML: 10.25B pairs down to 90 per user

\phase{3 · Techniques \& why they fit}
\begin{center}
\diagram{candidates}
\end{center}

- **Strict chronological split:** Features, ALS, graph, and ranker train strictly on prior history with zero leakage into the held-out basket.
- **552x candidate cut:** Stage-1 union (**35** personal + **20** ALS + **15** graph + **20** popular) caps Stage-2 assembly to $\le$ **18.56M** pairs.
- **Distributed model bounds:** GraphFrames PageRank runs on **96** source-key partitions; log-compressed ALS uses **16x16** distributed blocks.

::: notes
Before fitting our Stage-2 logistic ranker, we bound the compute graph in three ways. First, every feature and model uses strictly prior orders so no future label leaks backward. Second, our four-source Stage-1 union caps each shopper to at most 90 candidates, cutting 10.25 billion possible pairs down to 18.56 million. Third, we prune single-occurrence graph edges and repartition across 96 partitions for PageRank, while compressing ALS counts logarithmically across 16 by 16 blocks.
:::


## Batch & Lakehouse OOM scars we fixed at scale

\phase{3 · Techniques \& why they fit}
\begin{center}
\diagram{lakehouse-write}
\end{center}

- **Clustered sorted writes:** Repartitioning and sorting by day drops open Iceberg writers from ~60/executor to **1/task**, fixing ingest OOMs.
- **HDFS Parquet lineage cuts:** Materializing stage outputs to HDFS breaks long Catalyst DAGs without disk-only wide RDD caching.
- **JVM backend RDD hygiene:** Scoping ALS and PageRank frees **9** GraphX and **2** MLlib leaked Scala RDDs that DataFrame unpersist misses.

::: notes
Default Spark settings ran fine on small samples but crashed repeatedly at 33.82 million rows inside 1,536 MiB executors. Unsorted daily Iceberg writes held roughly 60 Parquet buffers open at once until we switched to sorted clustered writes with one writer per task. We also replaced wide RDD caching with Parquet staging and discovered that PySpark unpersist does not release internal Scala RDDs registered by ALS and GraphX, so we reclaim all 9 GraphX and 2 MLlib RDDs deterministically on scope exit.
:::


## Speed layer: dual-horizon bursts & 12-pane RocksDB

\phase{3 · Techniques \& why they fit}
\begin{center}
\includegraphics[width=.88\linewidth,height=.45\textheight,keepaspectratio]{latex/figures/demand-patterns.pdf}
\end{center}

- **Dual-horizon contrast:** One signed **30 s / 120 s** operator scores a sharp burst at **4.567** vs.\ **0.419** for dispersed demand on equal volume.
- **Off-heap RocksDB state:** Each event spans **12** sliding panes (120 s / 10 s); off-heap RocksDB prevents JVM GC stalls inside **768 MiB**.
- **Kafka admission control:** Capping triggers at **3,000 offsets / 5 s** absorbs **3.3x** bursts cleanly (Kafka lag grows, state stays bounded).

::: notes
In the speed layer, raw 2-minute volume cannot tell a sudden flash surge from steady background sales. Folding a 30-second short window and a 120-second long window into one signed operator gives a 10.9-times contrast on identical volume. Because a 120-second window with a 10-second slide fans every event into 12 overlapping panes, we store streaming state off-heap in RocksDB and cap Kafka ingestion at 3,000 offsets per 5-second trigger so burst traffic queues safely in Kafka without bloating executor memory.
:::


## Fault isolation & Lakehouse ACID reconciliation

\phase{3 · Techniques \& why they fit}
\begin{center}
\diagram{lakehouse-acid}
\end{center}

- **Dirty inputs & recovery:** Shared-schema DLQ isolates poison JSON (at-most-once); checkpoints preserve query identity and dedup across restarts.
- **Dual cancellation model:** Matched pairs cancel to zero inside open **120 s** windows; late cancels write durable Iceberg `MERGE INTO` tombstones.
- **ACID maintenance:** `VERSION AS OF` verifies snapshot diffs; compaction merges small HDFS files while idempotent offset bookmarks guard retries.

::: notes
Real streams face poison payloads, duplicates, worker crashes, and cancellations arriving after a window closes. Corrupt records are routed to a dead-letter topic, while Structured Streaming checkpoints recover deduplication state and query identity after a kill-restart. For cancellations, in-window pairs cancel out to zero in RocksDB, whereas late cancellations are merged into Iceberg as terminal tombstones so replayed purchases can never resurrect a cancelled line.
:::


## Serving layer: atomic MongoDB rename & IXSCAN

\phase{3 · Techniques \& why they fit}
\begin{center}
\diagram{user-freshness}
\end{center}

- **Zero torn reads:** Batch writes **4.12M** docs in **5,000**-doc staged chunks, builds indexes, and promotes via lease-locked atomic rename + readiness gate.
- **Zero Spark at request time:** FastAPI blends at most **40** candidates ($\alpha\hat{s}+\beta\widehat{\mathrm{PR}}+\gamma\hat{T}$) using compound B-tree `IXSCAN` lookups.
- **Warm & cold freshness:** Warm shoppers blend history, graph, and trends (0.5 / 0.2 / 0.3); new shoppers receive live store surges (0 / 0 / 1).

::: notes
Online serving never launches a Spark job. Batch writes all 4.12 million recommendations into a staging collection in 5,000-document batches, builds and validates the compound B-tree index, promotes it via an atomic MongoDB rename under a publication lease, and flips the readiness gate. At request time, FastAPI executes indexed IXSCAN lookups to blend at most 20 personal items and 20 trending items, letting store surges shift top-20 rankings within seconds.
:::


## Real systems results on Apache Iceberg 1.12.0

\phase{4 · Real observed results \& live proof}
\begin{center}
\includegraphics[width=.92\linewidth,height=.45\textheight,keepaspectratio]{latex/figures/iceberg-benchmarks.pdf}
\end{center}

- **Broadcast-Hash join:** **7.10x faster** (16.12 s $\rightarrow$ 2.27 s), removing **292 MB** fact shuffle and **433 MB** spill on identical outputs.
- **Iceberg manifest pruning:** **108.6x less I/O** (141.9 MB $\rightarrow$ 1.31 MB, 67 $\rightarrow$ 3 tasks), closing plain Parquet's date-filter penalty.
- **Scale rigor & stability:** At 795K rows broadcast gave no gain; full **33.82M**-row run finished **9,170** tasks, **0** failures, **9.7 GiB** peak RAM.

::: notes
Here are the live measurements on our Iceberg 1.12.0 cluster, all verified with SHA-256 identical outputs across three runs. Broadcasting small catalog dimensions cuts join runtime 7.10 times by removing 292 megabytes of fact shuffle and 433 megabytes of spill, whereas at 795K rows broadcast gave no gain at all. On the right, Iceberg's manifest evaluator prunes 64 of 67 data files before opening a single Parquet footer. Across the full batch pipeline, all 9,170 Spark tasks succeeded with zero failures inside 9.7 GiB peak RAM.
:::


## Real recommendation quality & discovery results

\phase{4 · Real observed results \& live proof}
\begin{center}
\includegraphics[width=.90\linewidth,height=.45\textheight,keepaspectratio]{latex/figures/subgroups.pdf}
\end{center}

- **Multi-signal lift:** Stage-2 10-feature fusion reaches **0.422 NDCG@10** (**+9.1%** over personal frequency; **0.542** on reorders).
- **Long-tail discovery:** On unseen items, ALS matches global popularity (0.0265 vs.\ 0.0262) across **226x more products** (2,264 vs.\ 10).
- **Honest evaluation scope:** Offline 5-arm ablation uses historical popularity as a static trend proxy; live surge lift requires online A/B testing.

::: notes
To confirm the distributed pipeline also improves the recommendation product, we evaluated all 131,209 held-out shoppers chronologically. Fusing all ten features improves NDCG@10 by 9.1 percent over personal frequency and reaches 0.542 on repeat staples. On never-before-bought items, personal frequency drops to zero while ALS matches global popularity's accuracy across 226 times more distinct products, confirming that the collaborative and graph infrastructure delivers real discovery value.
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
Let us now switch live to the browser Control Room and execute all four tabs in order: physical plans and fair RSS under equal memory caps, streaming resilience and checkpoint recovery, Iceberg ACID time-travel and compaction, and live MongoDB IXSCAN serving under a +1,000-event demand surge.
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
To wrap up: the central Big-Data lesson from this project is respecting the real unit of work. Raw row counts hide quadratic graph pairs, 12 overlapping stream panes, and 60 open Parquet writers. By bounding expansion early, validating physical execution plans at real scale, and separating each state owner cleanly, our full 33.82M-row Lambda and Iceberg pipeline runs deterministically inside 15 GiB with zero failures. Thank you, and we welcome your questions.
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
