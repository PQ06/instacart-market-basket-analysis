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
\includegraphics[width=.92\linewidth,height=.43\textheight,keepaspectratio]{latex/figures/project-overview.pdf}
\end{center}

- **Repeat & discovery:** Predict weekly staples (**59.0%**) from past orders while surfacing new products (**41.0%**) via ALS and co-purchase graphs.
- **Live trend awareness:** Detect sudden store-wide demand surges within minutes and promote rising items into every top-20 list.
- **Cold-start & low latency:** Serve new shoppers immediately from live trends and answer API requests in milliseconds without running Spark online.

::: notes
Before diving into the architecture, here is what our system does as a product. We build an online grocery recommendation system on the 33.82-million-row Instacart dataset. On the left, 59 percent of grocery purchases are repeat staples, while 41 percent are products a shopper has not bought before, so we need both personal history and discovery models. On the right, our system delivers four expected features: personalized staple prediction, new-item discovery, minute-level live trend detection, and instant cold-start lists for brand-new shoppers.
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
Start with a concrete scenario. A regular shopper buys milk every week, while on a hot afternoon bottled water suddenly surges across the store. Those two signals run on completely different clocks: weekly history describes one household over months, while a sudden surge describes the whole store over minutes. Our goal is to serve both in one top-20 recommendation list, even for a brand-new shopper with zero history.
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
Before picking any Big-Data tool, look closely at the dataset itself. Nearly 59 percent of purchases are repeat staples, so personal history is strong, yet it can never recommend a new product. Meanwhile, just 10 percent of products account for 81.4 percent of total volume. Supporting repeat habits, product discovery, and live store surges requires three separate workloads: historical aggregations, iterative collaborative and graph models, and real-time streaming.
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


## System architecture: Lambda + Apache Iceberg 1.12

\phase{3 · System architecture \& techniques}
\begin{center}
\diagram{architecture}
\end{center}

- **Lambda over pure Kappa:** 10-pass global ALS and 10-iteration PageRank require fixed batch snapshots, not unbounded streaming state.
- **Iceberg over plain Parquet:** Adds manifest file pruning, atomic `MERGE INTO` cancellations, and small-file compaction.
- **Strict 15 GiB host budget:** Explicit memory caps (**8.375 GiB** total nominal) keep full execution safely inside **15 GiB** with zero swap.

::: notes
We use a Lambda architecture backed by Apache Iceberg rather than a streaming-only Kappa design. Global matrix factorization and stationary PageRank iterate ten times over 32.4 million historical lines, which requires fixed batch snapshots on bounded memory. Pairing HDFS and Iceberg for batch with Kafka and RocksDB for streaming separates both clocks cleanly, while explicit memory caps prevent Linux OOM kills on our zero-swap host.
:::


## 1:1 mapping: each ML stage to its Big-Data control

\phase{3 · System architecture \& techniques}
\begingroup\footnotesize
\renewcommand{\arraystretch}{1.18}
\begin{center}
\begin{tabular}{@{}>{\raggedright\arraybackslash}p{0.23\linewidth}>{\raggedright\arraybackslash}p{0.31\linewidth}>{\raggedright\arraybackslash}p{0.40\linewidth}@{}}
\toprule
\textbf{ML / Product Stage} & \textbf{Scale \& Real-World Problem} & \textbf{Big-Data Core Control} \\
\midrule
\textbf{1. Ingestion \& history}\newline 33.8M order lines & $\sim$60 open Parquet writers (OOM) \& 142 MB full scans & \textbf{HDFS + Iceberg 1.12:} sorted clustered writes (1/task) \& 108.6$\times$ manifest pruning \\
\textbf{2. Feature \& KPI joins}\newline 32.4M fact $\times$ dims & 292 MB fact shuffle \& 433 MB memory/disk spill & \textbf{Spark SQL:} Broadcast-Hash join (7.10$\times$ faster, 6.1 KB shuffle, 0 B spill) \\
\textbf{3. ALS, Graph \& ranker}\newline 10.25B pairs \& 3.2M baskets & 238.4M skewed graph pairs \& leaked JVM RDDs & \textbf{Spark ML / Graph:} cap $\le$90/user, 96 graph partitions \& explicit RDD cleanup \\
\textbf{4. Live trends \& cancels}\newline bursts, dups, poison \& late & 3.3$\times$ traffic bursts, JVM state OOM \& stale cancels & \textbf{Kafka + RocksDB + Iceberg:} 3,000/5 s cap, off-heap state, DLQ \& tombstones \\
\textbf{5. Online Top-20 serving}\newline 4.12M recs + live trends & Driver OOM on export, partial reads \& full scans & \textbf{MongoDB + FastAPI:} atomic swap, indexed lookups (\texttt{IXSCAN}) \& $\le$40 blend \\
\bottomrule
\end{tabular}
\end{center}
\endgroup

::: notes
This table maps every ML product stage to the physical bottleneck it hits on 15 GiB RAM and the specific Big-Data control we built to solve it. Every component in our stack, from HDFS and Iceberg through Spark SQL, Spark ML, Kafka, RocksDB, and MongoDB, removes one concrete failure mode rather than adding complexity for its own sake.
:::


## Bounding ML: 10.25B pairs down to 90 per user

\phase{3 · System architecture \& techniques}
\begin{center}
\diagram{candidates}
\end{center}

- **No future leakage:** Features, ALS, co-purchase graph, and ranker train strictly on prior orders before the held-out basket.
- **552x smaller search space:** Stage-1 union (**35** personal + **20** ALS + **15** graph + **20** popular) caps Stage 2 at $\le$ **18.56M** pairs.
- **Partitioned iterative models:** PageRank runs on **96** source-key partitions; log-compressed ALS uses **16x16** distributed blocks.

::: notes
Before fitting our Stage-2 logistic ranker, we bound the computation in three ways. First, every feature and model uses strictly prior orders so no future label leaks backward. Second, our four-source Stage-1 union limits each shopper to at most 90 candidates, cutting 10.25 billion possible pairs down to 18.56 million. Third, we prune single-occurrence graph edges and repartition across 96 partitions for PageRank, while compressing ALS counts logarithmically across 16 by 16 blocks.
:::


## Fixing memory failures at full 33.82M-row scale

\phase{3 · System architecture \& techniques}
\begin{center}
\diagram{lakehouse-write}
\end{center}

- **Sorted clustered writes:** Sorting by day cuts open Iceberg writers from ~60 per executor to **1 per task**, fixing write OOMs.
- **Breaking long Spark DAGs:** Saving intermediate stages to HDFS Parquet replaces heavy wide RDD disk caching.
- **Freeing hidden Spark RDDs:** PySpark unpersist misses internal Scala RDDs inside ALS and PageRank; explicit cleanup freed **9** GraphX and **2** MLlib RDDs.

::: notes
Default Spark settings worked on small samples but crashed repeatedly at 33.82 million rows inside 1,536 MiB executors. Unsorted daily Iceberg writes held roughly 60 Parquet buffers open at once until we switched to sorted clustered writes with one writer per task. We also saved wide stage outputs to HDFS Parquet instead of caching wide RDDs, and explicitly released 9 GraphX and 2 MLlib internal Scala RDDs that normal DataFrame unpersist leaves behind.
:::


## Speed layer: detecting bursts with bounded state

\phase{3 · System architecture \& techniques}
\begin{center}
\includegraphics[width=.88\linewidth,height=.45\textheight,keepaspectratio]{latex/figures/demand-patterns.pdf}
\end{center}

- **Separating bursts from steady sales:** Comparing **30 s** vs.\ **120 s** counts scores a sharp burst at **4.567** vs.\ **0.419** on equal volume.
- **Keeping state off the JVM heap:** Each event updates **12** sliding panes (120 s / 10 s); RocksDB stores that state off-heap inside **768 MiB**.
- **Absorbing 3.3x traffic spikes:** Capping Kafka reads at **3,000 events / 5 s** lets bursts wait safely in Kafka without crashing Spark.

::: notes
In the speed layer, raw 2-minute volume cannot tell a sudden surge from steady background sales. Comparing a 30-second short window against a 120-second long window gives a 10.9-times contrast on identical volume. Because a 120-second window sliding every 10 seconds updates 12 overlapping panes per event, we store streaming state off-heap in RocksDB and cap Kafka reads at 3,000 events per 5-second trigger so burst traffic queues safely in Kafka.
:::


## Handling bad data, crashes, and cancellations

\phase{3 · System architecture \& techniques}
\begin{center}
\diagram{lakehouse-acid}
\end{center}

- **Bad JSON and worker crashes:** Corrupt records go to a dead-letter topic (DLQ); Spark checkpoints keep deduplication state after restarts.
- **Two-layer cancellation handling:** Cancels inside an open **120 s** window subtract to zero; late cancels write durable Iceberg `MERGE INTO` tombstones.
- **Time-travel audits and compaction:** `VERSION AS OF` checks cancelled rows; compaction merges small HDFS files while saved offsets make retries safe.

::: notes
Real streams face corrupt payloads, duplicates, worker crashes, and cancellations arriving after a window closes. Corrupt records are sent to a dead-letter topic, while Structured Streaming checkpoints recover deduplication state and query continuity after a kill-restart. For cancellations, in-window pairs cancel out to zero in RocksDB, whereas late cancellations are written into Iceberg as permanent tombstones so replayed purchases can never bring back a cancelled line.
:::


## Serving layer: fast, safe updates without Spark

\phase{3 · System architecture \& techniques}
\begin{center}
\diagram{user-freshness}
\end{center}

- **No half-updated results:** Batch writes **4.12M** records into a staging collection, builds indexes, then swaps it atomically in MongoDB.
- **Fast indexed reads:** FastAPI reads at most **40** precomputed items via MongoDB indexes (`IXSCAN`) and blends them ($\alpha\hat{s}+\beta\widehat{\mathrm{PR}}+\gamma\hat{T}$).
- **Returning and new shoppers:** Returning shoppers blend history, graph, and trends (0.5 / 0.2 / 0.3); new shoppers get live trends (0 / 0 / 1).

::: notes
Online serving never launches a Spark job. Batch writes all 4.12 million recommendations into a staging collection in 5,000-document batches, builds and verifies the compound B-tree index, promotes it via an atomic MongoDB rename, and flips a readiness flag. At request time, FastAPI runs indexed IXSCAN lookups to blend at most 20 personal items and 20 trending items, so store surges shift rankings within seconds.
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
3. **Tab 3 · Lakehouse ACID:** Sync Kafka into Iceberg, inspect **`VERSION AS OF`** cancel tombstones, and run **small-file compaction**.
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


## Five independent fault boundaries

\phase{Appendix · Reference}
\begingroup\footnotesize
\renewcommand{\arraystretch}{1.25}
\begin{center}
\begin{tabular}{@{}>{\raggedright\arraybackslash}p{0.22\linewidth}>{\raggedright\arraybackslash}p{0.34\linewidth}>{\raggedright\arraybackslash}p{0.37\linewidth}@{}}
\toprule
\textbf{Fault Boundary} & \textbf{Recovery Mechanism} & \textbf{Verified Guarantee} \\
\midrule
\textbf{Process / Pod Restart} & Container recreated with a new process ID & Does \textbf{not} prove stream checkpoint continuity \\
\textbf{Spark Checkpoint} & Committed Kafka offsets + RocksDB state & Same query continues (520 unique, 20 duplicates ignored) \\
\textbf{Kafka DLQ Quarantine} & Driver re-reads corrupt payload offset range & Documented at-most-once if driver crashes mid-batch \\
\textbf{Iceberg Lakehouse} & ACID snapshots + cancel tombstones & Idempotent \texttt{MERGE INTO} converges safely on replay \\
\textbf{MongoDB Serving} & Validated staged collection + readiness flag & Atomic collection rename with no partial reads \\
\bottomrule
\end{tabular}
\end{center}
\endgroup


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
