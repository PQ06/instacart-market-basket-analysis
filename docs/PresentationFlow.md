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

## Two clocks, one grocery cart

\phase{1 · Problem \& workload-to-systems map}
\begin{center}
\diagram{two-clocks}
\end{center}

Reconciling **33.82M** historical basket lines with minute-level store surges inside **4 cores, 15 GiB RAM, 0 B swap**.

::: notes
Imagine a shopper who buys milk every week. This afternoon, bottled water suddenly surges across the store. Those two signals belong to different populations and different clocks: weekly history describes one household, while live demand describes the store. Our project is a big-data systems design that combines both cleanly on a bounded 4-core, 15 GiB host with zero swap.
:::


## 33.82M rows: 59% reorders & 81% head skew

\phase{1 · Problem \& workload-to-systems map}
\begin{center}
\includegraphics[width=.86\linewidth,height=.48\textheight,keepaspectratio]{latex/figures/product-concentration.pdf}
\end{center}

Repeat staples (**59.0%**) and skewed head volume (**81.4%** in top **10%**) demand tabular history, iterative ML/graph, and live streaming.

\sources{Full prior profile: 32.43M prior lines (206,209 users, 49,688 SKUs) + 1.38M held-out train lines (131,209 labeled users).}

::: notes
Why not use a single simple heuristic? Nearly 59% of purchases are reorders, so personal frequency is a strong baseline. At the same time, 10% of products drive 81% of volume. Serving habits, long-tail discovery, and sudden surges forces three distinct compute workloads onto the same platform.
:::


## Workload-to-infrastructure mapping

\phase{1 · Problem \& workload-to-systems map}
\begin{center}
\diagram{scaling-wall}
\end{center}

Every distributed layer solves one concrete physical bottleneck measured on the **33.82M**-row workload.

::: notes
Walk left to right across the four rows in 20 seconds: HDFS + Iceberg handle immutable partitioned storage and ACID snapshots; Spark handles bounded batch joins, ALS, and PageRank; Kafka + Structured Streaming absorb bursts with watermarked RocksDB state; MongoDB serves indexed top-20 lists without touching Spark at request time.
:::


## Lambda + Iceberg inside a 15 GiB budget

\phase{2 · Bounded batch \& lakehouse engineering}
\begin{center}
\diagram{architecture}
\end{center}

Explicit daemon ceilings (**8.375 GiB** nominal cap) hold full-scale execution to **9.7 GiB peak** and **6.6 GiB steady live RAM**.

::: notes
Default JVM heaps across HDFS, Kafka, and Spark exceed 5 GiB before a single executor starts, causing instant Linux OOM kills when swap is zero. Bounding every daemon explicitly lets all 9,170 full-scale batch tasks finish with zero failures and comfortable RAM headroom.
:::


## Why fuse signals: +9.1% accuracy & 226x discovery

\phase{2 · Bounded batch \& lakehouse engineering}
\begin{center}
\includegraphics[width=.92\linewidth,height=.48\textheight,keepaspectratio]{latex/figures/subgroups.pdf}
\end{center}

Stage-2 fusion reaches **0.422 NDCG@10** (**+9.1%** over frequency); ALS matches popularity on unseen items across **226x** more SKUs (**2,264** vs **10**).

\sources{Official 131,209-user holdout (K=10; ROC-AUC 0.846; reorder Recall@20 0.748). Offline 5-arm ablation uses historical popularity as a static trend proxy.}

::: notes
Look at the two panels together. On reordered staples, our 10-feature Stage-2 logistic ranker reaches 0.542 and lifts overall NDCG@10 by 9.1% over personal frequency. On new-to-user items, personal frequency collapses, while ALS matches global popularity's accuracy across 226 times more products (2,264 vs 10). That is why multi-signal fusion is worth the engineering cost.
:::


## Bounding ML & taming quadratic graph skew

\phase{2 · Bounded batch \& lakehouse engineering}
\begin{center}
\includegraphics[width=.86\linewidth,height=.47\textheight,keepaspectratio]{latex/figures/basket-expansion.pdf}
\end{center}

Candidate capping (**10.25B** $\rightarrow \le$ **18.56M** pairs), **96** graph partitions, sorted writes (**1 writer/task**), and backend RDD cleanup prevent OOMs.

::: notes
The orange bars show why row counts alone mislead you: baskets over 20 items are only 9.4% of orders, yet quadratic pair expansion makes them 47.7% of all 238.43 million co-purchase pairs. We paired 96 graph partitions with two real OOM fixes we hit at full scale: sorting Iceberg writes so each task holds one Parquet writer instead of ~60, and explicitly releasing leaked MLlib/GraphX persistent RDDs that DataFrame unpersist ignores.
:::


## Physical plan proof on Apache Iceberg 1.12.0

\phase{2 · Bounded batch \& lakehouse engineering}
\begin{center}
\includegraphics[width=.94\linewidth,height=.48\textheight,keepaspectratio]{latex/figures/iceberg-benchmarks.pdf}
\end{center}

On identical outputs, broadcasting cuts join time **7.10x** (**0 B** spill) and Iceberg manifests cut 7-day I/O **108.6x** (**1.31x** filter parity).

\sources{Live Iceberg 1.12.0 cluster (4 cores, 2x1,536 MiB exec, 24 parts, median of 3 runs). At 795K rows, broadcast gave no speedup (1.06 s vs 1.04 s).}

::: notes
Both panels verify SHA-256 identical results. On the left, broadcasting small dimension tables removes 292 MB of fact shuffle and 433 MB of spill for a 7.10x speedup, whereas on a smaller 795K-row run broadcast gave no gain—proving why physical plans must be measured at scale. On the right, Iceberg manifests prune 7-day queries from 141.9 MB down to 1.31 MB across just 3 tasks, eliminating the old plain-Parquet date-expression penalty.
:::


## Event-time bursts & dual-horizon RocksDB state

\phase{3 · Event-time streaming, ACID \& serving}
\begin{center}
\includegraphics[width=.86\linewidth,height=.47\textheight,keepaspectratio]{latex/figures/demand-patterns.pdf}
\end{center}

Offset admission (**3,000 / 5 s**) absorbs bursts in Kafka; one signed (**+1/-1**) **30 s / 120 s** operator evicts state strictly on watermarks.

::: notes
Both products have 20 purchases over 120 seconds, but the 30-second sub-window separates a real burst (4.567) from steady background (0.419). Folding both horizons into one grouped operator avoids a third RocksDB store. Remember the key operational distinction: Kafka lag reaching zero only means the consumer caught up; RocksDB rows expire only when event time advances the watermark.
:::


## Fault isolation & Lakehouse ACID reconciliation

\phase{3 · Event-time streaming, ACID \& serving}
\begin{center}
\diagram{lakehouse-acid}
\end{center}

Checkpoints preserve `query_id` & dedup; malformed rows route to DLQ (at-most-once); late cancels persist as Iceberg tombstones with `VERSION AS OF` & compaction.

::: notes
A cancellation needs two representations. Inside the 120-second window, +1 and -1 sum to zero for live demand. After a window closes, Iceberg MERGE INTO writes a durable cancellation tombstone per order-product pair so replayed purchases can never resurrect a cancelled line. Time-travel diffs verify the exact before/after counts, and compaction cleans up small HDFS streaming files.
:::


## Atomic generation swaps & indexed serving

\phase{3 · Event-time streaming, ACID \& serving}
\begin{center}
\diagram{user-freshness}
\end{center}

MongoDB pointer flips guarantee zero torn reads; `IXSCAN` lookups blend $\le$ **40** candidates ($\alpha\hat{s}+\beta\widehat{\mathrm{PR}}+\gamma\hat{T}$) with zero Spark jobs.

\sources{Batch publishes 4.12M recs in 110.0 s; controlled 48-event trace reached visibility in 12.29 s / 7.33 s. Warm: 0.5/0.2/0.3; Cold: 0/0/1.}

::: notes
At request time, FastAPI runs zero Spark jobs. Batch publishes complete generations into staging collections before flipping one atomic pointer. Every lookup hits a compound MongoDB B-tree index (IXSCAN), blending at most 20 personal and 20 live trending items so a store surge can shift ranks within seconds while the batch model and graph stay frozen.
:::


## Live 4-Tab Control Room verification protocol

\phase{4 · Live verification \& architectural synthesis}
\begingroup\scriptsize
\renewcommand{\arraystretch}{1.16}
\begin{center}
\begin{tabular}{@{}>{\raggedright\arraybackslash}p{0.18\linewidth}>{\raggedright\arraybackslash}p{0.42\linewidth}>{\raggedright\arraybackslash}p{0.34\linewidth}@{}}
\toprule
\textbf{Console tab} & \textbf{Live workload executed on cluster} & \textbf{What to verify on screen}\\
\midrule
\textbf{1 · Compute \& Plans} & Iceberg join/scan plans + sequential Spark vs.\ Pandas under equal 2,048 MiB RSS budget & Output parity first; compare Pandas RSS against Spark Driver + Worker RSS\\
\textbf{2 · Stream \& Recovery} & 660-rec quality wave (30 poison, 60 dup), 400-rec cancel wave (199 pairs), 12.2K burst, kill-restart & Poison $\rightarrow$ DLQ; net cancel = 0; lag vs.\ RocksDB eviction; same \texttt{query\_id}, 20 replays suppressed\\
\textbf{3 · Lakehouse ACID} & Sync Kafka stream into Iceberg \texttt{live\_events}, diff snapshots, run \texttt{rewrite\_data\_files} & \texttt{VERSION AS OF} tombstone counts match; compaction merges small HDFS files\\
\textbf{4 · Lambda Serving} & 30-call (4-worker) MongoDB \texttt{IXSCAN} probe + 1,000-event rush (warm user \& Cold User 999999999) & Verified \texttt{IXSCAN}; fixed model/graph; stacked $\alpha|\beta|\gamma$ bars explain exact rank shifts\\
\bottomrule
\end{tabular}
\end{center}
\endgroup

\vspace{0.35em}
Switching now to the live 4-tab Control Room at `http://127.0.0.1:18000/`.

::: notes
Now we switch live to the browser. We will walk straight across the four tabs in order: first physical plans and fair Spark-vs-Pandas RSS, second streaming quality, cancellation, and checkpoint recovery, third Iceberg ACID time-travel and compaction, and finally live MongoDB IXSCAN serving under a +1,000-event demand surge. If time is short, we focus on Tabs 1, 3, and 4.
:::


## Five generalized big-data principles

\phase{4 · Live verification \& architectural synthesis}
\begingroup\scriptsize
\renewcommand{\arraystretch}{1.12}
\begin{center}
\begin{tabular}{@{}>{\raggedright\arraybackslash}p{0.21\linewidth}>{\raggedright\arraybackslash}p{0.34\linewidth}>{\raggedright\arraybackslash}p{0.38\linewidth}@{}}
\toprule
\textbf{Distributed problem} & \textbf{Root cause} & \textbf{General big-data solution}\\
\midrule
Partitioned write OOM & Unsorted writes hold $\sim$60 columnar buffers/task & Repartition + sort (\texttt{fanout-enabled=false} $\rightarrow$ 1 writer/task)\\
Iterative Spark leaks & DataFrame \texttt{.unpersist()} ignores MLlib/GraphX RDDs & Stage wide DAGs to Parquet; release backend RDDs on exit\\
Physical plan variance & Fact shuffle, spill \& unpruned scans dominate I/O & Broadcast dims (7.10$\times$ faster) \& Iceberg manifests (108.6$\times$ I/O)\\
Bounded stream state & Overlapping windows inflate off-heap RocksDB state & Fold 30\,s/120\,s in 1 operator; decouple offset cap vs.\ watermark\\
Coherence \& recovery & Restart $\neq$ recovery $\neq$ torn serving reads & Isolate 4 state owners (DLQ, checkpoint, tombstones, pointer swap)\\
\bottomrule
\end{tabular}
\end{center}
\endgroup

\sources{\textbf{Scope \& portability:} Verified on 33.82M rows (9,170 tasks, 0 failures, 9.7 GiB peak RAM) on one 4-core / 15 GiB host with synthetic replay time; all mechanisms scale unchanged to multi-node YARN/K8s clusters.}

::: notes
To close: the core lesson is respecting the real unit of work—one order line becomes dozens of graph pairs, a duplicate ID adds zero demand, and an empty queue does not close an event-time window. Every control we built and verified on this bounded host transfers directly to multi-node production clusters. Happy to take questions and jump to backup slides.
:::


## Backup: strict chronological split (zero leakage)

\phase{Backup · Supporting detail}
\begin{center}
\diagram{temporal-split}
\end{center}

`order_products__train` (**1.38M** rows, **131,209** users) is never touched during feature extraction, ALS fitting, graph construction, or ranker training.


## Backup: Stage-1 candidate bounding (10.25B to 18.56M)

\phase{Backup · Supporting detail}
\begin{center}
\diagram{candidates}
\end{center}

Capping Stage 1 at **90** candidates/user (**35** hist + **20** ALS + **15** graph + **20** pop) bounds feature joins while retaining **0.537** holdout candidate recall.


## Backup: 4-model overall & 5-arm weight sensitivity

\phase{Backup · Supporting detail}
\begin{center}
\includegraphics[width=.94\linewidth,height=.49\textheight,keepaspectratio]{latex/figures/model-ablation.pdf}
\end{center}

Offline ablation uses historical global popularity as a static trend proxy; live trend utility requires online causal testing.


## Backup: four fault-isolation boundaries

\phase{Backup · Supporting detail}
\begin{center}
\diagram{recovery}
\end{center}

Checkpoints protect query continuity and dedup; DLQ re-reads are documented at-most-once; Iceberg tombstones persist post-window cancellations.


## Backup: 8-pod single-host Kubernetes topology

\phase{Backup · Supporting detail}
\begin{center}
\diagram{kubernetes}
\end{center}

Seven infrastructure pods plus one serving API validate the identical decoupled topology and 6 sequential batch Jobs on Minikube.


## Selected references

\phase{Backup · Supporting detail}

- Instacart. *The Instacart Online Grocery Shopping Dataset 2017.*
- Marz, N. and Warren, J. *Big Data: Principles and Best Practices of Scalable Realtime Data Systems.* Manning, 2015.
- Hu, Y., Koren, Y., and Volinsky, C. *Collaborative Filtering for Implicit Feedback Datasets.* IEEE ICDM, 2008.
- Page, L., Brin, S., Motwani, R., and Winograd, T. *The PageRank Citation Ranking.* Stanford InfoLab, 1999.
- Apache Spark 3.5.5 Structured Streaming & State Store Documentation; Apache Iceberg 1.12.0 Table & Maintenance Specification.
