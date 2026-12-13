---
title: "A Lambda Architecture for Trend-Aware Grocery Recommendation"
subtitle: "Distributed storage, event-time state, and coherent serving under bounded resources"
author: "Instacart project team"
date: "Big Data Storage and Processing (IT4931)"
lang: en
abstract: |
  This project implements and evaluates a Lambda big-data system using HDFS, Apache Iceberg 1.12.0, Apache Spark 3.5.5, Apache Kafka 3.7.0, MongoDB 7.0.16, and FastAPI on a 4-core, 15 GiB RAM (0 B swap) container host. We use grocery recommendation over 33.82 million Instacart interactions (206,209 households, 49,688 products) as our workload because it exercises four core big-data problems at once: high-volume partitioned lakehouse ingestion, quadratic basket-graph expansion (238.43 million raw pair occurrences) with iterative JVM memory management, bursty event-time streaming with duplicates and cancellations, and consistent online serving. Controlled Apache Iceberg 1.12.0 benchmarks produce SHA-256 identical outputs while cutting join latency 7.10x (292.21 MB down to 6.11 KB shuffle, a 47,809x reduction, zero spill) and pruning selective-scan I/O 108.6x via manifest statistics (141.94 MB down to 1.31 MB). Across all 131,209 labeled users, personal frequency leads single-signal baselines on reorders (NDCG@10 = 0.49610), implicit ALS outperforms personal frequency 44.1x on new-to-user discovery (0.02645 vs. 0.00060), and the Stage-2 unified logistic ranker (ROC-AUC = 0.84638) improves overall NDCG@10 by 9.1% over personal frequency (0.42200 vs. 0.38676; Recall@20 = 0.45899 across 32,800 distinct products). Streaming experiments verify watermarked 30 s / 120 s dual-RocksDB windows, poison-pill DLQ isolation, offset-capped backpressure, checkpoint recovery, and atomic serving updates.
---

# Introduction and Workload-to-Systems Map

## Why grocery recommendation is a big-data systems problem

Serving relevant grocery recommendations requires reconciling two incompatible clocks. Persistent household preferences evolve across weekly shopping trips and require scanning tens of millions of historical basket lines; store-wide demand shifts within minutes and requires stateful event-time processing over unordered, potentially malformed streams.

\begin{figure}[htbp]
\centering
\diagram{two-clocks}
\caption{Historical household preferences and live store demand update on independent clocks and must be reconciled cleanly at serving time.}
\label{fig:clocks}
\end{figure}

Running both clocks over **33,819,106** interaction rows (**206,209** households, **49,688** products) inside a bounded **4-core, 15 GiB RAM, 0 B swap** container cluster exposes concrete distributed-systems failure modes: partitioned writer OOMs, 10.25-billion-pair Cartesian blowups, quadratic basket-graph skew (238.43 million raw pairs), silent JVM backend RDD leaks, bursty stream backpressure, and torn cross-store reads. Recommendation accuracy provides the workload correctness criterion; the primary engineering objective is proving bounded computation, fault-tolerant state ownership, and coherent serving under real resource limits.

## Workload-to-infrastructure mapping

Each layer in the Lambda architecture [@marz2015] bounds a specific scaling bottleneck observed on the recommendation workload (Figure \ref{fig:scaling-wall} and Table \ref{tab:exec-matrix}).

\begin{figure}[htbp]
\centering
\diagram{scaling-wall}
\caption{Direct one-to-one mapping from each recommendation workload stage to the physical scaling hazard it triggers on a 15 GiB host and the distributed control that bounds it.}
\label{fig:scaling-wall}
\end{figure}

\begin{table}[htbp]
\centering
\small
\caption{Executive systems matrix: pipeline layers, physical bounds, and verified correctness invariants.}\label{tab:exec-matrix}
\begin{tabular}{@{}>{\raggedright\arraybackslash}p{0.18\linewidth}>{\raggedright\arraybackslash}p{0.25\linewidth}>{\raggedright\arraybackslash}p{0.27\linewidth}>{\raggedright\arraybackslash}p{0.22\linewidth}@{}}
\toprule
\textbf{Pipeline layer} & \textbf{Engine \& storage} & \textbf{Physical resource bound} & \textbf{Verified invariant}\\
\midrule
Ingestion \& Lakehouse & PyArrow + Spark 3.5.5 + Iceberg 1.12.0 on HDFS & 65,536-row batches; 1 writer/task (\texttt{fanout-enabled=false}) & 33.82M rows committed; zero writer OOM\\
Batch ML \& Graph & Spark MLlib ALS, GraphFrames, LogisticRegression & 4 cores; 2 $\times$ 1,536\,MiB exec; \texttt{algorithm\_stage()} & $\le$90 candidates/user; SHA-256 plan parity\\
Speed / Streaming & Kafka 3.7.0 + Spark Streaming + RocksDB & 2 cores; 2 $\times$ 768\,MiB exec; 3,000 offsets/5\,s & Exact dedup, net-0 cancel, \texttt{query\_id} recovery\\
Serving \& API & MongoDB 7.0.16 + FastAPI Control Room & 1.5\,GiB WiredTiger cache; $O(40)$ items/request & Atomic generation swap; zero torn reads\\
\bottomrule
\end{tabular}
\end{table}

The remainder of this report follows four parts: **Chapter 2** defines the data contract and recommendation workload; **Chapter 3** details the distributed batch, lakehouse, and memory engineering forced by scale; **Chapter 4** covers event-time streaming, fault boundaries, and atomic serving; **Chapters 5--6** present experimental verification, live Control Room protocols, and the eleven big-data engineering principles demonstrated by this system.

# Data Contract and Recommendation Workload

## Dataset grain and chronological boundary

The Instacart Online Grocery Shopping Dataset 2017 [@instacart2017] provides six relational tables joined around order headers and product-level basket lines (Table \ref{tab:data}).

\begin{table}[htbp]
\centering
\small
\caption{Canonical Instacart dataset relations, grain, and verified row counts.}\label{tab:data}
\begin{tabular}{@{}>{\raggedright\arraybackslash}p{0.25\linewidth}>{\raggedright\arraybackslash}p{0.25\linewidth}>{\raggedleft\arraybackslash}p{0.16\linewidth}>{\raggedright\arraybackslash}p{0.26\linewidth}@{}}
\toprule
\textbf{Relation} & \textbf{Key / Grain} & \textbf{Rows} & \textbf{Pipeline role}\\
\midrule
\texttt{orders} & \texttt{order\_id} (user, seq.) & 3,421,083 & Iceberg table 1: chronological split \& timing\\
\texttt{order\_products\_\_prior} & \texttt{(order\_id, product\_id)} & 32,434,489 & Iceberg table 2 (\texttt{prior}): ML/ALS/graph; 2-col join = 63.05\,MB\\
\texttt{order\_products\_\_train} & \texttt{(order\_id, product\_id)} & 1,384,617 & Iceberg table 3 (\texttt{train}): untouched truth, 131,209 users\\
\texttt{products} & \texttt{product\_id} & 49,688 & Iceberg table 4: catalog dimension\\
\texttt{aisles} / \texttt{departments} & \texttt{aisle\_id} / \texttt{dept\_id} & 134 / 21 & Iceberg tables 5 \& 6: hierarchy metadata\\
\texttt{interactions} (derived) & \texttt{event\_id} (basket line) & 33,819,106 & Iceberg table 7: 13-col fact table (456 daily parts = 141.94\,MB)\\
\bottomrule
\end{tabular}
\end{table}

Every user has an ordered sequence of `prior` baskets (`3,214,874` orders across `206,209` users) followed by either a labeled `train` basket (`131,209` users) or an unlabeled `test` basket (`75,000` users). **Strict chronological isolation** is enforced across every feature and model:

1. **Official evaluation boundary:** `order_products__train` is never read during feature extraction, ALS fitting, graph construction, or ranker training.
2. **Internal ranker training boundary:** For each user $u$ with at least two prior orders, the final prior basket $B_u^{\mathrm{last}}$ serves as the internal positive label while all earlier prior baskets $H_u^{-}$ generate features, internal ALS factors, and the internal co-purchase graph (Figure \ref{fig:split}).

\begin{figure}[htbp]
\centering
\diagram{temporal-split}
\caption{Two-level chronological split preventing future leakage during both Stage-2 ranker training and official next-basket evaluation.}
\label{fig:split}
\end{figure}

## Observed purchase skew and why single signals fail

Profiling all `32,434,489` prior rows establishes two structural properties of grocery demand (Figure \ref{fig:concentration}):

- **Strong repeat habit:** `58.97%` of all prior basket lines are reorders (`reordered = 1`), making personal purchase frequency and recency dominant predictors for staple items.
- **Extreme head concentration:** The top `1%` of products (`497` SKUs) account for `42.8%` of all purchases; the top `10%` account for `81.4%`.

\begin{figure}[htbp]
\centering
\includegraphics[width=.94\linewidth]{latex/figures/product-concentration.pdf}
\caption{Cumulative prior purchase share versus catalog rank across 49,688 products: the top 1\% capture 42.8\% of volume and the top 10\% capture 81.4\%.}
\label{fig:concentration}
\end{figure}

Because repeat habits dominate warm baskets while failing completely on items a household has never bought, the recommendation workload combines **three complementary offline signals** plus **one live demand signal**:

1. **Behavioral recency ($h=5$):** Exponentially decays each prior purchase by order gap $\Delta = o_{\max}(u) - o$, weighting recent staples higher than stale counts ($w(\Delta) = 2^{-\Delta/5}$, normalized per user; worked example in Appendix A).
2. **Implicit collaborative filtering (ALS, $r=32$):** Factorizes implicit confidence $c_{u,p} = 1 + \alpha_{\mathrm{als}} \log(1 + n_{u,p})$ ($\alpha_{\mathrm{als}} = 10.0$, $10$ iterations, $\lambda = 0.1$) [@hu2008] to discover non-purchased catalog items across similar households.
3. **Co-purchase graph (GraphFrames PageRank + 1-hop affinity):** Projects prior baskets into weighted product–product edges ($\text{min\_edge\_weight} \ge 2$) to compute global PageRank centrality ($\text{reset} = 0.15$, $10$ iterations) and basket-neighbor affinity [@dave2016].
4. **Live store trend ($T_p$):** Captures sudden short-term demand surges (`30 s / 120 s` event-time windows) that historical models cannot observe.

## Two-stage bounded ranking and online blending

Scoring all `206,209` users against all `49,688` products requires `10.25 billion` user–product pairs (`102.5 billion` scalar feature entries for 10 features, $\approx$ `820 GB` in FP64). To bound feature assembly while preserving both repeat and discovery recall, Stage 1 constructs a union of at most **90 candidates per user** from four sources (Figure \ref{fig:candidates}): `35` personal history, `20` implicit ALS, `15` 1-hop co-purchase graph neighbors, and `20` global popular items ($\le 18.56$ million pairs across all `206,209` users).

\begin{figure}[htbp]
\centering
\diagram{candidates}
\caption{Stage-1 bounded candidate retrieval collapses 10.25 billion Cartesian pairs to at most 90 deduplicated candidates per user before 10-feature Stage-2 ranking.}
\label{fig:candidates}
\end{figure}

Stage 2 fits a regularized binary `LogisticRegression` ranker (`unified_logreg`, L2 regularization `0.05`, `maxIter = 20`, class-weighted by inverse frequency) over **10 engineered features** (Appendix A) spanning user–item history, ALS latent affinity, graph co-purchase strength, and item/user priors. Training fits internal $H_u^{-}$ ALS factors and the co-purchase graph over all eligible prior users, then caps Stage-2 `unified_logreg` fitting to `15,000` users ($\le 1.35$ million candidate rows) on the $H_u^{-} \rightarrow B_u^{\mathrm{last}}$ split before scoring all `206,209` users on full prior history to publish **Personal Top-20** lists (`4,124,180` rows).

At serving time, the API executes zero Spark jobs (Figure \ref{fig:inference}). It unions the user's precomputed `Personal Top-20` with the current `Trend Top-20` ($\le 40$ candidates), min-max normalizes each component over the candidate union, and ranks by:

$$
S(u,p) = \alpha\,\hat{s}_{u,p} + \beta\,\widehat{\mathrm{PR}}_p + \gamma\,\hat{T}_p, \qquad (\alpha,\beta,\gamma) = (0.5, 0.2, 0.3)
$$

for warm users, falling back cleanly to $(\alpha,\beta,\gamma) = (0, 0, 1)$ for cold users without history. Although `item_pagerank` also appears inside Stage-2 ($\hat{s}_{u,p}$), keeping an explicit $\beta\,\widehat{\mathrm{PR}}_p$ term online provides a global centrality prior for Trend-only candidates (where $\hat{s}_{u,p}=0$) and enables live weight sensitivity tuning across five configured ablation mixes (`pure_model`, `model_graph`, `balanced_default`, `trend_heavy`, `pure_trend`). In production traffic, gating min-max normalization with a minimum raw-volume floor prevents flat background noise from being amplified to `1.0`.

\begin{figure}[htbp]
\centering
\diagram{inference}
\caption{Decoupled inference: offline batch scoring writes Personal Top-20 and PageRank to MongoDB; online requests blend at most 40 candidates in milliseconds.}
\label{fig:inference}
\end{figure}

## Subgroup discovery proof: why fusion is mandatory

Evaluating all `131,209` official labeled users across `reordered` versus `new_to_user` item subgroups shows the trade-off between repeat accuracy and catalog discovery (Figure \ref{fig:subgroups} and Table \ref{tab:subgroups}).

\begin{figure}[htbp]
\centering
\includegraphics[width=.96\linewidth]{latex/figures/subgroups.pdf}
\caption{Subgroup ranking contrast (NDCG@10 across 131,209 labeled users): personal frequency dominates repeat staples (0.4961), whereas implicit ALS wins 44.1$\times$ on new-to-user discovery across 2,264 products.}
\label{fig:subgroups}
\end{figure}

\begin{table}[htbp]
\centering
\small
\caption{Multi-K baseline metrics across all 131,209 labeled users and reordered vs.\ new-to-user subgroups (\texttt{docs/assets/evaluation.json}).}\label{tab:subgroups}
\begin{tabular}{@{}>{\raggedright\arraybackslash}p{0.22\linewidth}>{\raggedright\arraybackslash}p{0.17\linewidth}>{\raggedleft\arraybackslash}p{0.12\linewidth}>{\raggedleft\arraybackslash}p{0.12\linewidth}>{\raggedleft\arraybackslash}p{0.12\linewidth}>{\raggedleft\arraybackslash}p{0.10\linewidth}@{}}
\toprule
\textbf{Cohort / Subgroup} & \textbf{Method} & \textbf{NDCG@10} & \textbf{Recall@10} & \textbf{Recall@20} & \textbf{Cov.@10}\\
\midrule
All labeled users & Global popularity & 0.09788 & 0.06984 & 0.09491 & 10\\
All labeled users & Implicit ALS & 0.13710 & 0.12147 & 0.18012 & 2,382\\
All labeled users & Personal frequency & 0.38676 & 0.31923 & 0.42592 & 34,881\\
All labeled users & \textbf{Stage-2 \texttt{unified\_logreg}} & \textbf{0.42200} & \textbf{0.34958} & \textbf{0.45899} & \textbf{32,800}\\
\midrule
Reordered items & Global popularity & 0.10474 & 0.09800 & 0.12846 & 10\\
Reordered items & Implicit ALS & 0.15989 & 0.17870 & 0.25665 & 2,320\\
Reordered items & Personal frequency & 0.49610 & 0.51863 & 0.69702 & 33,832\\
Reordered items & \textbf{Stage-2 \texttt{unified\_logreg}} & \textbf{0.54184} & \textbf{0.56921} & \textbf{0.74842} & \textbf{31,776}\\
\midrule
New-to-user items & Global popularity & 0.02623 & 0.03234 & 0.05071 & 10\\
New-to-user items & Implicit ALS & 0.02645 & 0.03615 & 0.06440 & 2,264\\
New-to-user items & Personal frequency & 0.00060 & 0.00139 & 0.00585 & 33,619\\
\bottomrule
\end{tabular}
\end{table}

Personal frequency achieves `NDCG@10 = 0.49610` (`Recall@20 = 0.69702`) on reorders, **but collapses to `0.00060` on `new_to_user` discovery items, where implicit ALS achieves `0.02645` (`44.1×` higher)** across `2,264` distinct products (`226×` broader than global popularity). Combining all ten features in the Stage-2 `unified_logreg` ranker (`924,564` holdout candidates, `83,954` positives, out-of-sample `ROC-AUC = 0.84638`, Stage-1 recall `0.53703`) raises overall `NDCG@10` by **`+9.1%` over personal frequency (`0.42200` vs. `0.38676`)** and pushes reorder `Recall@20` to **`0.74842`** (new-to-user discovery continues to be contributed by the Stage-1 ALS and graph candidate sources rather than a standalone `unified_logreg` subgroup run).

Table \ref{tab:ablation} reports the five-arm offline hybrid weight sweep across all `131,209` labeled users, quantifying the exact trade-off between offline historical accuracy and live store-trend responsiveness.

\begin{table}[htbp]
\centering
\small
\caption{Live full-cluster five-arm hybrid weight ablation across all 131,209 official labeled users (offline static truth).}\label{tab:ablation}
\begin{tabular}{@{}>{\raggedright\arraybackslash}p{0.24\linewidth}>{\raggedright\arraybackslash}p{0.18\linewidth}>{\raggedleft\arraybackslash}p{0.12\linewidth}>{\raggedleft\arraybackslash}p{0.12\linewidth}>{\raggedleft\arraybackslash}p{0.12\linewidth}>{\raggedleft\arraybackslash}p{0.11\linewidth}@{}}
\toprule
\textbf{Ablation arm} & \textbf{$(\alpha,\beta,\gamma)$} & \textbf{NDCG@10} & \textbf{Recall@10} & \textbf{Recall@20} & \textbf{Cov.@10}\\
\midrule
\texttt{pure\_model} & (1.0, 0.0, 0.0) & 0.42200 & 0.34958 & 0.45899 & 32,800\\
\texttt{model\_graph} & (0.7, 0.3, 0.0) & 0.41468 & 0.33980 & 0.45899 & 30,680\\
\texttt{balanced\_default} & (0.5, 0.2, 0.3) & 0.32472 & 0.25285 & 0.32570 & 24,298\\
\texttt{trend\_heavy} & (0.2, 0.2, 0.6) & 0.11012 & 0.08095 & 0.20626 & 50\\
\texttt{pure\_trend} & (0.0, 0.0, 1.0) & 0.09788 & 0.06984 & 0.09491 & 10\\
\bottomrule
\end{tabular}
\end{table}

# Distributed Batch and Lakehouse Engineering

Running the Chapter 2 workload across `33.82M` rows on any cluster with finite executor memory exposes four general distributed-systems problems: concurrent partitioned writer fanout, heavy-tailed basket graph skew, Spark shuffle/spill amplification with non-SQL JVM backend state, and physical scan amplification. Every batch engineering control below is hardware-independent and scales out natively across multi-node Spark and Hadoop clusters; Section 3.1 separates these general architectural controls from our single-host testbed calibration.

## Generalized Lambda ownership vs. single-host testbed calibration

Figure \ref{fig:arch} and Figure \ref{fig:lifecycle} show the **generalized state and compute ownership** of the architecture. In a production multi-tenant deployment (YARN or Kubernetes), the batch engine, Kafka commit log, stateful streaming workers, and MongoDB serving replicas run on isolated node pools and resource queues. Here, all containers share a single `4`-core, `15 GiB` RAM (`0 B` swap) VM solely as a reproducible evaluation testbed; Table \ref{tab:resources} records those testbed heap caps, and Table \ref{tab:generalized-vs-testbed} separates general big-data mechanisms from single-host testbed accommodations.

\begin{figure}[htbp]
\centering
\diagram{architecture}
\caption{Lambda architecture separating HDFS/Iceberg batch storage, Kafka/RocksDB event-time streaming, and MongoDB/FastAPI coherent serving.}
\label{fig:arch}
\end{figure}

\begin{figure}[htbp]
\centering
\diagram{lifecycle-map}
\caption{Generalized state ownership and horizontal scale-out boundary: storage, batch, streaming, and serving communicate only through versioned data contracts and scale independently.}
\label{fig:lifecycle}
\end{figure}

\begin{table}[htbp]
\centering
\small
\caption{Distinguishing hardware-independent distributed mechanisms from single-host testbed accommodations.}\label{tab:generalized-vs-testbed}
\begin{tabular}{@{}>{\raggedright\arraybackslash}p{0.25\linewidth}>{\raggedright\arraybackslash}p{0.35\linewidth}>{\raggedright\arraybackslash}p{0.33\linewidth}@{}}
\toprule
\textbf{Architectural dimension} & \textbf{Generalized big-data mechanism} & \textbf{Single-host testbed accommodation}\\
\midrule
Compute \& I/O scaling & Sort-clustered Iceberg writes, 96-part skew shuffle, Stage-1 $\le$90 bound, manifest pruning & Fixed 4-core / 24-partition allocation (\texttt{profiles.full})\\
Daemon \& JVM memory & Separate worker pools for batch vs. streaming & Bounded 384--512\,MiB daemon heaps on a shared 15\,GiB host\\
Bulk serving sink & Executor-side distributed writes (\texttt{foreachPartition} / Spark Connector) & Driver-serialized \texttt{toLocalIterator()} (5,000-doc batches) for 4.12M rows\\
Experiment isolation & Dedicated YARN / Kubernetes resource queues & Benchmark exclusion lock pausing live streaming during Demo A\\
\bottomrule
\end{tabular}
\end{table}

\begin{table}[htbp]
\centering
\small
\caption{Container and JVM memory budget on the single-host 4-core / 15\,GiB (0\,B swap) runtime.}\label{tab:resources}
\begin{tabular}{@{}>{\raggedright\arraybackslash}p{0.24\linewidth}>{\raggedright\arraybackslash}p{0.29\linewidth}>{\raggedright\arraybackslash}p{0.40\linewidth}@{}}
\toprule
\textbf{Service or stage} & \textbf{CPU / Heap cap} & \textbf{Boundary and rationale}\\
\midrule
Spark batch (\texttt{profiles.full}) & 4 cores; 2 $\times$ 1,536\,MiB exec + 1,280\,MiB driver & 4.25\,GiB total JVM heap; runs sequentially before streaming starts (24 shuffle partitions).\\
Spark streaming (\texttt{live}) & 2 cores; 2 $\times$ 768\,MiB exec + 1,024\,MiB driver & Reserves 2 cores for Control Room jobs; off-heap RocksDB state lives in container overhead.\\
Spark Master \& 2 Workers & Daemon heap 384\,MiB each; workers registered at \texttt{3584m} & Replaces 1\,GiB daemon defaults across 3 containers, reclaiming 1.875\,GiB ceiling.\\
Kafka KRaft (3.7.0) & Heap 512\,MiB (\texttt{-Xms512m -Xmx512m}) & 4 data partitions + 1 DLQ partition; 2\,GiB log retention cap per partition.\\
HDFS NameNode \& DataNode & Heap 512\,MiB each & Bounds single-node metadata and block-serving heaps.\\
MongoDB (7.0.16) & WiredTiger cache 1.5\,GiB & Caps page cache while indexing 4.12M recommendations and graph metrics.\\
\midrule
Combined batch ceiling & 8.375\,GiB JVM + WiredTiger & Nominal sum ($4.25 + 1.125 + 0.50 + 1.00 + 1.50$\,GiB); observed host peak 9.7\,GiB / 15\,GiB (incl.\ off-heap overhead) and 6.6\,GiB steady-state live.\\
Engine benchmark & 2,048\,MiB RSS cap; 2 Spark cores & Pauses live streaming; compares Pandas RSS against Spark driver + worker RSS.\\
\bottomrule
\end{tabular}
\end{table}

## Bounded ingestion, chronological Kafka replay, and ClusteredDataWriter

Raw CSV ingestion streams inputs in fixed `65,536`-row batches and writes `2,000`-user chunks with at most `32` concurrent file handles, keeping peak ingestion memory constant regardless of file size. Chronological Kafka replay streams ordered events (using a bounded disk-backed external merge sort when inputs are unsorted) with `acks=all`, `5` retries, `256 KB` batches, and `user_id` partitioning. Delivery callbacks track attempted, broker-acknowledged, and failed records separately so unresolved futures are never counted as durable writes.

Cleaned tables commit into seven ACID Apache Iceberg `1.12.0` tables on HDFS (`HadoopCatalog`, atomic `version-hint.text` commits). Figure \ref{fig:lakehouse-write} contrasts the unsorted `FanoutDataWriter` heap OOM (where 2 concurrent tasks per `1,536 MiB` executor each held `~30` open daily Parquet `ColumnWriteStore` buffers simultaneously before flush) against our clustered sorted write (`fanout-enabled=false`, **1 writer/task**, **7 tables in ~3 min**) and explicit backend RDD cleanup.

\begin{figure}[htbp]
\centering
\diagram{lakehouse-write}
\caption{Lakehouse writer and JVM state bounding: sorting within daily partitions cuts $\sim$60 concurrent writers to 1/task, while Parquet stage boundaries and explicit backend RDD release prevent iterative OOMs.}
\label{fig:lakehouse-write}
\end{figure}

## Graph skew and bounded Spark memory controls

Expanding all `3,214,874` prior baskets into unordered pairs produces **238,434,637 raw pair occurrences**. Baskets with more than `20` items account for only `9.44%` of orders yet generate `47.68%` of all pairs (`145` items produce `10,440` pairs; Figure \ref{fig:baskets}). Table \ref{tab:batch-guards} maps each iterative batch stage to its memory bound inside `1,536 MiB` executors.

\begin{figure}[htbp]
\centering
\includegraphics[width=.94\linewidth]{latex/figures/basket-expansion.pdf}
\caption{Quadratic basket expansion: baskets with more than 20 items are 9.4\% of orders but produce 47.7\% of all 238.43M raw graph pairs.}
\label{fig:baskets}
\end{figure}

\begin{table}[htbp]
\centering
\small
\caption{Batch memory and skew controls preventing OOMs across GraphFrames, ALS, Stage-2 ranking, and MongoDB publication.}\label{tab:batch-guards}
\begin{tabular}{@{}>{\raggedright\arraybackslash}p{0.20\linewidth}>{\raggedright\arraybackslash}p{0.28\linewidth}>{\raggedright\arraybackslash}p{0.26\linewidth}>{\raggedright\arraybackslash}p{0.19\linewidth}@{}}
\toprule
\textbf{Batch stage} & \textbf{Unbounded hazard} & \textbf{Engineered control} & \textbf{Bounded footprint}\\
\midrule
Co-purchase graph & 238.4M pairs skew tasks & Symmetric filter ($\text{min\_edge\_weight}\ge 2$) + 96 edge partitions & Uniform task memory\\
Lineage DAGs & Wide Catalyst lineage spill & Parquet stage cuts between modules & Bounded task heap\\
ALS \& PageRank & \texttt{.unpersist()} leaks backend RDDs & Scope-exit cleanup of JVM persistent RDDs & Zero leaked factor RDDs\\
Stage-2 joins & Accidental auto-broadcast OOM & Auto-broadcast disabled; explicit small broadcasts & 4-part fit ($\le$1.35M rows)\\
MongoDB sink & 4.12M-row \texttt{.collect()} blowup & Partition streaming (5,000-doc batches) & 1 partition in driver RAM\\
\bottomrule
\end{tabular}
\end{table}

## Physical execution proof on Iceberg 1.12.0

Controlled full-data benchmarks (`4` cores, `2 × 1,536 MiB` executors, `1,280 MiB` driver [`1,342,177,280 B` actual max heap], `24` shuffle partitions; medians of 3 runs after 1 warm-up) confirm that physical execution plans dominate wall time and memory pressure on identical `SHA-256`-verified outputs (Figures \ref{fig:join-plan}--\ref{fig:catalyst-plan} and Table \ref{tab:iceberg-bench}).

All physical counters (input bytes, local and remote shuffle reads and writes, memory and disk spill, task counts, and JVM GC time) come directly from completed Spark EventLogs instead of client-side timers. The parser separates skipped cached dependencies from executed stages and counts only the final successful task attempt so failed or speculative retries do not inflate reported I/O. Active executor core allocations are verified directly against the Spark cluster REST endpoint instead of assuming job settings took effect.

\begin{figure}[htbp]
\centering
\diagram{join-plan}
\caption{Sort-Merge join shuffles and sorts 32.43M prior fact rows (joined against 49,688 product rows); BroadcastHashJoin streams the fact table once after broadcasting the product dimension.}
\label{fig:join-plan}
\end{figure}

\begin{figure}[htbp]
\centering
\diagram{catalyst-plan}
\caption{Catalyst physical plan collapse: BroadcastHashJoin and Apache Iceberg manifest pruning eliminate two full shuffles, sorts, 433\,MB of spill, and 99\% of scanned bytes.}
\label{fig:catalyst-plan}
\end{figure}

\begin{table}[htbp]
\centering
\small
\caption{Live Apache Iceberg 1.12.0 full-data batch benchmarks (4 cores, 2 $\times$ 1,536\,MiB executors, 24 shuffle partitions; SHA-256 verified output parity).}\label{tab:iceberg-bench}
\begin{tabular}{@{}>{\raggedright\arraybackslash}p{0.23\linewidth}>{\raggedleft\arraybackslash}p{0.11\linewidth}>{\raggedleft\arraybackslash}p{0.12\linewidth}>{\raggedleft\arraybackslash}p{0.13\linewidth}>{\raggedleft\arraybackslash}p{0.15\linewidth}>{\raggedleft\arraybackslash}p{0.11\linewidth}@{}}
\toprule
\textbf{Benchmark arm} & \textbf{Median} & \textbf{Input} & \textbf{Shuffle} & \textbf{Mem / Disk spill} & \textbf{GC / Tasks}\\
\midrule
Join: Sort-Merge & 16.117\,s & 63.05\,MB & 292.21\,MB & 402.65 / 30.28\,MB & 464\,ms / 54\\
Join: Broadcast-Hash & 2.271\,s & 63.05\,MB & 6.11\,KB & 0 / 0\,B & 144\,ms / 30\\
Scan: Full (33.8M rows) & 1.683\,s & 141.94\,MB & 4.68\,KB & 0 / 0\,B & 276\,ms / 67\\
Filter: Date predicate & 0.143\,s & 1.31\,MB & 142\,B & 0 / 0\,B & 0\,ms / 3\\
Filter: Partition keys & 0.109\,s & 1.31\,MB & 142\,B & 0 / 0\,B & 0\,ms / 3\\
Cache: Uncached read & 2.158\,s & 63.05\,MB & 6.11\,KB & 0 / 0\,B & 74\,ms / 30\\
Cache: Memory \& Disk & 2.095\,s & InMemory & 6.11\,KB & 0 / 0\,B & 86\,ms / 28\\
\bottomrule
\end{tabular}
\end{table}

Three physical conclusions follow directly from Table \ref{tab:iceberg-bench}:

1. **Shuffle & spill elimination (`7.10×` join speedup):** On identical `32.43M` prior fact rows joined with `49,688` product rows (`32.48M` total input records, `SHA-256` verified equal), `BroadcastHashJoin` cut shuffle traffic from `292.21 MB` to `6.11 KB` (**`47,809×` reduction**), eliminated **`402.65 MB` memory spill and `30.28 MB` disk spill** completely, and lowered JVM GC from `464 ms` to `144 ms`.
2. **Iceberg manifest pruning (`108.6×` less I/O):** In our earlier plain-Parquet layout (Appendix C), a `synthetic_date` expression scanned all files (`1.667 s`, `22.25×` slower than partition keys). Under Iceberg `1.12.0` (`BatchScan`), manifest min/max statistics prune `synthetic_date` automatically, reducing scanned input from `141.94 MB` (`135.36 MiB`, `67` tasks) to `1.31 MB` (`1.25 MiB`, `3` tasks, **`108.6×` byte-exact I/O cut**) and wall time to `0.143 s` (`0.109 s` on explicit partition keys, **`15.4×`** faster than full scan).
3. **OS page cache vs. JVM cache:** Because the `63.05 MB` Parquet blocks remain warm in the Linux page cache on a single-host container stack, uncached (`2.158 s`) and cached (`2.095 s`) reads nearly match (unlike cold-disk Parquet reuse at `23.96×`, break-even at $n=2$ uses, Appendix C). Caching is therefore reserved strictly for expensive multi-consumer transforms with explicit `.unpersist()` ownership.

# Event-Time Streaming, Fault Tolerance, and Coherent Serving

## Synthetic event-time construction and validation contract

Because Instacart orders store relative day gaps (`days_since_prior_order`) rather than calendar timestamps, deterministic ingestion maps each user's sequence onto a synthetic historical timeline anchored to `order_hour_of_day` and `order_dow` (Figure \ref{fig:time}) for daily Iceberg partitioning (`456` daily partitions) and long-horizon (`30 min / 120 min`) replay. By contrast, interactive live-stream demos (`30 s / 120 s` windows) inject freshly timestamped `now`-anchored purchase/cancel surges directly into Kafka so bursts densely populate active `10 s` slides. Live Kafka events carry `{event_id, event_type, order_id, user_id, product_id, event_time}` with `event_type` $\in \{\text{purchase}, \text{cancel}\}$.

\begin{figure}[htbp]
\centering
\diagram{time-construction}
\caption{Deterministic reconstruction of event timestamps from relative Instacart order gaps, preserving chronological order for replay and daily partitioning.}
\label{fig:time}
\end{figure}

Malformed JSON, missing keys, invalid types, or unparseable timestamps are isolated before stateful aggregation. **Explicit DLQ crash boundary:** Because watermarked deduplication and windowed aggregation drop malformed rows before `foreachBatch`, a driver polling thread inspects `query.recentProgress` for `.observe()` `invalid_records > 0` and triggers a bounded Kafka batch re-read over `[startOffset, endOffset]` to route only malformed records to `instacart.events.dlq`, avoiding a second continuous streaming query on 2 cores. Because the Spark checkpoint advances before the polling thread completes, a driver crash in that interval can drop that batch's DLQ side-effect. This boundary is documented explicitly as **at-most-once DLQ delivery**, while valid business state remains checkpoint-protected.

## Event-time watermarks and dual RocksDB state stores

Streaming maintains two named profiles in `config/pipeline.yaml`: a full-horizon profile (`30 min / 120 min`, `10 min` watermark, `25,000` offsets/`10 s`) and a live interactive profile (`30 s / 120 s`, `10 s` slide, `30 s` watermark, `3,000` offsets/`5 s`). Windows finalize strictly on **event-time watermark progression** (`watermark > window_end`), never wall-clock waiting (Figure \ref{fig:watermark}).

\begin{figure}[htbp]
\centering
\diagram{watermark}
\caption{Three distinct clocks: broker acknowledgement, micro-batch execution, and event-time watermark finalization.}
\label{fig:watermark}
\end{figure}

Chaining watermarked deduplication on `event_id` ahead of sliding window aggregation by `(window, product_id)` instantiates **two independent RocksDB state stores** per task across `12` overlapping slides (`120 s / 10 s`). Combining both the short (`30 s`) and long (`120 s`) signed counts ($\sigma_e \in \{+1, -1\}$, floored at `0`) inside one window aggregation eliminates a *third* state store:

$$
C_s(p,w)=\max\!\Bigl(0,\sum_{e\in[w-S,w)}\sigma_e\Bigr),\qquad
C_l(p,w)=\max\!\Bigl(0,\sum_{e\in[w-L,w)}\sigma_e\Bigr),
$$

$$
V(p,w)=\frac{C_s(p,w)(L/S)}{C_l(p,w)+1}\log(1+C_s(p,w)),\qquad
Q(p,w)=\log(1+C_l(p,w)),
$$

$$
T(p,w)=0.7\,\widehat V(p,w) + 0.3\,\widehat Q(p,w).
$$

With $L/S=4$ and equal long-window volume $C_l=20$, a recent burst ($C_s=10$) scores `4.567` versus `0.419` for dispersed demand ($C_s=2$), separating sudden spikes from steady background volume without an extra stateful shuffle (Figure~\ref{fig:demand}). Product-level signed counting intentionally trades per-order cancel attribution inside the `30 s / 120 s` trend window (reconciled per order-line later in Iceberg) for half the RocksDB state; idle streams hold tail windows until a watermark-advancing event arrives. RocksDB native memtables and block caches draw from container off-heap `memoryOverhead` outside the `768 MiB` executor JVM heap [@sparkguide].

\begin{figure}[htbp]
\centering
\includegraphics[width=.92\linewidth]{latex/figures/demand-patterns.pdf}
\caption{Equal 120-second totals (20 events) separate cleanly into 4.567 (recent burst) versus 0.419 (dispersed demand) inside one combined RocksDB aggregation.}
\label{fig:demand}
\end{figure}

## Backpressure admission vs. state eviction and Iceberg tombstones

Admission control and state eviction solve orthogonal pressures (Figure \ref{fig:backpressure}):

- **Admission (`3,000 / 5 s`):** Bounds intake to `~600/s` so `2,000/s` (`3.3×`) bursts queue safely on Kafka disk rather than overflowing `768 MiB` executors.
- **Eviction & window scope:** Draining Kafka lag never shrinks RocksDB state; only advancing event-time watermarks past window expiry retires keys. Signed `+1/-1` cancel symmetry (`net = 0`) holds within the enclosing `120 s` window; cancellations arriving later reconcile in the lakehouse rather than mutating finalized windows.
- **Separate incremental Iceberg sync & tombstones:** Order-line durability runs as an **independent incremental batch sync job** (using the 2-core ad-hoc batch allocation rather than the `2 × 768 MiB` continuous streaming executors). It executes daily partitioned Iceberg `MERGE INTO` matching strictly on `(order_id, product_id)` (so cross-midnight cancellations reconcile cleanly across daily partitions) in `Copy-on-Write` mode (compacted with `min_files=2`, `retain_last=5` [@icebergwrites]), prioritizing `cancel` over `purchase` so cancellation rows act as permanent tombstones against delayed purchases, followed by a separate offset-metadata commit so interruptions replay idempotently (Figure \ref{fig:offset-tombstone}). High-frequency multi-node streaming upserts would switch to `Merge-on-Read` and bound the `MERGE` scan with a cancellation lookback window (e.g., last 7--30 days).

\begin{figure}[htbp]
\centering
\diagram{offset-tombstone}
\caption{End-to-end state convergence: Iceberg \texttt{MERGE INTO} persists terminal cancel tombstones across Kafka replays, while SHA-256 guards protect atomic MongoDB generation swaps.}
\label{fig:offset-tombstone}
\end{figure}

\begin{figure}[htbp]
\centering
\diagram{backpressure}
\caption{Kafka offset caps bound micro-batch intake during bursts; only event-time watermark progression evicts RocksDB state.}
\label{fig:backpressure}
\end{figure}

## Four independent fault boundaries and atomic serving swaps

Container recreation, streaming checkpoint continuity, lakehouse snapshot integrity, and serving publication coherence are distinct failure domains (Figure \ref{fig:recovery}) and are verified separately rather than conflated.

\begin{figure}[htbp]
\centering
\diagram{recovery}
\caption{Independent state owners and recovery contracts across container restart, Spark checkpointing, Iceberg snapshots, and MongoDB serving.}
\label{fig:recovery}
\end{figure}

To prevent torn reads when batch models and live trends update independently, serving uses **immutable MongoDB generations** guarded by cryptographic payload fingerprinting (Figure~\ref{fig:publication}):

1. **Cryptographic snapshot validation:** Compute deterministic `SHA-256` fingerprints over canonical JSON binding the input snapshot, ranking weights, model version, graph version, trend digest, and event-time horizon, rejecting any conflicting write against an already-published version.
2. **Staged generation & compatibility check:** Write all rows for the new generation under its fresh version identifier and verify cross-artifact compatibility (`model_version`, `graph_version`, `trend_version`) before exposure.
3. **Atomic promotion:** Batch snapshots validate counts and indexes on a temporary staging collection before promoting atomically via `rename(..., dropTarget=True)`. Streaming trends and hybrid snapshots flip a single active pointer document across immutable generations. This eliminates single-collection torn reads, while cross-collection batch-vs-stream alignment uses sequential `cluster_exclusive` locking on our single host (multi-node concurrency would unify all three collections under one atomic `active_manifest` pointer document).
4. **Cluster mutation locking:** Enforce exclusive locks between live stream mutations and cluster-wide batch/benchmark runs so ad-hoc experiments never contend with active streaming on the 4-core host.

Warm users receive `(0.5, 0.2, 0.3)` hybrid ranking while cold users (e.g., probe user `999999999`) receive `(0, 0, 1)` live trends (Figure~\ref{fig:freshness}). Beyond Docker Compose, Kubernetes manifests deploy the same 8-pod topology in **fixture mode** on single-node Minikube (Calico CNI, Figure~\ref{fig:k8s}) with default-deny `NetworkPolicy` isolation (DNS + API-to-MongoDB `27017` only), `LimitRange` resource caps, immutable digest pinning, and live ReplicaSet pod-kill recovery probes.

\begin{figure}[htbp]
\centering
\diagram{publication}
\caption{Atomic generation swap: full write and compatibility check precede a single pointer flip, guaranteeing zero torn reads.}
\label{fig:publication}
\end{figure}

\begin{figure}[htbp]
\centering
\diagram{user-freshness}
\caption{Warm users combine offline Personal Top-20, PageRank, and live trends (0.5, 0.2, 0.3); cold users fall back cleanly to (0, 0, 1) live trends.}
\label{fig:freshness}
\end{figure}

\begin{figure}[htbp]
\centering
\diagram{kubernetes}
\caption{Hardened 8-pod single-node Kubernetes topology (fixture mode) with Calico default-deny NetworkPolicies and sequential batch job orchestration.}
\label{fig:k8s}
\end{figure}

# Experimental Verification and Live Control Room Protocol

\calloutbox{Scope and Validity Contract (Stated Once)}{%
All measurements in this report are interpreted under four explicit boundaries: (1) event timestamps are deterministically reconstructed from relative Instacart day gaps rather than real wall-clock logs; (2) cluster execution runs on a single physical 4-core, 15\,GiB RAM (0\,B swap) container host, proving single-host bounded efficiency rather than multi-node elastic throughput; (3) offline ML scores are uncalibrated ranking margins evaluated against prior-frequency baselines; and (4) live Control Room proofs (Demos A, B, C) execute real Spark, Kafka, Iceberg, and MongoDB workloads on demand rather than replaying static caches.%
}

## Colocated experimental matrix and controlled receipts

Table \ref{tab:experiments} summarizes every verification suite alongside its verified invariant and exact execution scope.

\begin{table}[htbp]
\centering
\small
\caption{Verification suites, target invariants, and measured receipts across batch, streaming, and serving.}\label{tab:experiments}
\begin{tabular}{@{}>{\raggedright\arraybackslash}p{0.21\linewidth}>{\raggedright\arraybackslash}p{0.26\linewidth}>{\raggedright\arraybackslash}p{0.24\linewidth}>{\raggedright\arraybackslash}p{0.21\linewidth}@{}}
\toprule
\textbf{Suite / Demo} & \textbf{Workload \& budget} & \textbf{Correctness gate} & \textbf{Verified outcome}\\
\midrule
Batch Physical Plans (Table \ref{tab:iceberg-bench}) & 32.43M fact / 33.82M interaction rows; 4c / 2$\times$1,536\,MiB & SHA-256 output equality across arms & 7.10$\times$ join; 47,809$\times$ shuffle cut; 108.6$\times$ I/O\\
Offline Baselines (Table \ref{tab:subgroups}) & 131,209 official labeled users & Zero \texttt{train} leakage; subgroup split & 44.1$\times$ ALS discovery gain on \texttt{new\_to\_user}\\
Controlled Stream (C8B) & 48 events; 2 publication waves & Idempotent version ID \& row count & 12.29\,s \& 7.33\,s visibility; prior gen retained\\
Demo A: Engine Parity & Pandas vs Spark; 2,048\,MiB RSS cap & Equal outputs before timing & Live pass bar: Pandas RSS vs Driver+Worker RSS\\
Demo B: Stream Proof & 600+60 DLQ; 199 cancels; 12K burst; kill at 20 & DLQ isolation, net=0, \texttt{same query\_id} & Live pass bar: 520 unique (20 dedup), lag drain \& eviction\\
Demo C: Live Freshness & +1,000 rush; frozen model \& graph & \texttt{trend\_version} bump only & Live pass bar: $\alpha|\beta|\gamma$ shift (warm \& probe cold user)\\
\bottomrule
\end{tabular}
\end{table}

In the controlled `48`-event publication run (Figure \ref{fig:observed}), all `48` planned events were acknowledged by Kafka and consumed by Spark, advancing `trend_version` while retaining the previous immutable generation. Repeating the identical publication preserved version identity and row count; observed visibility latencies from the final watermark-advancing acknowledgement were `12.29 s` and `7.33 s` (two point observations establishing visibility, not an SLA percentile distribution).

\begin{figure}[htbp]
\centering
\diagram{observed-publication}
\caption{Controlled 48-event publication trace: versioned bundle visibility (12.29\,s and 7.33\,s) with idempotent replay.}
\label{fig:observed}
\end{figure}

## Live Control Room verification protocol (Demos A, B, C)

The FastAPI Control Room executes live, non-cached proofs across three orchestrated tracks (Figure \ref{fig:live-stream-proof}):

- **Demo A (Engine Parity & Distributed RSS):** Pauses live streaming via `cluster_exclusive`, runs identical aggregation workloads in Pandas and Spark under an equal `2,048 MiB` RSS cap, verifies output equality first, and reports **total distributed footprint (Spark Driver + Executor RSS)** against single-process Pandas RSS.
- **Demo B (Quality, Cancel Symmetry, `3.3×` Burst & Kill-Restart):** Injects (1) `600` valid + `60` malformed/duplicate events verifying `instacart.events.dlq` routing, (2) `199` purchase + `199` cancel pairs verifying net count $= 0$ and Iceberg tombstones, and (3) a `12,000 + 240` (`2,000/s`) burst plus mid-stream kill at `20` seed events followed by `20` replay + `500` new events verifying identical `query_id`, `520` unique rows (`20` dedup), lag drain, and RocksDB state eviction.
- **Demo C (Attributable Serving Freshness):** Freezes `model_version` and `graph_version`, injects a `+1,000`-event product rush, confirms `trend_version` advances, and displays exact stacked $\alpha|\beta|\gamma$ rank shifts for both a warm household and cold user `999999999`.

\begin{figure}[htbp]
\centering
\diagram{live-stream-proof}
\caption{Three-lane live streaming verification protocol covering DLQ isolation, signed cancellation symmetry, 3.3$\times$ burst backpressure, and checkpointed kill-restart recovery.}
\label{fig:live-stream-proof}
\end{figure}

# Big-Data Engineering Principles (IT4931)

Table \ref{tab:lessons} summarizes the eleven general big-data engineering principles demonstrated by this architecture. Single-host container tuning is excluded so each mechanism applies directly to multi-node Spark, Iceberg, Kafka, and serving clusters.

\begin{table}[htbp]
\centering
\small
\caption{Generalized IT4931 big-data engineering principles: cluster-scale hazard, distributed control, and verified impact.}\label{tab:lessons}
\begin{tabular}{@{}>{\raggedright\arraybackslash}p{0.16\linewidth}>{\raggedright\arraybackslash}p{0.26\linewidth}>{\raggedright\arraybackslash}p{0.30\linewidth}>{\raggedright\arraybackslash}p{0.20\linewidth}@{}}
\toprule
\textbf{System layer} & \textbf{Distributed hazard} & \textbf{Generalized big-data control} & \textbf{Verified outcome}\\
\midrule
1. Lakehouse Writes & Unsorted partitioned writes multiply open columnar writers per task & Repartition \& sort by partition key (\texttt{fanout-enabled=false}) & Bounds memory to 1 writer/task\\
2. Physical Joins & Sort-Merge on star schemas causes cluster-wide shuffle \& disk spill & Dimension broadcast on verified small lookup relations & 7.10$\times$ faster; 47,809$\times$ less shuffle\\
3. Iterative Spark RAM & SQL \texttt{.unpersist()} leaks non-SQL MLlib \& GraphX backend RDDs & Parquet lineage cut points + scope-exit backend RDD release & Zero silent factor/graph OOMs\\
4. Skew \& Combinatorics & Heavy baskets ($\binom{m}{2}$) create task stragglers \& candidate blowups & Stage-1 retrieval cap ($\le$90) + symmetric 96-part edge shuffle & Bounds 10.25B pairs \& 238M edges\\
5. Table Metadata & Flat Parquet scans all files on derived predicate expressions & Apache Iceberg manifest min/max pruning (\texttt{BatchScan}) & 141.9\,MB $\rightarrow$ 1.31\,MB (108.6$\times$ I/O)\\
6. Windowed State & Redundant sliding aggregations bloat off-heap RocksDB stores & Fold multi-horizon math (30\,s/120\,s) into one operator & Halves RocksDB state \& shuffle\\
7. Stream Elasticity & Unthrottled bursts overflow executors; lag drain $\neq$ state eviction & Separate Kafka offset caps from event-time watermarks & Safe burst queuing \& expiry\\
8. Stream Mutations & Out-of-order replays can resurrect cancelled order lines & Partitioned Iceberg \texttt{MERGE INTO} terminal cancel tombstones & Net-0 cancel; idempotent replay\\
9. Fault Boundaries & Producer ACK $\neq$ checkpoint recovery $\neq$ async side-effects & Isolate \& audit each state owner (at-most-once DLQ boundary) & Exact \texttt{query\_id} recovery proven\\
10. Serving Coherence & Cross-store batch + stream updates expose torn reads & Immutable MongoDB generations + SHA-256 atomic pointer flip & Zero torn reads; $O(40)$ latency\\
11. Unbiased Telemetry & Wall clocks \& OS page caches mask physical I/O \& total footprint & Parse completed EventLogs + measure Driver + Executor RSS & Unbiased CPU, spill, \& RSS proof\\
\bottomrule
\end{tabular}
\end{table}

# Conclusion

Using `33.82M` Instacart grocery interactions on a bounded `4`-core, `15 GiB` (`0 B` swap) cluster, this system demonstrates four verified big-data engineering outcomes:

1. **Bounded distributed storage & compute:** Streaming PyArrow ingestion, Iceberg `1.12.0` `ClusteredDataWriter` (`fanout-enabled=false`, `1` writer/task), Stage-1 candidate bounding ($\le 90$/user), `96`-partition graph skew control, and `algorithm_stage()` JVM RDD cleanup execute all **`9,170` full-scale batch tasks with `0` task failures** inside `9.7 GiB / 15 GiB` peak host RAM (`6.6 GiB` steady-state live across all 9 containers), publishing `4,124,180` user recommendations in `109.97 s` and `49,688` graph metrics in `4.57 s`.
2. **Physical-plan dominance:** Identical `SHA-256`-verified Iceberg queries achieve **`7.10×` join speedup (`47,809×` less shuffle, `0 B` spill)** and **`108.6×` manifest-pruned scan I/O reduction** (`135.36 MiB` $\rightarrow$ `1.25 MiB`).
3. **Verifiable streaming correctness:** Watermarked dual-RocksDB `30 s / 120 s` windows, `3,000/5 s` Kafka admission caps, Copy-on-Write Iceberg tombstones, and explicit at-most-once DLQ documentation separate backlog drainage from state eviction and recovery.
4. **Coherent, attributable serving:** Atomic MongoDB generation swaps eliminate torn reads while enabling millisecond warm `(0.5, 0.2, 0.3)` and cold `(0, 0, 1)` trend shifts backed by a `44.1×` ALS new-item discovery foundation.

\clearpage
\appendix

# Feature definitions {#sec:features}

\begin{table}[htbp]
\centering
\footnotesize
\caption{The ten Stage-2 binary ranker features computed strictly from chronological prior history and their normalized live importance weights.}\label{tab:features}
\begin{tabular}{@{}>{\raggedright\arraybackslash}p{0.27\linewidth}>{\raggedright\arraybackslash}p{0.13\linewidth}>{\raggedleft\arraybackslash}p{0.10\linewidth}>{\raggedright\arraybackslash}p{0.42\linewidth}@{}}
\toprule
\textbf{Feature} & \textbf{Family} & \textbf{Weight} & \textbf{Definition}\\
\midrule
\texttt{f\_recent\_streak} & User--item & 0.236 & Fraction of user's last 3 prior orders containing $p$ ($\min(1, \text{hits}_3 / 3)$).\\
\texttt{f\_reorder\_recency} & User--item & 0.212 & Normalized exponential decay score ($h=5$).\\
\texttt{f\_purchase\_ratio} & User--item & 0.186 & Fraction of user's prior orders containing $p$.\\
\texttt{f\_user\_reorder\_ratio} & User prior & 0.116 & User's overall historical reorder rate.\\
\texttt{f\_cycle\_alignment} & User--item & 0.066 & Alignment of current gap with item reorder cycle.\\
\texttt{f\_user\_avg\_basket} & User prior & 0.064 & Mean distinct items per prior order for user $u$.\\
\texttt{f\_item\_reorder\_prior} & Item prior & 0.041 & Blended item prior: $0.6 \cdot \text{reorder\_rate}_p + 0.4 \cdot \text{norm\_log}(\text{count}_p)$.\\
\texttt{f\_graph\_affinity} & Graph & 0.032 & 1-hop co-purchase strength from user's recent items.\\
\texttt{f\_als\_norm} & Collaborative & 0.031 & Normalized implicit ALS latent affinity ($r=32$).\\
\texttt{f\_graph\_pagerank} & Graph & 0.017 & Global GraphFrames PageRank centrality of $p$.\\
\bottomrule
\end{tabular}
\end{table}

\begin{figure}[htbp]
\centering
\includegraphics[width=.90\linewidth]{latex/figures/recency.pdf}
\caption{Worked recency example ($h=5$, latest order 10): two recent purchases (B) outrank three older purchases (A).}
\label{fig:recency}
\end{figure}

\clearpage

# Principal parameters

\begin{table}[htbp]
\centering
\footnotesize
\caption{Canonical single-source-of-truth parameters from \texttt{config/pipeline.yaml}.}\label{tab:parameters}
\begin{tabular}{@{}>{\raggedright\arraybackslash}p{0.37\linewidth}>{\raggedright\arraybackslash}p{0.22\linewidth}>{\raggedright\arraybackslash}p{0.33\linewidth}@{}}
\toprule
\textbf{Parameter} & \textbf{Configured value} & \textbf{Engineering role}\\
\midrule
\texttt{profiles.full.executor\_memory} & \texttt{1536m} ($\times 2$) & Batch executor JVM heap cap\\
\texttt{profiles.full.driver\_memory} & \texttt{1280m} & Batch driver JVM heap cap\\
\texttt{profiles.full.shuffle\_partitions} & \texttt{24} & Matches 4-core full-scale parallelism\\
\texttt{synthesis.read\_batch\_rows} & \texttt{65,536} & Bounded Arrow CSV streaming batch\\
\texttt{synthesis.max\_open\_fact\_writers} & \texttt{32} & Bounds concurrent Parquet write handles\\
\texttt{models.als.\{rank,max\_iter,alpha\}} & \texttt{32 / 10 / 10.0} & Implicit ALS latent size, sweeps \& confidence\\
\texttt{models.graph.partitions} & \texttt{96} & Controls 238.4M-pair graph skew\\
\texttt{models.ranker.*\_candidate\_k} & \texttt{35 / 20 / 15} (+20 pop) & Bounds Stage-1 to $\le 90$ candidates/user\\
\texttt{models.ranker.max\_train\_users} & \texttt{15,000} & Caps fitting cohort ($\le 1.35$M rows)\\
\texttt{streaming.live.\{window\_*,slide\}} & \texttt{30s / 120s / 10s} & Combined short/long/slide RocksDB window\\
\texttt{streaming.live.watermark} & \texttt{30 seconds} & Event-time finalization \& eviction bound\\
\texttt{streaming.live.max\_offsets\_per\_trigger} & \texttt{3,000} (per 5\,s) & Nominal $\sim 600$/s admission ceiling\\
\texttt{models.hybrid.\{alpha,beta,gamma\}} & \texttt{(0.5, 0.2, 0.3)} & Default warm-user $(\alpha,\beta,\gamma)$ blend\\
\bottomrule
\end{tabular}
\end{table}

\clearpage

# Historical Plain-Parquet and Cache Micro-Studies

Before migrating all batch tables to Apache Iceberg `1.12.0`, controlled plain-Parquet benchmarks (`docs/assets/current-hardening-2026-10-03.json`) established three baseline behaviors:

- **Join ratio (`7.63×`):** Sort-Merge (`17.582 s`) vs. Broadcast-Hash (`2.304 s`) on `32.43M` prior fact rows joined with `49,688` product rows (Figure~\ref{fig:joins}).
- **Plain-Parquet pruning gap (`22.25×`):** Without Iceberg manifests, a `synthetic_date` expression scanned all directories (`1.667 s`) while explicit partition keys ran in `0.075 s` (Figure~\ref{fig:pruning}). Iceberg `1.12.0` closed this gap automatically (`0.143 s`, `108.6×` less I/O, Table~\ref{tab:iceberg-bench}).
- **Cache amortization break-even ($n = 2$ uses):** With cold uncached read $U = 2.1103\text{ s}$, materialization + first use $B = 2.1756\text{ s}$, and cached reuse $R = 0.0881\text{ s}$ (`23.96×` reuse speedup), caching pays off once $n > (B - R)/(U - R) \approx 1.03$, i.e., starting at **$n = 2$ identical uses** (Figure~\ref{fig:cache}).

\begin{figure}[htbp]
\centering
\includegraphics[width=.88\linewidth]{latex/figures/joins.pdf}
\caption{Historical plain-Parquet join comparison (32.43M prior fact rows): Broadcast-Hash achieved a 7.63$\times$ median speedup.}
\label{fig:joins}
\end{figure}

\begin{figure}[htbp]
\centering
\includegraphics[width=.88\linewidth]{latex/figures/pruning.pdf}
\caption{Historical plain-Parquet 7-day scan (177,739 rows): date expressions could not prune daily directories (22.25$\times$ gap, eliminated by Iceberg manifests).}
\label{fig:pruning}
\end{figure}

\begin{figure}[htbp]
\centering
\includegraphics[width=.90\linewidth]{latex/figures/cache.pdf}
\caption{Derived total-cost cache model from cold Parquet measurements: caching breaks even at $n=2$ identical uses.}
\label{fig:cache}
\end{figure}

\clearpage

# Code-to-Artifact Traceability

\begin{table}[htbp]
\centering
\footnotesize
\caption{Direct mapping from pipeline stages to source modules, configuration owners, and persisted artifacts.}\label{tab:traceability}
\begin{tabular}{@{}>{\raggedright\arraybackslash}p{0.16\linewidth}>{\raggedright\arraybackslash}p{0.35\linewidth}>{\raggedright\arraybackslash}p{0.17\linewidth}>{\raggedright\arraybackslash}p{0.24\linewidth}@{}}
\toprule
\textbf{Stage} & \textbf{Entrypoint / Module} & \textbf{Config owner} & \textbf{Persisted artifact}\\
\midrule
CSV Clean & \texttt{src/module1/clean.py} & \texttt{synthesis} & 6 cleaned Parquet files\\
Event Gen & \texttt{src/module1/generate.py} & \texttt{synthesis} & \texttt{events.parquet} (33.82M)\\
Lakehouse Ingest & \texttt{src/module1/lakehouse\_ingest.py} & \texttt{storage.iceberg} & 7 Iceberg tables on HDFS\\
Batch Benchmarks & \texttt{src/module2/benchmarks.py} & \texttt{profiles.full} & \texttt{results/module2/live/}\\
ALS / Graph / Ranker & \texttt{src/module4/ranker.py} & \texttt{models} & \texttt{results/module4/live/}\\
MongoDB Serving & \texttt{src/module4/sink\_mongo.py} & \texttt{models.hybrid} & Versioned MongoDB collections\\
Live Streaming & \texttt{src/module3/stream.py} & \texttt{streaming.live} & RocksDB ckpt + \texttt{events.dlq}\\
Iceberg Sync & \texttt{src/module3/lakehouse\_sink.py} & \texttt{streaming.live} & \texttt{live\_events} tombstones\\
Control Room API & \texttt{src/module4/dashboard/api.py} & \texttt{dashboard} & Live Demos A, B, C + locks\\
Orchestration & \texttt{scripts/dashboard/demo.py} & \texttt{compose.yaml} & End-to-end live stack\\
\bottomrule
\end{tabular}
\end{table}
