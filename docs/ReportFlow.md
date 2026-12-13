---
title: "A Lambda Architecture for Trend-Aware Grocery Recommendation"
author: "Group 03"
date: ""
---

# Problem Statement, Architecture Rationale, and State Ownership

## Two Clocks in One Grocery Cart

Consider a shopper who orders milk every week. On a hot afternoon, sudden store-wide demand for bottled water may become relevant before the next overnight model update. These two observations describe different populations and evolve on different clocks: past baskets reflect one household's recurring habits across months, whereas a live surge reflects aggregate store demand over minutes. A practical recommendation system must preserve that distinction even when both signals enter the same ranked list.

At serving time, the system returns up to 20 products per user. A batch pipeline scores personal relevance using historical orders up to a fixed cutoff, while a streaming pipeline tracks recent net demand over completed event-time windows. A request can therefore reflect a newer demand window while keeping the personal model and product graph unchanged. A purchase by a previously unseen user contributes immediately to aggregate store demand, yet it supplies no personal history until a subsequent batch run incorporates it and publishes a new personal generation.

Framed through the Big Data 5Vs, **volume** comes from 33.82M historical order lines and 238.43M raw co-purchase pairs; **variety** spans six relational tables and JSON event payloads; **velocity** arises from controlled replay and 3.3$\times$ demand bursts; **veracity** is enforced through fail-fast preflight validation, dead-letter quarantine, and cancellation tombstones; and **value** is delivered as low-latency personalized and trend-aware top-20 lists. Table \ref{tab:executive-summary} summarizes the six headline verified outcomes before Chapters 2--5 detail the engineering controls behind each result.

\begin{table}[htbp]
\centering
\small
\begin{tabular}{@{}>{\raggedright\arraybackslash}p{0.25\linewidth}>{\raggedright\arraybackslash}p{0.31\linewidth}>{\raggedright\arraybackslash}p{0.37\linewidth}@{}}
\toprule
\textbf{Dimension} & \textbf{Verified Outcome} & \textbf{Core Engineering Control} \\
\midrule
Query join speed & \textbf{7.10$\times$ faster} (16.12 s $\rightarrow$ 2.27 s) & Spark SQL Broadcast-Hash join (0 B spill vs.\ 433 MB) \\
Selective scan I/O & \textbf{108.6$\times$ less I/O} (141.9 $\rightarrow$ 1.31 MB) & Apache Iceberg 1.12 Avro manifest min/max pruning \\
Write \& cluster stability & \textbf{9,170 tasks, 0 fails} (9.7 GiB peak) & 1 open writer/task; 11 leaked backend RDDs freed \\
Storage \& stream durability & \textbf{RF=2 failover} + 100\% dedup on kill & 2 HDFS DataNodes, Spark checkpoints, \texttt{MERGE INTO} \\
Serving freshness & \textbf{0 Spark online}; indexed \texttt{IXSCAN} & Lease-locked atomic MongoDB rename ($\le$40 blended) \\
Ranking \& discovery & \textbf{0.422 NDCG@10} (+9.1\%); \textbf{226$\times$} reach & 10-feature fusion ($\le$90 candidates/user) + ALS \\
\bottomrule
\end{tabular}
\caption[Executive summary of headline verified results]{Top six verified systems and recommendation outcomes across the full 33.82M-row pipeline on a 4-core, 15 GiB zero-swap host.}
\label{tab:executive-summary}
\end{table}

Three engineering questions guide our design and evaluation:

1. **Bounded intermediate work:** How much intermediate data does a 20-item grocery recommendation require at 33.82M rows, and which storage, partitioning, and physical-plan decisions shrink that work without altering the result?
2. **Event-time state and fault isolation:** When events arrive out of order, repeat, or cancel earlier purchases under bursty load, which state must survive a restart and which reconciliation belongs in a durable lakehouse table?
3. **Coherent low-latency serving:** Can a newer finalized demand window shift a shopper's top-20 list without retraining batch models, while preserving indexed reads and preventing torn cross-store snapshots?

\begin{figure}[htbp]
\centering
\diagram{two-clocks}
\caption[Two-clock recommendation tension]{Two clocks in one grocery cart: household habits evolve slowly over weekly orders, while store-wide demand surges emerge in minutes.}
\label{fig:two-clocks}
\end{figure}

## Background, Related Work, and Architectural Rationale

Online grocery recommendation combines complementary signals studied across recommender systems and distributed data engineering. Global popularity supplies a low-cost backfill, whereas personal purchase frequency captures strong repeat habits. Implicit-feedback Alternating Least Squares (ALS) factorizes sparse user--item interactions by separating binary preference from observation confidence \citep{hu2008}, while co-purchase graphs and stationary PageRank capture catalog topology across baskets \citep{dave2016}. On the systems side, Lambda architectures separate immutable historical batch computation from low-latency stream aggregation \citep{marz2015}, whereas Kappa architectures replay all state from a single durable log. Apache Spark unifies distributed SQL optimization and event-time Structured Streaming \citep{armbrust2015,armbrust2018,sparkguide}; HDFS provides distributed block storage; Parquet provides columnar compression; Apache Iceberg adds snapshot isolation and manifest-level file metadata \citep{icebergwrites}; Kafka decouples producers from consumers; and MongoDB serves indexed document reads.

A natural architectural question is why this system pairs a Lambda architecture \citep{marz2015} with Apache Iceberg \citep{icebergwrites} instead of collapsing everything into a single streaming-only Kappa pipeline or keeping plain Parquet directories on HDFS.

Two workload properties rule out pure Kappa on bounded hardware. First, our batch layer executes global iterative algorithms over the entire historical corpus: implicit Alternating Least Squares (ALS) performs 10 alternating block-matrix passes over 32.43 million prior purchase lines, and GraphFrames PageRank performs 10 iterative message-passing rounds over a co-purchase graph constructed from 238.43 million raw basket pairs. Incremental streaming approximations of global matrix factorization and stationary graph centrality either accumulate unbounded state or drift from exact global statistics. Second, retraining and evaluating next-basket models requires strict, reproducible chronological snapshots where held-out evaluation baskets are provably excluded from every shared feature. Maintaining an immutable historical batch layer alongside a bounded-state streaming layer solves both constraints directly without forcing streaming operators to retain multi-month interaction histories.

Replacing plain HDFS Parquet directories with Apache Iceberg 1.12.0 solves three operational weaknesses of raw Parquet: (1) Hive-style directory pruning breaks whenever queries wrap timestamp columns in date functions, (2) raw Parquet directories offer no atomic row-level `MERGE INTO` updates or cancellation tombstones for late streaming corrections, and (3) streaming micro-batch appends without atomic compaction and snapshot expiration degrade HDFS NameNode metadata over time. Figure \ref{fig:arch} gives the complete end-to-end topology before Chapters 2--4 examine each layer in detail.

\begin{figure}[htbp]
\centering
\diagram{architecture}
\caption[End-to-end Lambda and Apache Iceberg architecture]{Decoupled batch, speed, lakehouse ACID, and serving paths sharing product identifiers while isolating compute and state.}
\label{fig:arch}
\end{figure}

## Zero-Swap Resource Boundary and Cross-Owner Consistency Model

All full-scale batch, lakehouse, streaming, and serving workloads run on a deliberately constrained evaluation host: **4 CPU cores, 15 GiB RAM, and 0 B swap**. Zero swap turns memory management from a soft tuning exercise into a hard systems boundary: any daemon or executor exceeding physical memory triggers an immediate Linux kernel out-of-memory kill (`SIGKILL`) rather than gradual paging. Every distributed control documented in this report (explicit daemon ceilings, clustered sorted writes, candidate capping, backend RDD release, offset admission, and RocksDB off-heap state) exists to guarantee deterministic completion under that physical constraint while transferring unchanged to multi-node YARN or Kubernetes clusters.

Table \ref{tab:state-ownership} defines the four independent durable state owners. The system does **not** claim distributed cross-store ACID transactions across Kafka, HDFS, and MongoDB. Instead, it enforces an explicit **per-owner monotonic consistency contract**: Kafka offsets track durable replay progress; Spark checkpoints preserve streaming query identity and deduplication state; Apache Iceberg provides single-table ACID snapshot isolation (explicitly per table rather than cross-table); and MongoDB enforces atomic single-collection promotion gated by a readiness document. Online serving is therefore eventually consistent between the active batch generation and the newest finalized trend window, while guaranteeing that no request ever observes a half-written batch table or a partially published trend bundle.

\begin{table}[htbp]
\centering
\small
\begin{tabular}{@{}>{\raggedright\arraybackslash}p{0.23\linewidth}>{\raggedright\arraybackslash}p{0.37\linewidth}>{\raggedright\arraybackslash}p{0.34\linewidth}@{}}
\toprule
\textbf{State owner} & \textbf{Engineering question answered} & \textbf{Durable boundary} \\
\midrule
Kafka partition offsets & Which replay records remain to be consumed? & Committed offset per partition across 4 topic partitions \\
Spark checkpoint \& RocksDB & Which event IDs and open windows survive restart? & Query identity, offset frontier, and watermarked state store \\
Apache Iceberg snapshots & Which order lines are active vs.\ cancelled at version $v$? & Single-table atomic HDFS manifests and cancellation tombstones \\
MongoDB serving snapshots & Which complete batch and trend lists can a request blend? & Atomic collection rename + readiness gate (zero torn reads) \\
\bottomrule
\end{tabular}
\caption[Durable state ownership across the architecture]{Four independent state owners separating message replay, streaming operator recovery, lakehouse ACID history, and serving visibility.}
\label{tab:state-ownership}
\end{table}

\begin{figure}[htbp]
\centering
\diagram{scaling-wall}
\caption[Workload-to-infrastructure mapping]{Direct mapping from physical bottlenecks on 33.82M rows to the distributed storage, compute, streaming, and serving components.}
\label{fig:scaling-wall}
\end{figure}

# Bounded Ingestion, Leakage-Free Splits, and Two-Stage Modeling

## Bounded Ingestion, Preflight Validation, and Deterministic Replay

Ingesting 33.82 million relational order lines inside a 15 GiB host requires strict memory bounding before Spark or HDFS is even invoked. Raw CSV files are validated and converted to typed Parquet in bounded chunks: the 32.43M-row prior order-line table is streamed in **2,000,000-row chunks**, event synthesis reads source facts in **65,536-row batches** across **2,000-user windows**, and temporary partition fanout is capped at **32 open writers**. Narrow integer and floating-point types (8-bit flags and department IDs, 16-bit order positions and aisle IDs, 32-bit entity identifiers, and 32-bit day gaps) cut memory footprints sharply compared with default 64-bit pandas inference.

During cleaning, six domain integrity rules execute fail-fast before any downstream job starts:

- **First-order and cap-30 gap reconstruction:** Missing inter-order gaps on a shopper's first order (`order number = 1`) are normalized to `0.0`. Because Instacart caps reported gaps at 30 days even when longer intervals elapsed, capped records are reconstructed to the minimum weekday-consistent gap in $[30, 36]$ days that aligns with the observed day-of-week difference.
- **Referential and domain validation:** Preflight checks enforce valid integer bounds (`day of week` in $[0, 6]$, `hour of day` in $[0, 23]$, binary reorder flags), strip non-breaking spaces from product names, retain unpurchased catalog SKUs so dimension joins stay complete, verify contiguous cart positions starting at 1, and assert zero overlap between prior and held-out evaluation order identifiers.

Because the public Instacart dataset \citep{instacart2017} provides relative inter-order day gaps rather than absolute wall-clock timestamps, offline training and evaluation rely strictly on observed order sequence numbers. For streaming verification, ingestion deterministically synthesizes event timestamps using entity-keyed SplitMix64 hashing (seed 42) over a **4-week initial scatter window** in the live profile, paired with exponential inter-event deltas (mean 30 seconds, clamped to $[5, 120]$ seconds). Entity-keyed hashing guarantees batch-size invariance: the exact same timestamp sequence is produced regardless of chunk boundaries, while clearly acknowledging that synthetic replay timing cannot establish real-world store surge frequency.

## Data Grain, Skew, and Leakage-Free Chronological Splits

The dataset spans six relational tables at four distinct grains: orders, order lines (prior and official held-out evaluation), products, and catalog hierarchy (aisles and departments). Distinguishing order grain from line grain is essential because every join or self-join changes the unit of work: a single 8-item basket represents 1 order, 8 purchase lines, and 28 unordered product pairs.

\begin{table}[htbp]
\centering
\small
\begin{tabular}{@{}lr>{\raggedright\arraybackslash}p{0.48\linewidth}@{}}
\toprule
\textbf{Population} & \textbf{Count} & \textbf{Analytical and operational role} \\
\midrule
All order records & 3,421,083 & User timelines and order sequence across prior, evaluation, and test \\
Prior baskets & 3,214,874 & Historical feature extraction and co-purchase graph construction \\
Prior purchase lines & 32,434,489 & Batch aggregations, ALS factorization, and graph pairs \\
Official held-out lines & 1,384,617 & Held-out next-basket evaluation truth (never used in training) \\
Users with prior history & 206,209 & Full batch scoring population published to MongoDB \\
Users with labeled next basket & 131,209 & Official offline evaluation cohort \\
Catalog products (SKUs) & 49,688 & Complete item universe (134 aisles, 21 departments) \\
\bottomrule
\end{tabular}
\caption[Instacart dataset populations and roles]{Dataset populations across the six Instacart tables and their separation across feature extraction, scoring, and evaluation.}
\label{tab:dataset}
\end{table}

Two empirical distributions govern both modeling and infrastructure choices. First, **58.97\%** of all prior purchase lines are reorders of previously bought products, making personal purchase frequency a formidable baseline. Second, purchase volume is heavily head-skewed: the top **1\%** of catalog products account for **42.8\%** of prior lines and the top **10\%** account for **81.4\%** (Figure \ref{fig:concentration}). Covering both habitual staples and long-tail discovery requires combining tabular history, iterative collaborative filtering, and co-purchase graph structure.

\begin{figure}[htbp]
\centering
\includegraphics[width=.90\linewidth]{latex/figures/product-concentration.pdf}
\caption[Cumulative product purchase concentration]{Cumulative prior purchase share across 49,688 catalog products: the top 1\% of SKUs generate 42.8\% of volume and the top 10\% generate 81.4\%.}
\label{fig:concentration}
\end{figure}

Evaluating next-basket recommendation without temporal leakage requires separating internal ranker fitting from final batch scoring and held-out testing (Figure \ref{fig:temporal-split}). For a shopper with four prior baskets and one official labeled basket, internal model fitting uses baskets 1--3 for features and basket 4 as the binary label (1 if purchased in basket 4, 0 otherwise). Critically, collaborative factors, co-purchase graph edges, and item popularity priors are all recomputed exclusively from the internal history split; excluding basket 4 only from per-user counts would still leak basket 4 through shared ALS and graph features. For final batch scoring across all 206,209 users, all prior baskets supply features while the official held-out evaluation split (131,209 users) remains strictly untouched until evaluation.

\begin{figure}[htbp]
\centering
\diagram{temporal-split}
\caption[Chronological train, score, and evaluation split]{Leakage-free chronological separation: internal ranker training rebuilds all shared features on orders $1\dots n-1$ to predict order $n$; final scoring uses all prior orders; official evaluation holds out the final labeled basket.}
\label{fig:temporal-split}
\end{figure}

To ground how historical features behave across shoppers with different cadences, consider a user with four eligible orders in which a product appears in orders 1, 2, and 4. Its purchase ratio is $3/4 = 0.75$. Relative to the latest order (order 4), its order-position ages are 3, 2, and 0. With a recency half-life of $h = 5$ order positions, the raw recency score is:

$$R = 2^{-3/5} + 2^{-2/5} + 2^{0} = 0.6598 + 0.7579 + 1.0000 = 2.4176.$$

Dividing by the user's maximum raw recency score normalizes the signal into $[0, 1]$. Meanwhile, two of the three most recent orders contain the item, giving a recent streak of $2/3 = 0.667$. Measuring decay in order positions rather than wall-clock days prevents weekly shoppers and monthly shoppers from being penalized asymmetrically.

## Two-Stage Candidate Bounding, Implicit ALS, and Ranker Trade-Offs

Scoring every user against every product would materialize $206{,}209 \times 49{,}688 = 10{,}246{,}112{,}792$ user--product pairs (82 GB per 64-bit floating-point column, exceeding 800 GB for a ten-feature matrix before join overhead). To keep feature assembly bounded inside 1,536 MiB Spark executors, Stage 1 constructs a deduplicated union of at most **90 candidates per user** from four complementary retrievers: up to 35 personal historical items, 20 implicit ALS collaborative neighbors \citep{hu2008}, 15 one-hop co-purchase graph neighbors, and 20 global popular items (Figure \ref{fig:candidates}). To prevent prolific shoppers from exploding the graph retrieval join, one-hop graph expansion is explicitly bounded to each shopper's **top 8 historical anchor items**, expanding at most **10 co-purchased neighbors per anchor** before keeping the top 15 aggregated candidates per user. Across all 206,209 users, Stage-2 feature assembly is strictly capped at $\le 18{,}558{,}810$ pairs (a 552$\times$ reduction).

\begin{figure}[htbp]
\centering
\diagram{candidates}
\caption[Two-stage candidate bounding]{Stage-1 candidate union narrows 10.25 billion possible pairs to at most 90 candidates per user ($\le$18.56M total pairs) before Stage-2 feature assembly.}
\label{fig:candidates}
\end{figure}

Two modeling design decisions directly reflect distributed systems constraints:

1. **Log-compressed implicit ALS confidence and block partitioning:** In implicit-feedback ALS, confidence scales linearly with interaction strength ($c_{ui} = 1 + \alpha r_{ui}$, with $\alpha = 10.0$). Feeding raw purchase counts allows a shopper buying bananas 90 times to dominate squared loss and distort latent factors for every other aisle. We therefore compress interaction counts logarithmically ($r_{ui} = 1 + \ln(1 + \text{count})$) and configure latent rank 32, L2 regularization 0.1, 10 iterations, and **$16 \times 16$ distributed user/item blocks** (block size 512, dropping cold-start factor rows during internal transforms) so each alternating least-squares shuffle fits cleanly inside 1,536 MiB executors.
2. **Standardized L2 Logistic Regression over GBDT or neural rankers:** Stage 2 assembles ten features per candidate (full dictionary in Appendix A), standardizes them to zero mean and unit variance, and fits an unweighted L2-regularized binary logistic regression (regularization 0.05, max 20 iterations) on up to **15,000 deterministically hashed users** before scoring all 206,209 users in parallel. Within the 90-candidate pool, positive labels correspond to the ~10 items in the next basket against ~80 negatives. We chose distributed Spark MLlib convex logistic regression over gradient-boosted trees or deep neural networks because it fits in a single distributed pass with zero driver-side data collection, provides transparent normalized feature weights, and scales linearly across executors, trading away nonlinear feature-interaction capacity in favor of bounded memory and operational simplicity. Because Stage-1 recall caps what Stage 2 can ever see (0.53703 on the official holdout), candidate recall is tracked as a separate diagnostic, and Stage-2 outputs are treated strictly as uncalibrated ranking margins.

\clearpage
# Bounded Distributed Batch and Apache Iceberg Execution

## Lambda + Iceberg Architecture and Exact 15 GiB Memory Accounting

Figure \ref{fig:arch} in Section 1.2 outlines the complete Lambda and Apache Iceberg 1.12.0 topology. Cleaned relational tables and deterministic replay feeds land on HDFS under a Hadoop-backed Iceberg catalog. Spark batch jobs \citep{armbrust2015} compute prior product, department, user, and hour-of-day KPIs while preserving strict entity grains across every join (order--product facts, user aggregates, user--product candidates, and product-level PageRank) to prevent silent join fanout and distorted denominators. Batch jobs then materialize reusable user features back into Iceberg, fit ALS, GraphFrames PageRank \citep{dave2016}, and the Stage-2 logistic ranker, and publish validated snapshots to MongoDB. In parallel, Kafka ingests purchase and cancellation events for Spark Structured Streaming \citep{armbrust2018,sparkguide} and incremental Iceberg reconciliation.

Running HDFS, Kafka, MongoDB, Spark Master, two Spark Workers, and FastAPI concurrently on a 15 GiB host with zero swap immediately exposes why default container ergonomics fail: uncapped JVM heaps across Kafka, HDFS, and Spark reserve more than 5 GiB before a single Spark executor starts, causing kernel OOM kills mid-shuffle. Table \ref{tab:memory-budget} accounts for every container memory ceiling explicitly. Nominal JVM heaps plus MongoDB's 1.5 GiB WiredTiger cache and the active batch Spark job sum to **9,088 MiB (8.875 GiB)** across Kafka, HDFS (NameNode plus two `RF=2` DataNodes), Spark, and MongoDB. Measured peak host RSS reaches **9.7 GiB** due to JVM metaspace, native off-heap buffers, Python worker processes, and Linux OS page cache, leaving over 5 GiB of headroom against the 15 GiB zero-swap wall and settling to **6.6 GiB steady-state live RAM** once batch completes (`9,170` Spark tasks, `0` failures).

\begin{table}[htbp]
\centering
\small
\begin{tabular}{@{}>{\raggedright\arraybackslash}p{0.26\linewidth}r>{\raggedright\arraybackslash}p{0.43\linewidth}@{}}
\toprule
\textbf{Service / workload} & \textbf{Nominal cap} & \textbf{Role and memory boundary} \\
\midrule
Kafka KRaft broker & 512 MiB & JVM heap; bounded log retention (24 h / 2 GiB) \\
HDFS NameNode + 2 DataNodes & 1,536 MiB & $3 \times 512$ MiB heaps; \texttt{RF=2} replication \& 1 s heartbeats \\
Spark Master + 2 Workers & 1,152 MiB & $3 \times 384$ MiB daemon heaps (workers expose $2 \times 3{,}584$ MiB slots) \\
MongoDB 7.0 WiredTiger cache & 1,536 MiB & 1.5 GiB explicit WiredTiger cache ceiling for indexed serving \\
Active Batch Spark job & 4,352 MiB & 1,280 MiB driver + $2 \times 1{,}536$ MiB executors (4 cores, 24 shuffle parts) \\
\midrule
\textbf{Total nominal cap (batch peak)} & \textbf{9,088 MiB (8.875 GiB)} & \textbf{Observed host peak: 9.7 GiB RSS (6.6 GiB steady live; 0 OOMs)} \\
\bottomrule
\end{tabular}
\caption[Exact 15 GiB zero-swap host memory budget]{Container-by-container memory accounting explaining how full-scale 33.82M-row execution stays safely inside 15 GiB RAM with zero swap.}
\label{tab:memory-budget}
\end{table}

## Taming Quadratic Graph Expansion and Distinguishing Graph Signals

Co-purchase graph construction is the sharpest memory-skew bottleneck in grocery analytics. A basket of $m$ distinct products emits $m(m-1)/2$ unordered pairs via a self-join on order identifier with strict product-ID ordering ($p_1 < p_2$): a 10-item basket produces 45 pairs, whereas a 100-item basket produces 4,950. Across the 3.21M prior baskets, just **303,410 baskets** with more than 20 items (**9.4\%** of orders) generate **113,678,023 of 238,428,378** raw pair occurrences (**47.7\%**, Figure \ref{fig:basket-expansion}).

\begin{figure}[htbp]
\centering
\includegraphics[width=.90\linewidth]{latex/figures/basket-expansion.pdf}
\caption[Quadratic basket-to-pair expansion skew]{Basket-size skew across 3.21M prior orders: baskets larger than 20 items represent 9.4\% of orders but generate 47.7\% of all 238.43M raw co-purchase pairs.}
\label{fig:basket-expansion}
\end{figure}

To prevent large-basket keys from creating straggler tasks and exhausting executor shuffle memory, the pipeline aggregates pair support first, prunes noisy single-occurrence edges (`support` $\ge 2$), duplicates undirected edges into directed pairs, and repartitions the edge table by source product across **96 partitions** before running iterative GraphFrames PageRank (reset probability 0.15, 10 iterations). We chose distributed topology-only GraphFrames PageRank over single-node graph libraries (which require pulling the full edge list into driver RAM) and over per-user personalized PageRank (which would multiply compute by 206,209 users). Importantly, co-purchase edge counts, personal one-hop graph affinity, and global PageRank measure three distinct signals (Table \ref{tab:graph-distinction}).

\begin{table}[htbp]
\centering
\small
\begin{tabular}{@{}>{\raggedright\arraybackslash}p{0.19\linewidth}>{\raggedright\arraybackslash}p{0.13\linewidth}>{\raggedright\arraybackslash}p{0.36\linewidth}>{\raggedright\arraybackslash}p{0.24\linewidth}@{}}
\toprule
\textbf{Signal} & \textbf{Scope} & \textbf{Example interpretation (Milk, Cereal, Salt)} & \textbf{Role in pipeline} \\
\midrule
Co-purchase edge weight & Product pair & Milk--Cereal co-occur often; Salt--Cereal rarely & Graph edge filter ($\ge 2$) \\
1-hop graph affinity & User--product & High for Cereal if shopper buys Milk frequently & Stage-1 retrieval + Stage-2 feature \\
Global PageRank & Single product & High for Milk (hub across many baskets), low for niche SKUs & Stage-2 feature + online centrality prior \\
\bottomrule
\end{tabular}
\caption[Distinction among co-purchase edge weight, personal affinity, and PageRank]{Three distinct graph quantities computed from the same co-purchase network and their separate roles in retrieval, ranking, and online serving.}
\label{tab:graph-distinction}
\end{table}

## Iceberg Metadata Internals, Clustered Writes, and JVM RDD Lifecycle

Apache Iceberg 1.12.0 runs on HDFS using its `HadoopCatalog` metadata tree: a pointer file (`version-hint`) tracks the latest immutable table metadata JSON, which points to an Avro manifest list referencing individual manifest files. Each manifest file stores per-file column lower and upper bounds alongside partition tuples for immutable Parquet data files. This tree delivers atomic single-table commits on HDFS via atomic file renames, while carrying an explicit architectural boundary: `HadoopCatalog` relies on filesystem rename semantics suited to serialized single-writer batch and controlled sync jobs, whereas multi-writer concurrent production deployments require a catalog service (REST, Hive Metastore, or Nessie) with atomic compare-and-swap locking.

Two severe out-of-memory failures surfaced only at full 33.82M-row scale and required generalizable distributed fixes rather than larger hardware:

1. **Clustered sorted Iceberg writes (fixing ~60 open Parquet writers/task):** Writing 33.82M event rows partitioned by calendar day with Spark's default unsorted fanout writer forces each task to maintain dozens of open Parquet row-group buffers simultaneously (up to ~60 columnar buffers across two concurrent tasks per executor), immediately exhausting 1,536 MiB heaps. Repartitioning and sorting input rows by partition key while disabling fanout forces Iceberg's clustered writer to hold **exactly one open columnar writer per task**, committing all 7 Iceberg tables cleanly in roughly 3 minutes (Figure \ref{fig:lakehouse-write}).
2. **Breaking Catalyst lineages and reclaiming leaked MLlib/GraphX RDDs:** Wide multi-stage DataFrames should never be cached with disk-only RDD persistence (which retains the Catalyst lineage and row-oriented JVM serialization); materializing stage outputs to HDFS Parquet truncates the DAG cleanly in compressed columnar blocks. Equally important, calling DataFrame unpersist in PySpark only evicts entries from Spark SQL's cache manager; it does **not** release internal Scala RDDs registered directly on `SparkContext` by `ALS` or GraphX `PageRank`. Wrapping iterative algorithms in a lifecycle scope that materializes outputs to Parquet, reloads them cleanly, and diffs the persistent RDD registry before and after scope exit deterministically freed **9 GraphX** and **2 MLlib** leaked backend RDDs. In addition, bounding Spark UI retention (50 jobs, 100 stages, 50 SQL executions) prevented silent driver heap accumulation across long multi-stage runs.
3. **HDFS `RF=2` replication and DataNode failover:** Because our 15 GiB host cannot fit a 3-DataNode rack without starving Spark executors, HDFS runs two DataNodes with replication factor `RF=2` (1 s heartbeats, 6 s stale-node detection, and `avoid.read.stale.datanode = true`), reserving `RF=3` for multi-rack production clusters. When one DataNode is stopped during the live failover drill, the NameNode marks it stale and WebHDFS redirects reads seamlessly to the surviving replica (verified via byte-identical `SHA-256` digests), while blocks remain in an under-replicated state until the second DataNode rejoins.

\begin{figure}[htbp]
\centering
\diagram{lakehouse-write}
\caption[Clustered sorted Iceberg write vs.\ unsorted fanout OOM]{Repartitioning and sorting by partition key with Iceberg's clustered writer bounds each task to a single open columnar writer instead of exhausting executor memory.}
\label{fig:lakehouse-write}
\end{figure}

\FloatBarrier
## Controlled Physical-Plan Verification on Apache Iceberg 1.12.0

A sharp systems question is whether Spark's Adaptive Query Execution (AQE) and automatic broadcast threshold (10 MB) would hide physical-plan differences during benchmarking. While AQE and auto-broadcast remain **enabled in production batch jobs**, our physical-plan benchmark arms explicitly disable AQE and automatic broadcast inside isolated test sessions so Sort-Merge vs.\ Broadcast-Hash measures the exact physical operator difference cleanly. Every benchmark verifies `SHA-256`-identical aggregated outputs across three measured repetitions (after one warmup) on the live Iceberg 1.12.0 cluster using **24 shuffle partitions** (replacing Spark's default 200 to avoid tiny-task scheduling overhead on 4 cores while keeping per-partition shuffle buffers bounded; Figures \ref{fig:catalyst-plan}--\ref{fig:iceberg-bench} and Table \ref{tab:iceberg-bench}).

\begin{figure}[htbp]
\centering
\diagram{catalyst-plan}
\caption[Sort-Merge vs.\ Broadcast-Hash physical execution plan]{Broadcasting small dimension tables removes fact-table shuffling, sorting, and disk spill while producing identical department aggregates.}
\label{fig:catalyst-plan}
\end{figure}

\begin{figure}[htbp]
\centering
\includegraphics[width=.96\linewidth]{latex/figures/iceberg-benchmarks.pdf}
\caption[Live Apache Iceberg 1.12.0 join and selective-scan benchmarks]{Live Iceberg 1.12.0 measurements on 4 cores ($2\times 1{,}536$ MiB executors, 24 shuffle partitions, median of 3 runs, identical outputs): (a) Broadcast-Hash join eliminates 292.2 MB shuffle and 433 MB spill for a 7.10$\times$ speedup; (b) Iceberg manifest pruning cuts 7-day scans by 108.6$\times$ in read bytes and closes the date-expression gap to 1.31$\times$.}
\label{fig:iceberg-bench}
\end{figure}

\begin{table}[htbp]
\centering
\small
\begin{tabular}{@{}>{\raggedright\arraybackslash}p{0.24\linewidth}>{\raggedright\arraybackslash}p{0.24\linewidth}>{\raggedright\arraybackslash}p{0.24\linewidth}>{\raggedright\arraybackslash}p{0.21\linewidth}@{}}
\toprule
\textbf{Experiment} & \textbf{Baseline arm} & \textbf{Optimized arm} & \textbf{Verified effect} \\
\midrule
Small local join counterexample (795K rows) & Sort-Merge: 1.041 s & Broadcast-Hash: 1.062 s & No speedup at small scale (broadcast overhead matches shuffle) \\
Full Iceberg join (32.43M prior lines) & Sort-Merge: 16.117 s (292.21 MB shuffle; 402.65 MB mem / 30.28 MB disk spill) & Broadcast-Hash: 2.271 s (6.11 KB shuffle; 0 B spill) & \textbf{7.10$\times$ faster}; fact shuffle and 433 MB spill eliminated \\
7-day selective scan (581,017 rows / 33.82M) & Full scan: 1.683 s (141.94 MB, 67 tasks) & Date expr: 0.143 s; Partition key: 0.109 s (both 1.31 MB, 3 tasks) & \textbf{108.6$\times$ less I/O} vs.\ full scan; 1.31$\times$ between equivalent filters \\
Repeated Iceberg aggregation & Uncached: 2.158 s & Explicit cache reuse: 2.095 s & Warm OS page cache leaves negligible margin to amortize build cost \\
\bottomrule
\end{tabular}
\caption[Full-scale Iceberg physical benchmarks and small-scale counterexample]{Physical plan benchmarks comparing small-scale and full-scale joins, Iceberg manifest pruning, and cache amortization.}
\label{tab:iceberg-bench}
\end{table}

Three engineering findings emerge directly from Table \ref{tab:iceberg-bench}. First, contrasting the 795K-row local run (1.041 s vs.\ 1.062 s) against the 32.43M-row cluster run (16.117 s vs.\ 2.271 s) proves why physical plans cannot be extrapolated from small datasets: broadcast distribution only pays off once fact-table shuffle and disk spill dominate execution. Second, in our separate historical plain-Parquet baseline (Appendix C, within-environment ratio), wrapping a timestamp column in a date expression defeated Hive directory pruning and incurred a 22.25$\times$ penalty; Iceberg's manifest evaluator inspects per-file min/max bounds inside Avro manifests and prunes 64 of 67 files *before opening a single Parquet footer*, compressing equivalent 7-day queries down to 1.31 MB across 3 tasks (1.31$\times$ parity). Third, explicit Spark caching must be weighed against warm Linux OS page caches: when uncached and cached reuse differ by only 63 ms (2.158 s vs.\ 2.095 s), pinning executor memory competes needlessly with joins and iterative ML.

\FloatBarrier
# Event-Time Streaming, Lakehouse ACID, Fault Isolation, and Serving

## Dual-Horizon Demand Scoring and RocksDB Stateful Execution

Aggregate volume alone cannot distinguish an emerging store surge from steady background demand. Figure \ref{fig:demand-patterns} illustrates two products with identical 120-second net counts ($C_l = 20$): the first concentrates $C_s = 10$ purchases into the latest 30 seconds, while the second records only $C_s = 2$. Combining short-horizon net count $C_s$ ($S = 30\text{ s}$) and long-horizon net count $C_l$ ($L = 120\text{ s}$) yields a volume-regularized burst velocity score:

$$v = \frac{(L/S)\, C_s}{C_l + 1} \ln(1 + C_s),$$

where $(L/S)\,C_s/(C_l+1)$ measures short-to-long rate acceleration and $\ln(1 + C_s)$ dampens single-event noise, producing **4.567** for the emerging burst versus **0.419** for dispersed demand. Within each finalized window, velocity and log-scaled long volume are max-normalized into $[0, 1]$ and blended ($0.7 / 0.3$).

Three streaming state-management choices keep the speed layer bounded inside two 768 MiB executors:

1. **RocksDB off-heap state store over JVM heap state:** Spark's default HDFS-backed state store retains all open window keys inside JVM heap memory, triggering stop-the-world GC pauses and heap OOMs under bursts. Switching to `RocksDBStateStoreProvider` stores state in native off-heap memtables and local SSTables while checkpointing incremental delta snapshots to HDFS.
2. **Chained watermarked operators and 12-pane state math:** The pipeline applies one 30-second event-time watermark, chains event-ID deduplication (State Store 1) directly into a single 120-second sliding window with a 10-second slide (State Store 2), and computes the 30-second short count conditionally inside that same aggregation (`event time` $\ge$ `window end - 30 s`, summing $+1$ for purchases and $-1$ for cancels, floored at 0). Folding both horizons into one aggregation eliminates a third RocksDB store. Because a 120-second window sliding every 10 seconds assigns every event to **$120 / 10 = 12$ overlapping panes**, state size scales directly with $(\text{active SKUs} \times 12\text{ panes}) + (\text{event rate} \times 30\text{ s dedup horizon})$.
3. **Append mode, static per-batch ranking, and dual time-scale profiles:** Global top-20 ranking and cross-product max-normalization require seeing *all* products finalized for a given window end, an operation Spark cannot execute inside a continuous stateful operator. Running the query in `append` mode emits each window strictly once after event time passes $\text{window end} + 30\text{ s}$, handing a static DataFrame to micro-batch ranking. Two configured time-scale profiles separate accelerated historical replay (30 m / 120 m windows, 5 m slide, 10 m watermark, 25,000 offsets / 10 s) from real-time live verification (30 s / 120 s windows, 10 s slide, 30 s watermark, 3,000 offsets / 5 s).

\begin{figure}[htbp]
\centering
\includegraphics[width=.96\linewidth]{latex/figures/demand-patterns.pdf}
\caption[Emerging burst vs.\ dispersed demand under identical 120-second volume]{Two products share $C_l = 20$ over 120 seconds, but the 30-second sub-window cleanly separates an active burst (4.567) from dispersed demand (0.419).}
\label{fig:demand-patterns}
\end{figure}

\begin{figure}[htbp]
\centering
\diagram{watermark}
\caption[Event-time watermark progression and state eviction]{The 30-second event-time watermark bounds late-arrival acceptance and triggers RocksDB state eviction only as event time advances.}
\label{fig:watermark}
\end{figure}

## Backpressure Admission, Quarantine, and Fault Isolation

Under a 2,000 events/s burst, unbounded micro-batches would overwhelm 768 MiB executors. Producers key Kafka messages by `user_id` across **4 topic partitions**, preserving per-user event order within each partition while distributing load evenly across Spark tasks. Capping Kafka offset admission at **3,000 offsets per 5-second trigger** (~600 events/s nominal ceiling) forces traffic surges to buffer durably inside those 4 partitions rather than crashing Spark (Figure \ref{fig:backpressure}). Note that **draining Kafka lag is distinct from evicting RocksDB state**: zero consumer lag only proves that Spark caught up to the offset frontier, whereas RocksDB rows expire solely when newer event timestamps push the watermark past `window end + 30 s`.

\begin{figure}[htbp]
\centering
\diagram{backpressure}
\caption[Offset-capped Kafka backpressure vs.\ event-time watermark eviction]{Admission control caps per-trigger memory while Kafka absorbs bursts; state eviction depends strictly on event-time watermark progression.}
\label{fig:backpressure}
\end{figure}

Operational reliability requires isolating five distinct fault and recovery boundaries rather than treating a container restart as end-to-end exactly-once recovery (Figure \ref{fig:recovery}):

- **Malformed payload quarantine (DLQ trade-off):** Both the streaming parser and dead-letter selector share the identical native Spark JSON schema. Rather than splitting the streaming DataFrame into dual sinks with separate checkpoints (which would double Kafka reads on every clean batch), a driver-side side-channel re-reads committed offset ranges containing malformed records and publishes them to the dead-letter topic with broker acknowledgements. The explicit trade-off is documented upfront: DLQ quarantine is **at-most-once** if the driver crashes mid-batch.
- **Checkpoint recovery:** Killing and restarting the streaming container proves real recovery only if the restarted query retains its original query identity, advances past the prior batch ID, reaches every partition's acknowledged offset, and suppresses all 20 replayed duplicate event IDs from restored RocksDB state.
- **In-window vs.\ post-window cancellation:** Matched purchase/cancel pairs inside the 120-second window sum cleanly to zero inside RocksDB, while cancellations arriving after window closure are reconciled durably in Iceberg below.

\begin{figure}[htbp]
\centering
\diagram{recovery}
\caption[Five independent streaming fault and recovery boundaries]{Isolating container restarts, RocksDB checkpoint continuity, at-most-once Kafka DLQ quarantine, durable Iceberg reconciliation, and atomic serving promotion.}
\label{fig:recovery}
\end{figure}

## Lakehouse ACID: Deterministic Tombstones, Idempotent Offset Bookmarks, and Compaction

A cancellation requires two distinct representations in a Lambda system. The streaming window answers *"how much net demand remains right now?"* because reopening closed historical windows for late cancellations would destroy bounded streaming state. The Iceberg live-events table answers *"is this specific order--product line currently active or cancelled?"*

The table uses hidden daily partitioning (`days(event_ts)`) and a table-property semantics contract enforcing one terminal row per `(order_id, product_id)` (Figure \ref{fig:lakehouse-acid}). Before executing `MERGE INTO`, each incremental Kafka slice applies deterministic tie-breaking per order--product pair: **cancellations strictly dominate purchases**, followed by latest event timestamp, followed by lexicographic event ID. Inside the `MERGE INTO` statement, an existing purchase transitions to a durable **cancellation tombstone** that can never be resurrected by late or replayed purchases.

Two Lakehouse storage engineering properties warrant explicit attention:

1. **Copy-on-Write (`CoW`) merge semantics and crash-safe offset bookmarking:** Because the Lakehouse is read-heavy for batch analytics and `VERSION AS OF` audits, the table uses Iceberg's default **`copy-on-write` (`CoW`)** merge mode, rewriting only the affected daily Parquet data files during `MERGE INTO` so downstream Spark reads incur zero read-time delete-file merge overhead (high-frequency scattered updates in production would switch to `merge-on-read` with background compaction). Per-partition Kafka next-offset bookmarks are stored in Iceberg table properties via `ALTER TABLE ... SET TBLPROPERTIES` *after* the `MERGE INTO` snapshot commits. Because the table merge and property update are two separate commits, a crash between them causes the next sync to re-read the bounded Kafka offset range `[start, end)`, an outcome that is **provably safe solely because `MERGE INTO` with terminal tombstones is idempotent**.
2. **Time-travel diffs and small-file maintenance:** Because incremental micro-batch syncs generate small Parquet files on HDFS, explicit compaction (`rewrite_data_files` whenever at least 2 input files accumulate) merges physical files while `expire_snapshots` (retaining the last 5 snapshots) bounds metadata growth. Time-travel queries (`VERSION AS OF`) verify before-and-after active versus tombstone row counts across snapshots without mutating logical contents.

\begin{figure}[htbp]
\centering
\diagram{lakehouse-acid}
\caption[Incremental Iceberg ACID reconciliation, time-travel, and compaction]{Kafka events merge deterministically into one terminal row per order--product pair with cancellation tombstones, verified via \texttt{VERSION AS OF} snapshot diffs and compacted to eliminate small HDFS files.}
\label{fig:lakehouse-acid}
\end{figure}

## Two-Layer Atomic Serving, Compound MongoDB Indexes (`IXSCAN`), and Worked Rank Shift

Online serving runs zero Spark jobs. Rather than naive in-place upserts that expose half-written models to live requests, batch publication enforces a **two-layer atomic promotion protocol** (Figure \ref{fig:publication}):

1. **Lease-locked staging and pre-promotion validation:** Batch acquires a lease-based single-writer publication lock in MongoDB, streams **4,124,180** user recommendations (109.97 s) and **49,688** graph metrics (4.57 s) in 5,000-document unordered bulk batches into isolated temporary staging collections (zero driver-side full-table `.collect()`), builds all required indexes on the staging collections, and validates exact document counts and index definitions before promotion.
2. **Atomic collection rename and consumer readiness gate:** Each validated staging collection replaces the active collection via an atomic MongoDB rename (`dropTarget = true`). A consumer readiness document is updated to expose the new generation **only after both recommendations and graph snapshots pass post-promotion validation**. Live trend bundles are written separately as immutable documents keyed by `(source_namespace, window_end)` with canonical `SHA-256` digests and automatic TTL expiration.

\begin{figure}[htbp]
\centering
\diagram{publication}
\caption[Two-layer atomic promotion in MongoDB]{Staged bulk writes, index creation, and count validation precede an atomic collection rename and readiness gate, guaranteeing zero torn reads.}
\label{fig:publication}
\end{figure}

Fast lookups over 4.12 million MongoDB documents depend on exact leading-prefix compound B-tree indexes: unique `(model_version, user_id, als_rank)` and `(model_version, user_id, product_id)` plus `(model_version, user_id)` on recommendations, unique `(graph_version, product_id)` on graph metrics, and `(source_namespace, window_end)` descending on trend bundles. Live `explain` probes in the Control Room verify that every serving query executes as an indexed **`IXSCAN`** (zero full collection `COLLSCAN`s).

For each request, FastAPI reads at most 20 personal recommendations and 20 live trending products, blending **at most 40 distinct candidates** via:

$$S(u,p) = \alpha \hat{s}(u,p) + \beta \widehat{\mathrm{PR}}(p) + \gamma \hat{T}(p),$$

where $\hat{s}(u,p)$ is the min-max normalized personal batch score, $\widehat{\mathrm{PR}}(p)$ is the normalized global product PageRank, and $\hat{T}(p)$ is the normalized live trend score, with $(\alpha, \beta, \gamma) = (0.5, 0.2, 0.3)$ for warm users and $(0, 0, 1)$ for unseen cold users (Figure \ref{fig:user-freshness}). Here $\widehat{\mathrm{PR}}(p)$ supplies a catalog centrality prior for trend-only candidates lacking a personal batch score. *(Production hardening boundary: the current min-max normalizer maps constant vectors where $\min = \max$ to `0.0` but does not yet enforce a minimum raw-volume floor; production traffic would add a volume gate to avoid amplifying low-count noise.)*

\begin{figure}[htbp]
\centering
\diagram{user-freshness}
\caption[Decoupled online hybrid blending]{FastAPI combines frozen batch lists with the latest finalized trend bundle across at most 40 candidates, serving both warm and cold users without Spark jobs.}
\label{fig:user-freshness}
\end{figure}

**Worked online rank-shift example:** With batch model and graph versions held fixed, suppose a candidate product starts with a low personal and graph score totaling $0.0372$ (rank 6th). When a store surge lifts its normalized trend score by $+0.50$ under $\gamma = 0.3$, its trend contribution rises by $+0.1500$, lifting its blended score to $0.1872$ and promoting it from 6th to 5th without retraining any batch model.

\FloatBarrier
# Unified Evaluation, Control Room Verification, Alternatives, and Boundaries

## Offline Recommendation Quality and Weight Sensitivity

All offline recommendation metrics (`NDCG@K` \citep{jarvelin2002}) are evaluated on the official held-out next-basket split across **131,209** users (122,607 with at least one reordered truth item; 107,008 with at least one new-to-user truth item). Table \ref{tab:evaluation} and Figures \ref{fig:subgroups}--\ref{fig:ablation} report the unified results from the live full-cluster run alongside the baseline evaluation artifacts.

\begin{table}[htbp]
\centering
\footnotesize
\begin{tabular}{@{}>{\raggedright\arraybackslash}p{0.27\linewidth}rrrr@{}}
\toprule
\textbf{Model / configuration} & \textbf{All NDCG@10} & \textbf{Reorder} & \textbf{New-to-user} & \textbf{Cov@10} \\
\midrule
Global popularity & 0.09788 & 0.10474 & 0.02623 & 10 \\
Implicit ALS (rank 32) & 0.13710 & 0.15989 & \textbf{0.02645} & 2,382 (2,264 new) \\
Personal frequency & 0.38676 & 0.49610 & 0.00060 & 34,881 \\
\textbf{Stage-2 logistic ranker} & \textbf{0.42200 (+9.1\%)} & \textbf{0.54184} & --- & 32,800 \\
\bottomrule
\end{tabular}
\caption[Offline next-basket evaluation across 131,209 official held-out users]{Official held-out evaluation ($K=10$). The Stage-2 ranker reaches $\text{ROC-AUC}=0.84638$, $\text{Recall@10}=0.34958$, $\text{Recall@20}=0.45899$, and reorder $\text{Recall@20}=0.74842$. Separate new-to-user Stage-2 scoring was not split out in the full-cluster receipt (`---`); see text for linear-weight trade-off.}
\label{tab:evaluation}
\end{table}

\begin{figure}[htbp]
\centering
\includegraphics[width=.96\linewidth]{latex/figures/subgroups.pdf}
\caption[Reordered vs.\ new-to-user subgroup evaluation]{Subgroup breakdown on 131,209 users: (a) the Stage-2 ranker leads reordered items at 0.542 NDCG@10; (b) on unseen items, ALS matches global popularity's NDCG (0.0265 vs.\ 0.0262) while expanding discovery reach 226$\times$ (2,264 vs.\ 10 SKUs).}
\label{fig:subgroups}
\end{figure}

Two findings justify multi-signal fusion over any single baseline. On repeat purchases, fusing recency, streaks, cycle alignment, user priors, ALS, and graph signals lifts overall `NDCG@10` by **+9.1\%** over personal frequency (0.42200 vs.\ 0.38676) and lifts reordered `NDCG@10` to **0.54184**. Because user--item history features carry **70.0\%** of the linear ranker's normalized weight (**88.0\%** including user-level priors, Appendix A), Stage 2 naturally prioritizes high-confidence repeat staples while unseen-item discovery relies on Stage-1 ALS/graph candidate inclusion and online PageRank/trend blending; on new-to-user ground truth, standalone ALS matches global popularity (0.02645 vs.\ 0.02623) while expanding catalog discovery reach **226$\times$** (2,264 vs.\ 10 distinct products).

\begin{figure}[htbp]
\centering
\includegraphics[width=.96\linewidth]{latex/figures/model-ablation.pdf}
\caption[Overall 4-model comparison and 5-arm offline hybrid weight sensitivity]{(a) Overall NDCG@10 and catalog coverage across all four models; (b) 5-arm hybrid weight sweep substituting historical global popularity as a static proxy for live trend.}
\label{fig:ablation}
\end{figure}

In the 5-arm offline weight sweep (Figure \ref{fig:ablation}b), shifting weight from pure model (1.0 / 0 / 0, `0.42200`) to balanced default (0.5 / 0.2 / 0.3, `0.32472`) and pure trend (0 / 0 / 1.0, `0.09788`) lowers offline accuracy monotonically. **Methodological boundary:** because the historical dataset lacks real-time store surges, this offline sweep substitutes prior global product frequency as a static proxy for the live trend term (which is why pure trend equals global popularity to five decimals). The sweep therefore quantifies the static relevance cost of reserving serving weight for non-personal signals; verifying whether live store surges improve future purchase accuracy requires an online causal A/B test.

## Shared-Cluster Admission Control and Four-Tab Live Verification

Rather than replaying static caches, the Web Control Room executes real Spark, Kafka, Iceberg, and MongoDB workloads on demand across four sequential systems tabs (Table \ref{tab:control-room}). Because the live deployment shares one 4-core Spark Standalone cluster, an explicit **shared-cluster admission-control plane** reserves **2 cores for continuous streaming** and **2 cores for ad-hoc Spark jobs**, classifying heavy actions into stream mutations versus cluster-exclusive runs and returning HTTP `409 Conflict` whenever a competing experiment is active so every measured latency, lag, or RSS readout stays attributable. The Spark-vs.-Pandas RSS benchmark (Tab 1) and the 30-request MongoDB `IXSCAN` explain probe (Tab 4) execute live on demand during the demonstration to verify reproducibility on live cluster state rather than relying on static offline screenshots.

\begin{table}[htbp]
\centering
\small
\begin{tabular}{@{}>{\raggedright\arraybackslash}p{0.19\linewidth}>{\raggedright\arraybackslash}p{0.41\linewidth}>{\raggedright\arraybackslash}p{0.34\linewidth}@{}}
\toprule
\textbf{Control Room tab} & \textbf{Live experiment executed} & \textbf{Observed pass criterion} \\
\midrule
\textbf{1 · Compute \& Plans} & Compare Iceberg Sort-Merge vs.\ Broadcast, 7-day scans, and sequential Spark vs.\ Pandas under equal 2,048 MiB RSS budget. & Verified output parity first; report total Spark Driver + Worker RSS alongside single-process Pandas RSS. \\
\textbf{2 · Stream \& Recovery} & Inject 660-record quality wave (600 base incl.\ 30 malformed + 60 dup), 400-record cancel wave (199 pairs + 1 watermark sentinel + 1 poison), 12,240-record burst (2,000/s), and kill-restart (20 seed + 500 new + 20 replay). & Poison $\rightarrow$ DLQ; matched cancels net to 0; Kafka lag drains separately from RocksDB eviction; restart retains query identity and suppresses all 20 replays. \\
\textbf{3 · Lakehouse ACID \& Storage} & Sync Kafka stream into Iceberg live-events table, run \texttt{VERSION AS OF} snapshot diff, trigger small-file compaction, and execute the live HDFS \texttt{RF=2} DataNode failover drill. & Tombstones preserve cancellations against replayed purchases; compaction shrinks small files with identical row counts; killing 1 of 2 DataNodes preserves byte-identical (\texttt{SHA-256}) WebHDFS reads. \\
\textbf{4 · Lambda Serving} & Freeze batch model \& graph versions; run 30-request (4-worker) \texttt{IXSCAN} explain probe; inject +1,000 rush for warm user and Cold User 999999999. & Confirmed \texttt{IXSCAN} on compound B-tree index (zero \texttt{COLLSCAN}); only trend window advances; stacked $\alpha|\beta|\gamma$ bars explain exact rank shifts. \\
\bottomrule
\end{tabular}
\caption[Four-tab live Control Room verification protocol]{End-to-end live verification across all four Control Room tabs, gated by shared-cluster admission control.}
\label{tab:control-room}
\end{table}

Separately, a controlled 2-core local synthetic publication trace (48 acknowledged Kafka events across two finalized windows) confirmed immutable multi-version visibility in 12.29 s and 7.33 s from watermark-advancing acknowledgement to MongoDB visibility, flipping the top-ranked product while leaving the earlier bundle unchanged. This trace isolates publication delay from cluster checkpoint recovery.

## Design Alternatives Considered and Rejected

Table \ref{tab:alternatives} summarizes the major architectural alternatives evaluated during design and the specific physical or operational reason each alternative was rejected.

\begin{table}[htbp]
\centering
\footnotesize
\begin{tabular}{@{}>{\raggedright\arraybackslash}p{0.21\linewidth}>{\raggedright\arraybackslash}p{0.23\linewidth}>{\raggedright\arraybackslash}p{0.23\linewidth}>{\raggedright\arraybackslash}p{0.26\linewidth}@{}}
\toprule
\textbf{Layer} & \textbf{Selected design} & \textbf{Primary alternative} & \textbf{Reason selected over alternative} \\
\midrule
Overall architecture & Lambda + Iceberg Lakehouse & Streaming-only Kappa & Global 10-pass ALS and 10-iter PageRank over 32.4M rows cannot fit bounded streaming state without drift \\
Table format & Apache Iceberg 1.12 (\texttt{HadoopCatalog}) & Plain HDFS Parquet / REST Catalog & Eliminates 22.25$\times$ date-filter penalty and enables \texttt{MERGE INTO} tombstones; single-writer fits \texttt{HadoopCatalog} (REST needed for multi-writer prod) \\
Streaming state & RocksDB off-heap StateStore & Default JVM Heap StateStore & Avoids GC pauses and heap OOMs inside 768 MiB executors across 12 overlapping sliding panes \\
Horizon aggregation & Single conditional 30 s / 120 s operator & Two independent streaming queries & Eliminates a 3rd RocksDB store and halves Kafka deserialization overhead \\
Stage-2 ranker & Standardized L2 Logistic Regression & Full cross-join / Distributed GBDT & Avoids 10.25B-pair explosion; fits convexly in 1.5 GiB executors with interpretable linear weights \\
Serving publication & Staged MongoDB rename + \texttt{IXSCAN} & Direct upserts / Online Spark & Zero Spark jobs at request time; atomic rename + readiness gate prevents torn reads \\
\bottomrule
\end{tabular}
\caption[Design alternatives considered and rejected across all six layers]{Architectural trade-offs justifying each core Big-Data engineering choice against its strongest practical alternative.}
\label{tab:alternatives}
\end{table}

## Governance, Retention, Kubernetes Portability, and Multi-Node Scaling Boundary

Every operational boundary is explicitly separated between **verified controls** and **configured or untested production scale-out requirements**:

- **Deployment monitoring and observability:** Every container in `compose.yaml` exposes a native liveness healthcheck (Kafka broker readiness, HDFS NameNode/DataNode HTTP ports, Spark Master/Workers, MongoDB `ping`, and FastAPI `/health`). During live operation, the Control Room polls Docker container RSS/CPU, Spark Standalone Master REST (`:8080`), HDFS NameNode JMX (`:9870`, live/dead DataNodes and `RF=2` replication), Kafka consumer-group lag, Spark Streaming watermark/RocksDB state metrics, and MongoDB `explain` plans directly, avoiding the RAM overhead of a separate Prometheus + Grafana stack on the 15 GiB host while keeping those exact JMX/REST endpoints ready for Prometheus scraping in multi-node production.
- **Privacy, retention, and namespace governance:** The public Instacart dataset contains only anonymized integer identifiers with no personally identifiable information (PII). Kafka enforces bounded log retention (24 hours / 2 GiB delete policy), Iceberg expires old snapshots (retaining the last 5) after small-file compaction, MongoDB expires stale trend bundles via TTL indexes, and Kubernetes manifests isolate workloads inside a dedicated namespace. Role-based access control (Kerberos/Ranger), TLS encryption in transit, and hot/cold storage tiering are documented as production governance layers beneath Iceberg rather than simulated on the local container stack.
- **Kubernetes portability:** An 8-pod single-host Minikube deployment (7 infrastructure pods plus 1 serving API pod, Figure \ref{fig:k8s}) validates container orchestration, service discovery, persistent storage, and sequential execution of all six pipeline stages in fixture mode.
- **Single-host to multi-node scaling boundary:** All full-scale measurements ran on one physical 4-core, 15 GiB RAM (0 B swap) host. While every distributed mechanism (broadcast joins, Iceberg manifest pruning, clustered sorted writes, 96-partition graph shuffles, RocksDB watermarks, and atomic staged promotion) transfers unchanged to multi-node YARN or Kubernetes clusters, horizontal throughput scaling must be re-measured across independent hosts where network shuffle bandwidth, HDFS rack locality, multi-broker Kafka replication (`RF=3`), and concurrent Iceberg REST/Nessie catalog commits dominate.

\begin{figure}[htbp]
\centering
\diagram{kubernetes}
\caption[Single-host 8-pod Kubernetes deployment topology]{Decoupled 8-pod topology (7 infrastructure services plus 1 serving API) validating containerized orchestration and sequential batch jobs on Minikube.}
\label{fig:k8s}
\end{figure}

## Conclusion

Across all pipeline stages, reliable scaling depends on controlling the true **unit of work**: one basket line expands quadratically into graph pairs, one stream event replicates across 12 window panes, a duplicate ID adds zero demand, an empty Kafka queue does not close an event-time window, and a container restart does not prove recovery. Four core engineering conclusions summarize our experience:

1. **Measure intermediate work, not raw input rows:** Quadratic co-purchase pairs and 12-pane streaming fanout dictate memory pressure far more than raw CSV size.
2. **Bound expansion before adding hardware:** Capping Stage-1 retrieval ($\le 90$ candidates/user), enforcing sorted clustered writes (1 open writer/task), and reclaiming leaked JVM RDDs keep 33.82M rows deterministic inside 15 GiB.
3. **Validate physical execution plans at real scale:** Broadcast-Hash joins delivered a 7.10$\times$ speedup at 32.43M rows after showing zero gain at 795K rows, while Iceberg manifest pruning cut 7-day read I/O by 108.6$\times$.
4. **Separate every durability and state owner:** HDFS `RF=2` replication, Kafka offsets/DLQ, Spark RocksDB checkpoints, Iceberg `CoW` `MERGE INTO` tombstones, and atomic MongoDB collection swaps each guard one distinct failure boundary.

\clearpage
\appendix

# Stage-2 Feature Dictionary and Normalized Importance

Table \ref{tab:features} lists all ten features consumed by the Stage-2 standardized, L2-regularized logistic ranker, and Figure \ref{fig:feature-weights} plots their normalized absolute coefficient shares from the live full-cluster fit. Figure \ref{fig:recency} illustrates the half-life ($h=5$) recency decay property on two contrasting order histories.

\begin{table}[htbp]
\centering
\footnotesize
\begin{tabular}{@{}>{\raggedright\arraybackslash}p{0.21\linewidth}>{\raggedright\arraybackslash}p{0.13\linewidth}r>{\raggedright\arraybackslash}p{0.43\linewidth}@{}}
\toprule
\textbf{Feature} & \textbf{Family} & \textbf{Norm.\ weight} & \textbf{Definition} \\
\midrule
Recent streak (last 3) & User--item & 0.236 & Purchase share across the user's 3 most recent prior orders \\
Recency decay ($h=5$) & User--item & 0.212 & Exponentially decayed order-position sum, normalized per user \\
Purchase ratio & User--item & 0.186 & Fraction of the user's prior orders containing the product \\
User reorder ratio & User prior & 0.116 & Historical reorder rate across all of the user's prior lines \\
Cycle alignment & User--item & 0.066 & Proximity of elapsed gap to user--product mean reorder interval \\
User avg.\ basket size & User prior & 0.064 & Mean distinct products per prior order for the user \\
Item reorder prior & Item prior & 0.041 & Global historical reorder probability of the product \\
1-hop graph affinity & Graph & 0.032 & Co-purchase edge weight summed from the user's prior items \\
Normalized ALS score & Collaborative & 0.031 & User-normalized implicit ALS dot product (rank 32, log strength) \\
Global PageRank & Graph & 0.017 & Stationary GraphFrames PageRank over the co-purchase network \\
\bottomrule
\end{tabular}
\caption[Stage-2 ten-feature dictionary and normalized weights]{Complete feature vector for the Stage-2 logistic ranker, ordered by normalized absolute coefficient share.}
\label{tab:features}
\end{table}

\begin{figure}[htbp]
\centering
\includegraphics[width=.88\linewidth]{latex/figures/feature-weights.pdf}
\caption[Normalized Stage-2 feature importance weights]{Normalized absolute coefficient share across the ten Stage-2 features, color-coded by feature family: personal recency and streaks dominate overall ranking while graph and ALS signals drive complementary discovery.}
\label{fig:feature-weights}
\end{figure}

\begin{figure}[htbp]
\centering
\includegraphics[width=.88\linewidth]{latex/figures/recency.pdf}
\caption[Worked half-life recency decay comparison]{With half-life $h=5$ order positions, two recent purchases (orders 9 and 10) outrank three older purchases (orders 2, 5, and 9).}
\label{fig:recency}
\end{figure}

\FloatBarrier
# Single-Source-of-Truth Parameters and Container Budget

All pipeline, model, streaming, and resource controls live in a single canonical YAML configuration paired with explicit container memory limits, summarized in Table \ref{tab:params}.

\begin{table}[htbp]
\centering
\small
\begin{tabular}{@{}>{\raggedright\arraybackslash}p{0.23\linewidth}>{\raggedright\arraybackslash}p{0.39\linewidth}>{\raggedright\arraybackslash}p{0.32\linewidth}@{}}
\toprule
\textbf{Control boundary} & \textbf{Configured value} & \textbf{Operational role} \\
\midrule
Batch Spark cluster & 4 cores; $2\times 1{,}536$ MiB exec; 1,280 MiB driver; 24 parts & Sequential batch execution within 15 GiB host \\
Live Spark Streaming & 2 cores; $2\times 768$ MiB exec; 3,000 offsets / 5 s & Bounded micro-batch memory under 2,000/s surges \\
Streaming windows & Live: 30 s / 120 s (10 s slide, 30 s wm); Replay: 30 m / 120 m & Single-operator 12-pane signed burst detection \\
Ingestion \& Iceberg & 2M-row CSV chunks; 65,536-row event batches; clustered writer & Constant ingest RAM; 1 open Parquet writer/task \\
Stage-1 \& Graph bounds & 35 hist / 20 ALS / 15 graph (8$\times$10) / 20 pop; 96 edge parts & $\le 90$/user ($\le 18.56$M pairs); 238.43M-pair skew \\
ALS \& Stage-2 Ranker & Rank 32, $\alpha=10$, $16\times 16$ blocks; 15K users, L2 0.05 & Leakage-free log-confidence factorization and ranking \\
Daemon caps (containers) & 512 MiB Kafka/HDFS (3 nodes); 384 MiB Spark; 1.5 GiB MongoDB & 8.875 GiB nominal cap; 9.7 GiB peak / 6.6 GiB live \\
\bottomrule
\end{tabular}
\caption[Canonical configuration parameters and container memory caps]{Single-source-of-truth parameters governing batch compute, streaming backpressure, lakehouse writes, and host memory safety.}
\label{tab:params}
\end{table}

\FloatBarrier
# Historical Plain-Parquet Baseline (Pre-Iceberg Context)

Before migrating to Apache Iceberg 1.12.0, an earlier isolated validation (Oct 2026, 2 cores, $1\times 1$ GiB executor, 32 shuffle partitions, 13-week scatter, 456 daily directories, 177,739 rows in a 7-day slice) measured plain Parquet on HDFS. Because hardware, partition scatter, and slice row counts differ from the live Iceberg cluster, those timings are **not** directly comparable in wall-clock seconds, but they illustrate two qualitative behaviors that motivated our lakehouse upgrade:

1. **Plain-Parquet date-expression gap:** Without Iceberg manifest statistics, filtering by a date expression over timestamps scanned all 456 directories (1.667 s) compared with explicit partition predicates (0.075 s, a 22.25$\times$ penalty). Iceberg 1.12.0 eliminates this failure mode automatically (0.143 s vs.\ 0.109 s, both reading 1.31 MB).
2. **Cold storage cache break-even:** Under cold plain-Parquet reads (2.110 s uncached vs.\ 2.176 s build + 0.088 s reuse), explicit Spark caching broke even at $n = 2$ identical uses (Figure \ref{fig:cache}). On the live containerized Iceberg host, warm Linux OS page caches compress this gap (2.158 s vs.\ 2.095 s), showing why caching must always be measured rather than assumed.

\begin{figure}[htbp]
\centering
\includegraphics[width=.90\linewidth]{latex/figures/cache.pdf}
\caption[Historical cold plain-Parquet cache amortization model]{Historical Oct 2026 cold plain-Parquet reuse curve ($n=2$ break-even); warm OS page caches on the live Iceberg host compress this margin significantly.}
\label{fig:cache}
\end{figure}
