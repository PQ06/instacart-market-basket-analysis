---
title: "A Lambda Architecture for Trend-Aware Grocery Recommendation"
author: "Group 03"
date: ""
---

# Problem Statement and Workload-to-Systems Map

Consider a shopper who orders milk every week. On a hot afternoon, sudden store-wide demand for bottled water may become relevant before the next overnight model update. These two observations describe different populations and evolve on different clocks: past baskets reflect one household's recurring habits across months, whereas a live surge reflects aggregate store demand over minutes. A practical recommendation system must preserve that distinction even when both signals enter the same ranked list.

At serving time, the system returns up to 20 products per user. A batch pipeline scores personal relevance using historical orders up to a fixed cutoff, while a streaming pipeline tracks recent net demand over completed event-time windows. A request can therefore reflect a newer demand window while keeping the personal model and product graph unchanged. A purchase by a previously unseen user contributes immediately to aggregate store demand, but it supplies no personal history until a subsequent batch run incorporates it and publishes a new personal generation.

Three engineering questions guide our design and evaluation:

1. **Bounded intermediate work:** How much intermediate data does a 20-item grocery recommendation require at 33.82M rows, and which storage, partitioning, and physical-plan decisions shrink that work without altering the result?
2. **Event-time state and fault isolation:** When events arrive out of order, repeat, or cancel earlier purchases under bursty load, which state must survive a restart and which reconciliation belongs in a durable lakehouse table?
3. **Coherent low-latency serving:** Can a newer finalized demand window shift a shopper's top-20 list in milliseconds while the batch model and product graph stay frozen and zero torn reads occur?

\begin{figure}[htbp]
\centering
\diagram{two-clocks}
\caption[Two-clock recommendation tension]{Two clocks in one grocery cart: household habits evolve slowly over weekly orders, while store-wide demand surges emerge in minutes.}
\label{fig:two-clocks}
\end{figure}

Every distributed component in our architecture maps to a physical bottleneck observed on the full 33.82M-row Instacart workload inside a deliberately constrained evaluation host (4 CPU cores, 15 GiB RAM, 0 B swap). Table \ref{tab:state-ownership} summarizes the four durable state boundaries that separate ingestion, batch computation, streaming recovery, and online serving.

\begin{table}[htbp]
\centering
\small
\begin{tabular}{@{}>{\raggedright\arraybackslash}p{0.23\linewidth}>{\raggedright\arraybackslash}p{0.37\linewidth}>{\raggedright\arraybackslash}p{0.34\linewidth}@{}}
\toprule
\textbf{State owner} & \textbf{Engineering question answered} & \textbf{Durable boundary} \\
\midrule
Kafka partition offsets & Which replay records remain to be consumed? & Committed offset per partition across 4 topic partitions \\
Spark checkpoint \& RocksDB & Which event IDs and open windows survive restart? & Query identity, offset frontier, and watermarked state store \\
Apache Iceberg snapshots & Which order lines are active vs.\ cancelled at version $v$? & Atomic HDFS manifest snapshots and cancellation tombstones \\
MongoDB serving generations & Which complete batch and trend lists can a request blend? & Validated generation pointer flip (zero torn reads) \\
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

# Dataset Properties, Leakage-Free Splits, and Bounded Modeling

## Data Grain, Skew, and Deterministic Event Time

The public Instacart dataset \citep{instacart2017} spans six relational tables at four distinct grains: orders, order lines (prior and official train), products, and catalog hierarchy (aisles and departments). Distinguishing order grain from line grain is essential because every join or self-join changes the unit of work: a single 8-item basket represents 1 order, 8 purchase lines, and 28 unordered product pairs.

\begin{table}[htbp]
\centering
\small
\begin{tabular}{@{}lr>{\raggedright\arraybackslash}p{0.48\linewidth}@{}}
\toprule
\textbf{Population} & \textbf{Count} & \textbf{Analytical and operational role} \\
\midrule
All order records & 3,421,083 & User timelines and order sequence across prior, train, and test \\
Prior baskets & 3,214,874 & Historical feature extraction and co-purchase graph construction \\
Prior purchase lines & 32,434,489 & Batch aggregations, ALS factorization, and graph pairs \\
Official labeled lines & 1,384,617 & Held-out next-basket evaluation truth (never used in training) \\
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

Because the public release provides relative inter-order day gaps rather than absolute wall-clock timestamps, offline model training and evaluation rely strictly on observed order sequence numbers. For streaming verification, ingestion synthesizes deterministic event timestamps from entity-keyed hashing over a 4-week initial scatter window in the live configuration. This allows controlled injection of out-of-order arrivals, duplicates, cancellations, and traffic bursts, while acknowledging that synthetic replay timestamps cannot establish real-world store surge frequency.

## Leakage-Free Chronological Split and Worked Feature Example

Evaluating next-basket recommendation without temporal leakage requires separating internal ranker fitting from final batch scoring and held-out testing (Figure \ref{fig:temporal-split}). For a shopper with four prior baskets and one official labeled basket, internal model fitting uses baskets 1--3 for features and basket 4 as the binary label (1 if purchased in basket 4, 0 otherwise). Critically, collaborative factors, co-purchase graph edges, and item popularity priors are all recomputed exclusively from the internal history split; excluding basket 4 only from per-user counts would still leak basket 4 through shared ALS and graph features. For final batch scoring across all 206,209 users, all prior baskets supply features while the official labeled split (`order_products__train`, 131,209 users) remains strictly untouched until evaluation.

\begin{figure}[htbp]
\centering
\diagram{temporal-split}
\caption[Chronological train, score, and evaluation split]{Leakage-free chronological separation: internal ranker training rebuilds all shared features on orders $1\dots n-1$ to predict order $n$; final scoring uses all prior orders; official evaluation holds out the final labeled basket.}
\label{fig:temporal-split}
\end{figure}

To ground how historical features behave across shoppers with different cadences, consider a user with four eligible orders in which a product appears in orders 1, 2, and 4. Its purchase ratio is $3/4 = 0.75$. Relative to the latest order (order 4), its order-position ages are 3, 2, and 0. With a recency half-life of $h = 5$ order positions, the raw recency score is:

$$R = 2^{-3/5} + 2^{-2/5} + 2^{0} = 0.6598 + 0.7579 + 1.0000 = 2.4176.$$

Dividing by the user's maximum raw recency score normalizes the signal into $[0, 1]$. Meanwhile, two of the three most recent orders contain the item, giving a recent streak of $2/3 = 0.667$. Measuring decay in order positions rather than wall-clock days prevents weekly shoppers and monthly shoppers from being penalized asymmetrically.

## Two-Stage Candidate Bounding (10.25B to at Most 18.56M Pairs)

Scoring every user against every product would materialize $206{,}209 \times 49{,}688 = 10{,}246{,}112{,}792$ user--product pairs (over 800 GB in 64-bit floating point before feature joins even begin). To keep feature assembly bounded inside 1,536 MiB Spark executors, Stage 1 constructs a deduplicated union of at most 90 candidates per user from four complementary retrievers: up to 35 personal historical items, 20 implicit ALS collaborative neighbors \citep{hu2008}, 15 one-hop co-purchase graph neighbors, and 20 global popular items (Figure \ref{fig:candidates}). Across all 206,209 users, Stage-2 feature assembly is strictly capped at $\le 18{,}558{,}810$ pairs (a 552$\times$ reduction).

\begin{figure}[htbp]
\centering
\diagram{candidates}
\caption[Two-stage candidate bounding]{Stage-1 candidate union narrows 10.25 billion possible pairs to at most 90 candidates per user ($\le$18.56M total pairs) before Stage-2 feature assembly.}
\label{fig:candidates}
\end{figure}

This bound introduces an explicit statistical trade-off: any relevant item missed by Stage-1 retrieval cannot be recovered by Stage 2, making Stage-1 candidate recall ($0.53703$ on the official holdout) a distinct diagnostic from ranking precision. Stage 2 assembles ten features per candidate (four user--item history signals, two user priors, one item prior, one-hop graph affinity, normalized ALS score, and global PageRank; full dictionary in Appendix A), standardizes them, and fits an L2-regularized unweighted binary logistic regression (`regParam=0.05`, `maxIter=20`) on up to 15,000 chronologically split users before scoring all 206,209 users. Its output serves as a ranking margin rather than a calibrated purchase probability.

\clearpage
# Bounded Distributed Batch and Lakehouse Execution

## Lambda and Apache Iceberg Architecture Under Bounded Memory

Figure \ref{fig:arch} shows the complete Lambda \citep{marz2015} and Apache Iceberg 1.12.0 \citep{icebergwrites} architecture. Cleaned relational tables and deterministic replay feeds land on HDFS under a Hadoop-backed Iceberg catalog (`lakehouse.instacart.*`). Spark batch jobs \citep{armbrust2015} compute analytics KPIs, materializing user features back to Iceberg, fitting ALS, GraphFrames PageRank \citep{dave2016}, and the Stage-2 logistic ranker, and publishing top-20 lists to MongoDB. In parallel, Kafka ingests purchase and cancellation events for Spark Structured Streaming \citep{armbrust2018,sparkguide} and incremental Iceberg reconciliation.

\begin{figure}[htbp]
\centering
\diagram{architecture}
\caption[End-to-end Lambda and Apache Iceberg architecture]{Decoupled batch, speed, lakehouse ACID, and serving paths sharing product identifiers while isolating compute and state.}
\label{fig:arch}
\end{figure}

Running HDFS, Kafka, MongoDB, Spark Master, two Spark Workers, and FastAPI simultaneously on a 15 GiB host with zero swap exposes an immediate systems hazard: default JVM ergonomic heaps across these daemons reserve over 5 GiB before a single Spark executor starts, triggering Linux cgroup OOM kills. Assigning explicit heap and WiredTiger ceilings (`8.375 GiB` combined nominal daemon budget; full breakdown in Appendix B) holds full-scale batch execution to **9.7 GiB peak host RAM** and **6.6 GiB steady-state live RAM**, completing **9,170 Spark tasks with zero failures**.

## Taming Quadratic Graph Expansion and Distinguishing Graph Signals

Co-purchase graph construction is the sharpest memory-skew bottleneck in grocery analytics. A basket of $m$ distinct products emits $m(m-1)/2$ unordered pairs: a 10-item basket produces 45 pairs, whereas a 100-item basket produces 4,950. Across the 3.21M prior baskets, just **303,410 baskets** with more than 20 items (**9.4\%** of orders) generate **113,678,023 of 238,428,378** raw pair occurrences (**47.7\%**, Figure \ref{fig:basket-expansion}).

\begin{figure}[htbp]
\centering
\includegraphics[width=.90\linewidth]{latex/figures/basket-expansion.pdf}
\caption[Quadratic basket-to-pair expansion skew]{Basket-size skew across 3.21M prior orders: baskets larger than 20 items represent 9.4\% of orders but generate 47.7\% of all 238.43M raw co-purchase pairs.}
\label{fig:basket-expansion}
\end{figure}

To bound shuffle and iterative graph memory, the pipeline filters edges to co-occurrence support $\ge 2$ and repartitions the edge table across **96 partitions** before running GraphFrames PageRank. Importantly, co-purchase edge counts, personal one-hop graph affinity, and global PageRank measure three distinct quantities, as illustrated on a three-product slice in Table \ref{tab:graph-distinction}.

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

## Partitioned Write Bounding and Iterative JVM Lifecycle Control

Two production OOM failures surfaced only at full 33.82M-row scale and required generalizable distributed fixes rather than larger hardware:

1. **Clustered sorted Iceberg writes:** Writing 33.82M event rows partitioned by calendar day with Spark's default unsorted fanout writer forces each task to keep dozens of Parquet columnar writers open concurrently (up to ~60 buffers per task), exhausting 1,536 MiB executor heaps. Repartitioning and sorting by partition key before write with `fanout-enabled=false` forces Iceberg's clustered writer to hold **exactly one open writer per task**, committing all 7 Iceberg tables cleanly in roughly 3 minutes (Figure \ref{fig:lakehouse-write}).
2. **Breaking Catalyst lineages and releasing backend RDDs:** Wide multi-stage DataFrames should never be persisted with `DISK_ONLY` RDD caching; staging intermediates to HDFS Parquet breaks long Catalyst DAGs cleanly. Equally critical, calling DataFrame `.unpersist()` in PySpark does not release internal RDDs cached by Scala MLlib (`ALS.fit`) or GraphX (`pageRank`). Materializing outputs to Parquet, reloading cleanly, and releasing newly created persistent RDDs at scope exit reclaimed **9 GraphX** and **2 MLlib** leaked backend RDDs that otherwise accumulated across batch stages.

\begin{figure}[htbp]
\centering
\diagram{lakehouse-write}
\caption[Clustered sorted Iceberg write vs.\ unsorted fanout OOM]{Repartitioning and sorting by partition key with \texttt{fanout-enabled=false} bounds each task to a single open columnar writer instead of exhausting executor memory.}
\label{fig:lakehouse-write}
\end{figure}

\FloatBarrier
## Physical Query Plan Verification on Apache Iceberg 1.12.0

To separate genuine physical-plan gains from hardware or caching noise, every batch optimization is verified against `SHA-256`-identical aggregated outputs across three measured repetitions (after one warmup) on the live Iceberg 1.12.0 cluster. Figure \ref{fig:catalyst-plan} contrasts Sort-Merge and Broadcast-Hash join plans, and Figure \ref{fig:iceberg-bench} reports the measured wall time, shuffle volume, spill, and scanned bytes.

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

Three architectural lessons emerge directly from Table \ref{tab:iceberg-bench}. First, comparing the 795K-row local run (`1.041 s` vs.\ `1.062 s`) against the 32.43M-row cluster run (`16.117 s` vs.\ `2.271 s`) proves why physical plans cannot be extrapolated from toy datasets: broadcasting only pays off once fact-table shuffle and spill dominate execution. Second, under plain Parquet (Appendix C), date expressions over timestamps failed to prune directories and suffered a 22.25$\times$ penalty; Iceberg 1.12.0 manifest min/max metadata prunes both equivalent 7-day queries down to 1.31 MB across 3 tasks, compressing the gap to 1.31$\times$. Third, explicit Spark caching must be weighed against warm Linux OS page caches: when uncached and cached reuse differ by only 63 ms (`2.158 s` vs.\ `2.095 s`), pinning memory in Spark executors competes needlessly with joins and iterative ML.

\FloatBarrier
# Event-Time Streaming, Lakehouse ACID, Fault Isolation, and Serving

## Dual-Horizon Demand Scoring in One RocksDB Operator

Aggregate volume alone cannot distinguish an emerging surge from steady background traffic. Figure \ref{fig:demand-patterns} illustrates two products with identical 120-second counts ($C_l = 20$): the first concentrates 10 purchases into the latest 30 seconds, while the second records only 2. Combining short and long horizons ($S = 30\text{ s}$, $L = 120\text{ s}$) yields a raw burst velocity score:

$$v = \frac{(L/S)\, C_s}{C_l + 1} \ln(1 + C_s),$$

producing **4.567** for the emerging burst versus **0.419** for dispersed demand. Normalized velocity and log volume are blended ($0.7 / 0.3$) across the active window. Crucially, Spark Structured Streaming computes both the 30-second and 120-second signed counts (`+1` purchase, `-1` cancel, floored at 0) inside a **single grouped window aggregation** (`10 s` slide, `30 s` watermark), avoiding a third RocksDB state store and bounding off-heap memory.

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

Under a 2,000 events/s burst, unbounded micro-batches would overwhelm 768 MiB streaming executors. Configuring Kafka offset admission at `3,000` offsets per `5 s` trigger (`~600` events/s nominal ceiling) forces bursts to queue safely inside Kafka rather than crashing Spark (Figure \ref{fig:backpressure}). Importantly, **draining Kafka lag is distinct from evicting RocksDB state**: an empty Kafka queue only indicates that the consumer caught up to the offset frontier, whereas RocksDB rows are evicted solely when newer event timestamps advance the watermark.

\begin{figure}[htbp]
\centering
\diagram{backpressure}
\caption[Offset-capped Kafka backpressure vs.\ event-time watermark eviction]{Admission control caps per-trigger memory while Kafka absorbs bursts; state eviction depends strictly on event-time watermark progression.}
\label{fig:backpressure}
\end{figure}

Operational correctness requires separating four independent failure boundaries rather than treating a container restart as end-to-end exactly-once recovery (Figure \ref{fig:recovery}):

- **Malformed payload quarantine (DLQ):** Both the streaming parser and dead-letter selector share the same native Spark JSON schema. Malformed records are routed to `instacart.events.dlq` with broker acknowledgements; because the DLQ side-channel re-reads committed offset ranges on the driver, its crash boundary is explicitly documented as **at-most-once** if the driver crashes mid-batch.
- **Checkpoint recovery:** Stopping and restarting the streaming container must preserve `query_id`, advance batch progress, reach every partition's acknowledged offset, and suppress replayed duplicate `event_id`s from RocksDB state.
- **In-window vs.\ late cancellation:** Matched purchase/cancel pairs inside the 120-second window sum cleanly to zero in RocksDB, while cancellations arriving after window closure are reconciled in the Iceberg lakehouse table below.

\begin{figure}[htbp]
\centering
\diagram{recovery}
\caption[Four independent streaming fault and recovery boundaries]{Isolating Kafka DLQ quarantine, RocksDB checkpoint continuity, in-window signed cancellation, and durable Iceberg reconciliation.}
\label{fig:recovery}
\end{figure}

## Lakehouse ACID: Cancellation Tombstones, Time-Travel, and Compaction

A cancellation requires two distinct representations in a Lambda system. The streaming window answers *"how much net demand remains right now?"* because reopening closed historical windows for late cancellations would defeat bounded streaming state. The Iceberg lakehouse table (`lakehouse.instacart.live_events`) answers *"is this specific order--product line currently active or cancelled?"*

Each incremental sync merges Kafka records into Iceberg with one terminal row per `(order_id, product_id)` (Figure \ref{fig:lakehouse-acid}). A cancellation writes a durable **tombstone** that takes precedence over purchases, ensuring that replayed or late purchase events can never resurrect a cancelled line. Complete per-partition Kafka offset bookmarks are stored alongside the table snapshots so retries converge idempotently. Because streaming micro-batches accumulate small Parquet files on HDFS, explicit maintenance (`rewrite_data_files` compaction and `expire_snapshots`) consolidates physical files while `VERSION AS OF` time-travel queries verify before-and-after active versus tombstone row counts without altering logical contents.

\begin{figure}[htbp]
\centering
\diagram{lakehouse-acid}
\caption[Incremental Iceberg ACID reconciliation, time-travel, and compaction]{Kafka events merge into one terminal row per order--product pair with cancellation tombstones, verified via \texttt{VERSION AS OF} snapshot diffs and compacted to eliminate small HDFS files.}
\label{fig:lakehouse-acid}
\end{figure}

## Atomic Serving, Indexed MongoDB Lookups, and Worked Rank Shift

Online serving runs zero Spark jobs. Batch publication streams **4,124,180** user recommendations (`109.97 s`) and **49,688** graph metrics (`4.57 s`) into staged MongoDB collections and validates completeness before flipping one atomic generation pointer; live trend bundles similarly validate canonical `SHA-256` payload compatibility before advancing the active trend pointer (Figure \ref{fig:publication}). Readers never observe partially written collections.

\begin{figure}[htbp]
\centering
\diagram{publication}
\caption[Atomic generation swap in MongoDB]{Complete staging writes and version compatibility checks precede a single atomic pointer flip, preventing torn reads across concurrent requests.}
\label{fig:publication}
\end{figure}

For each request, FastAPI reads at most 20 personal recommendations and 20 live trending products, blending **at most 40 distinct candidates** via:

$$S(u,p) = \alpha \hat{s}(u,p) + \beta \widehat{\mathrm{PR}}(p) + \gamma \hat{T}(p),$$

with $(\alpha, \beta, \gamma) = (0.5, 0.2, 0.3)$ for warm users and $(0, 0, 1)$ for unseen cold users (Figure \ref{fig:user-freshness}). Here $\widehat{\mathrm{PR}}(p)$ acts as a catalog centrality prior for trend-only candidates that lack a personal batch score. *(Production hardening note: the current min-max normalizer suppresses constant vectors where $\min = \max$ but does not yet enforce a minimum raw-volume floor; production traffic would add a volume gate to avoid amplifying low-count noise.)*

\begin{figure}[htbp]
\centering
\diagram{user-freshness}
\caption[Decoupled online hybrid blending]{FastAPI combines frozen batch lists with the latest finalized trend pointer across at most 40 candidates, serving both warm and cold users without Spark jobs.}
\label{fig:user-freshness}
\end{figure}

**Worked online rank-shift example:** With `model_version` and `graph_version` held fixed, suppose a candidate product starts with a low personal and graph score totaling $0.0372$ (rank 6th). When a store surge lifts its normalized trend score by $+0.50$ under $\gamma = 0.3$, its trend contribution rises by $+0.1500$, lifting its blended score to $0.1872$ and promoting it from 6th to 5th without retraining any batch model.

**Indexed serving verification (`IXSCAN`):** Serving low-latency lookups over 4.12 million MongoDB documents depends on compound B-tree indexes keyed by `(user_id, generation_id)`. Live `explain()` probes in the Control Room verify that every serving query executes as an indexed `IXSCAN` (zero `COLLSCAN` collection scans), backed by a 30-request, 4-worker concurrent serving probe that distinguishes API query time from end-to-end streaming publication delay.

\clearpage
# Unified Evaluation, Live Verification, and Operational Boundaries

## Offline Recommendation Quality and Weight Sensitivity

All offline recommendation metrics (`NDCG@K` \citep{jarvelin2002}) are evaluated on the official held-out `order_products__train` split across **131,209** users (122,607 with at least one reordered truth item; 107,008 with at least one new-to-user truth item). Table \ref{tab:evaluation} and Figures \ref{fig:subgroups}--\ref{fig:ablation} report the unified results from the live full-cluster run alongside the baseline receipts.

\begin{table}[htbp]
\centering
\footnotesize
\begin{tabular}{@{}>{\raggedright\arraybackslash}p{0.27\linewidth}rrrr@{}}
\toprule
\textbf{Model / configuration} & \textbf{All NDCG@10} & \textbf{Reorder} & \textbf{New-to-user} & \textbf{Cov@10} \\
\midrule
Global popularity & 0.09788 & 0.10474 & 0.02623 & 10 \\
Implicit ALS (\texttt{rank=32}) & 0.13710 & 0.15989 & \textbf{0.02645} & 2,382 (2,264 new) \\
Personal frequency & 0.38676 & 0.49610 & 0.00060 & 34,881 \\
\textbf{Stage-2 logistic ranker} & \textbf{0.42200 (+9.1\%)} & \textbf{0.54184} & \emph{via Stage-1} & 32,800 \\
\bottomrule
\end{tabular}
\caption[Offline next-basket evaluation across 131,209 official held-out users]{Official held-out evaluation ($K=10$). The Stage-2 ranker reaches $\text{ROC-AUC}=0.84638$, $\text{Recall@10}=0.34958$, $\text{Recall@20}=0.45899$, and reorder $\text{Recall@20}=0.74842$.}
\label{tab:evaluation}
\end{table}

\begin{figure}[htbp]
\centering
\includegraphics[width=.96\linewidth]{latex/figures/subgroups.pdf}
\caption[Reordered vs.\ new-to-user subgroup evaluation]{Subgroup breakdown on 131,209 users: (a) the Stage-2 ranker leads reordered items at 0.542 NDCG@10; (b) on unseen items, ALS matches global popularity's NDCG (0.0265 vs.\ 0.0262) while expanding discovery reach 226$\times$ (2,264 vs.\ 10 SKUs).}
\label{fig:subgroups}
\end{figure}

Two findings justify multi-signal fusion over any single baseline. On repeat purchases, fusing recency, streaks, cycle alignment, user priors, ALS, and graph signals lifts overall `NDCG@10` by **+9.1\%** over personal frequency (`0.42200` vs.\ `0.38676`) and lifts reordered `NDCG@10` to **0.54184**. Because personal history features account for 81.6\% of the linear ranker's normalized weight (Appendix A), Stage-2 naturally prioritizes high-confidence repeat staples while unseen-item discovery depends on Stage-1 ALS/graph candidate inclusion and online trend/PageRank blending; on new-to-user ground truth, standalone ALS matches global popularity (`0.02645` vs.\ `0.02623`) while expanding catalog discovery reach **226$\times$** (`2,264` vs.\ `10` distinct products).

\begin{figure}[htbp]
\centering
\includegraphics[width=.96\linewidth]{latex/figures/model-ablation.pdf}
\caption[Overall 4-model comparison and 5-arm offline hybrid weight sensitivity]{(a) Overall NDCG@10 and catalog coverage across all four models; (b) 5-arm hybrid weight sweep substituting historical global popularity as a static proxy for live trend.}
\label{fig:ablation}
\end{figure}

In the 5-arm offline weight sweep (Figure \ref{fig:ablation}b), shifting weight from `pure_model` (`1.0 / 0 / 0`, `0.42200`) to `balanced_default` (`0.5 / 0.2 / 0.3`, `0.32472`) and `pure_trend` (`0 / 0 / 1.0`, `0.09788`) lowers offline accuracy monotonically. **Important methodological caveat:** because the historical dataset lacks real-time store surges, this offline sweep substitutes prior global product frequency as a static proxy for the live trend term (which is why `pure_trend` equals `Global popularity` to five decimals). The sweep therefore quantifies the static relevance cost of reserving serving weight for non-personal signals; measuring whether live store surges improve future purchase accuracy requires an online causal A/B test.

## Four-Tab Live Control Room Verification Protocol

Rather than replaying static caches, the Web Control Room executes real Spark, Kafka, Iceberg, and MongoDB workloads on demand across four sequential systems tabs (Table \ref{tab:control-room}), using cluster-wide mutual exclusion to prevent competing heavy Spark jobs from oversubscribing the 4-core host. The interactive Spark-vs.-Pandas RSS comparison (Tab 1) and the 30-request MongoDB `IXSCAN` latency probe (Tab 4) are measured live during the interactive demonstration rather than frozen into static offline tables.

\begin{table}[htbp]
\centering
\small
\begin{tabular}{@{}>{\raggedright\arraybackslash}p{0.19\linewidth}>{\raggedright\arraybackslash}p{0.41\linewidth}>{\raggedright\arraybackslash}p{0.34\linewidth}@{}}
\toprule
\textbf{Control Room tab} & \textbf{Live experiment executed} & \textbf{Observed pass criterion} \\
\midrule
\textbf{1 · Compute \& Plans} & Compare Iceberg Sort-Merge vs.\ Broadcast, 7-day scans, and sequential Spark vs.\ Pandas under equal 2,048 MiB RSS budget. & Verified output parity first; report total Spark Driver + Worker RSS alongside single-process Pandas RSS. \\
\textbf{2 · Stream \& Recovery} & Inject 660-record quality wave (600 base incl.\ 30 malformed + 60 dup), 400-record cancel wave (199 pairs + 1 marker + 1 poison), 12,240-record burst (2,000/s), and kill-restart (20 seed + 500 new + 20 replay). & Poison $\rightarrow$ DLQ; matched cancels net to 0; Kafka lag drains separately from RocksDB eviction; restart retains \texttt{query\_id} and suppresses all 20 replays. \\
\textbf{3 · Lakehouse ACID} & Sync Kafka stream into Iceberg \texttt{live\_events}, run \texttt{VERSION AS OF} snapshot diff, and trigger \texttt{rewrite\_data\_files} compaction. & Tombstones preserve cancellations against replayed purchases; compaction reduces small HDFS files while preserving logical row counts. \\
\textbf{4 · Lambda Serving} & Freeze \texttt{model\_version} \& \texttt{graph\_version}; run 30-request (4-worker) \texttt{IXSCAN} explain probe; inject +1,000 rush for warm user and Cold User 999999999. & Confirmed \texttt{IXSCAN} (zero \texttt{COLLSCAN}); only \texttt{trend\_version} advances; stacked $\alpha|\beta|\gamma$ bars explain exact rank shifts. \\
\bottomrule
\end{tabular}
\caption[Four-tab live Control Room verification protocol]{End-to-end live verification across all four Control Room tabs, pairing deterministic correctness checks with load, ACID, and serving probes.}
\label{tab:control-room}
\end{table}

Separately, a controlled `local[2]` synthetic publication trace (`48` acknowledged Kafka events across two finalized windows) confirmed immutable multi-version visibility in `12.29 s` and `7.33 s` from watermark-advancing acknowledgement to MongoDB visibility, flipping the top-ranked product while leaving the earlier bundle unchanged. This trace isolates publication delay from cluster checkpoint recovery.

## Governance, Retention, Kubernetes Portability, and Scaling Boundary

Every operational boundary is explicitly separated between **verified controls** and **configured/untested scale-out behavior**:

- **Retention and namespace governance:** Iceberg `expire_snapshots` bounds HDFS metadata growth after compaction, Kafka topic retention bounds replay logs, and Kubernetes manifests isolate workloads inside a dedicated namespace. Role-based access control, TLS encryption in transit, and multi-tenant quotas are documented as production governance requirements rather than tested on the local container stack.
- **Kubernetes portability:** An 8-pod single-host Minikube deployment (7 infrastructure pods plus 1 serving API pod, Figure \ref{fig:k8s}) validates container orchestration, service discovery, persistent storage, and sequential job execution (`step_input` through `step_hybrid`) in fixture mode.
- **Single-host to multi-node scaling boundary:** All full-scale measurements ran on one physical 4-core, 15 GiB RAM (0 B swap) host. While every distributed mechanism (broadcast joins, Iceberg manifest pruning, clustered sorted writes, 96-partition graph shuffles, RocksDB watermarks, and atomic pointer swaps) transfers unchanged to multi-node YARN or Kubernetes clusters, horizontal throughput scaling must be re-measured across independent hosts where network shuffle bandwidth, HDFS rack locality, multi-broker Kafka replication (`RF=3`), and concurrent Iceberg catalog commits dominate.

\begin{figure}[htbp]
\centering
\diagram{kubernetes}
\caption[Single-host 8-pod Kubernetes deployment topology]{Decoupled 8-pod topology (7 infrastructure services plus 1 serving API) validating containerized orchestration and sequential batch jobs on Minikube.}
\label{fig:k8s}
\end{figure}

## Conclusion

The central engineering lesson of this project concerns the **unit of work**: a single input order line expands quadratically into dozens of graph pairs, a duplicated Kafka event must contribute zero net demand, an empty Kafka consumer lag does not imply a closed event-time window, and a process restart does not establish state recovery. By bounding intermediate computation at two clear chokepoints (Stage-1 candidate retrieval at $\le 90$/user offline and atomic generation swaps at $\le 40$ candidates/request online), while enforcing physical-plan discipline, clustered Iceberg writes, backend RDD cleanup, dual-horizon RocksDB watermarks, and indexed MongoDB serving, the full 33.82M-row Lambda + Lakehouse pipeline executes deterministically inside a 15 GiB memory ceiling with zero task failures.

\clearpage
\appendix

# Stage-2 Feature Dictionary and Normalized Importance

Table \ref{tab:features} lists all ten features consumed by the Stage-2 standardized, L2-regularized logistic ranker, and Figure \ref{fig:feature-weights} plots their normalized absolute coefficient shares from the live full-cluster fit. Figure \ref{fig:recency} illustrates the half-life ($h=5$) recency decay property on two contrasting order histories.

\begin{table}[htbp]
\centering
\footnotesize
\begin{tabular}{@{}>{\raggedright\arraybackslash}p{0.22\linewidth}>{\raggedright\arraybackslash}p{0.13\linewidth}r>{\raggedright\arraybackslash}p{0.47\linewidth}@{}}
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
Normalized ALS score & Collaborative & 0.031 & User-normalized implicit ALS dot product (\texttt{rank=32}) \\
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
\clearpage
# Single-Source-of-Truth Parameters and Container Budget

All pipeline, model, streaming, and resource controls live in a single canonical YAML configuration (`config/pipeline.yaml`) paired with explicit container caps (`compose.yaml`), summarized in Table \ref{tab:params}.

\begin{table}[htbp]
\centering
\small
\begin{tabular}{@{}>{\raggedright\arraybackslash}p{0.23\linewidth}>{\raggedright\arraybackslash}p{0.39\linewidth}>{\raggedright\arraybackslash}p{0.32\linewidth}@{}}
\toprule
\textbf{Control boundary} & \textbf{Configured value} & \textbf{Operational role} \\
\midrule
Batch Spark cluster & 4 cores; $2\times 1{,}536$ MiB exec; 1,280 MiB driver; 24 parts & Sequential batch execution within 15 GiB host \\
Live Spark Streaming & 2 cores; $2\times 768$ MiB exec; 3,000 offsets / 5 s & Bounded micro-batch memory under 2,000/s surges \\
Streaming windows & 30 s / 120 s horizons; 10 s slide; 30 s watermark & Single-operator signed burst detection in RocksDB \\
Ingestion \& Iceberg & 65,536-row chunks; \texttt{fanout-enabled=false}; \texttt{scatter\_weeks=4} & Constant ingest RAM; 1 open Parquet writer/task \\
Stage-1 \& Graph bounds & 35 hist / 20 ALS / 15 graph / 20 pop; 96 edge parts & $\le 90$/user ($\le 18.56$M pairs); 238.43M-pair skew \\
Stage-2 Ranker \& Hybrid & 15K fit users; \texttt{regParam=0.05}; $\alpha/\beta/\gamma = 0.5/0.2/0.3$ & Leakage-free ranking and decoupled online blend \\
Daemon caps (\texttt{compose.yaml}) & 512 MiB Kafka/HDFS; 384 MiB Spark; 1 GiB MongoDB cache & 8.375 GiB nominal cap; 9.7 GiB peak / 6.6 GiB live \\
\bottomrule
\end{tabular}
\caption[Canonical configuration parameters and container memory caps]{Single-source-of-truth parameters governing batch compute, streaming backpressure, lakehouse writes, and host memory safety.}
\label{tab:params}
\end{table}

\FloatBarrier
\clearpage
# Historical Plain-Parquet Baseline (Pre-Iceberg Context)

Before migrating to Apache Iceberg 1.12.0, an earlier isolated validation (`Oct 2026`, 2 cores, $1\times 1$ GiB executor, 32 shuffle partitions, `scatter_weeks=13`, 456 daily directories, 177,739 rows in a 7-day slice) measured plain Parquet on HDFS. Because hardware, partition scatter, and slice row counts differ from the live Iceberg cluster, those timings are **not** directly comparable in wall-clock seconds, but they illustrate two qualitative behaviors that motivated our lakehouse upgrade:

1. **Plain-Parquet date-expression gap:** Without Iceberg manifest statistics, filtering by a date expression over timestamps scanned all 456 directories (`1.667 s`) compared with explicit partition predicates (`0.075 s`, a 22.25$\times$ penalty). Iceberg 1.12.0 eliminates this failure mode automatically (`0.143 s` vs.\ `0.109 s`, both reading `1.31 MB`).
2. **Cold storage cache break-even:** Under cold plain-Parquet reads (`2.110 s` uncached vs.\ `2.176 s` build + `0.088 s` reuse), explicit Spark caching broke even at $n = 2$ identical uses (Figure \ref{fig:cache}). On the live containerized Iceberg host, warm Linux OS page caches compress this gap (`2.158 s` vs.\ `2.095 s`), showing why caching must always be measured rather than assumed.

\begin{figure}[htbp]
\centering
\includegraphics[width=.90\linewidth]{latex/figures/cache.pdf}
\caption[Historical cold plain-Parquet cache amortization model]{Historical Oct 2026 cold plain-Parquet reuse curve ($n=2$ break-even); warm OS page caches on the live Iceberg host compress this margin significantly.}
\label{fig:cache}
\end{figure}
