---
title: "A Lambda Architecture for Trend-Aware Grocery Recommendation"
author: "Group 03"
date: ""
---

# Workload characteristics and architectural design

## Personal purchase history and aggregate demand

Grocery recommendation combines observations at two levels of aggregation. Repeated purchases by an individual provide evidence of long-term preferences. Recent purchases across the store indicate short-term changes in demand. For example, a household may purchase milk weekly while demand for bottled water increases across many households within minutes. The engineering problem is to incorporate the second signal without repeating the historical computation for each incoming event.

The system returns up to 20 products per request. A batch computation estimates individual relevance from orders available at a fixed cutoff. A streaming computation estimates aggregate demand from purchases and cancellations in completed event-time windows. The serving layer combines these outputs. In the absence of a published personal list, it returns available store trends. An incoming purchase can affect aggregate demand before a later batch incorporates that purchase into the shopper's history. Figure \ref{fig:two-clocks} distinguishes the historical cutoff from the end of the most recent published window.

The scale of the problem depends on the operation. The six source tables describe orders, products and 33.82 million purchase lines. Pairing products within prior baskets generates 238.43 million observations. The incoming JSON stream adds a different constraint. Bursts can arrive more than three times faster than the nominal processing allowance, and a retry must not inflate sales. These are the volume, variety, velocity and veracity dimensions of the workload. Its value depends on serving a useful list while limiting both processing cost and delay.

\begin{figure}[htbp]
\centering
\diagram{two-clocks}
\caption[Personal history and aggregate demand]{The historical model uses purchases up to a fixed cutoff. Store demand can advance to a later window independently.}
\label{fig:two-clocks}
\end{figure}

The evaluation addresses three research questions.

1. **Bounded intermediate work.** How much intermediate data does a 20-item grocery recommendation require at 33.82M rows, and which storage, partitioning, and physical-plan decisions shrink that work without altering the result?
2. **Event-time state and fault isolation.** When events arrive out of order, repeat, or cancel earlier purchases under bursty load, which state must survive a restart and which reconciliation belongs in a durable lakehouse table?
3. **Serving freshness.** Can a new demand window change a shopper's list while the model and graph remain fixed? How does a request identify complete published results?

Table \ref{tab:executive-summary} summarises the results. The study first establishes which observations may enter a prediction (Section 2), then examines how the system processes historical data (Section 3) and incorporates live events (Section 4). Section 5 evaluates operational performance and ranking quality separately.

\begin{table}[htbp]
\centering
\small
\begin{tabular}{@{}>{\raggedright\arraybackslash}p{0.25\linewidth}>{\raggedright\arraybackslash}p{0.31\linewidth}>{\raggedright\arraybackslash}p{0.37\linewidth}@{}}
\toprule
\textbf{Measure} & \textbf{Result} & \textbf{Basis for comparison} \\
\midrule
Join time & \textbf{16.12 s to 2.27 s} & Broadcasting the catalog removed disk spill \\
Selective scan & \textbf{141.9 MB to 1.31 MB} & Full history and a seven-day selection \\
Batch completion & \textbf{9,170 tasks} without failure & Peak host use of 9.7 GiB on a 15 GiB host \\
Recovery & \textbf{20 repeats suppressed} & Replay after a checkpoint restart \\
Serving & \textbf{At most 40 candidates} per request & Indexed MongoDB reads without a Spark job \\
Ranking & \textbf{0.422 NDCG@10} (+9.1\%) & Ten features compared with personal frequency \\
\bottomrule
\end{tabular}
\caption[Summary of results]{Measurements from the four-core host. The ranking comparison uses the held-out baskets. The recovery checks use controlled events.}
\label{tab:executive-summary}
\end{table}

## Batch and streaming architectures

A shopper's purchase frequency provides a strong baseline for staples. To suggest something new, the system also needs evidence from other shoppers. Implicit alternating least squares (ALS) learns patterns from which products people bought together across their histories \citep{hu2008}. A graph records which products shared a basket. PageRank summarises how central each product is in that graph \citep{dave2016}. These signals depend on many orders. A burst of water purchases, by contrast, can be detected by counting recent events alone.

**Computing at two time scales.** A Lambda architecture maintains historical and live computations separately \citep{marz2015}. Spark supplies distributed SQL for the historical path and Structured Streaming for the live path \citep{armbrust2015,armbrust2018,sparkguide}. The two paths agree on product identifiers. They can publish at different times because the application joins their results at request time (Figure \ref{fig:arch}).

A log-based Kappa design could reconstruct history by replaying events. For this workload we chose repeatable snapshots. Each fit of ALS uses ten iterations over interactions derived from 32.43 million prior lines. PageRank runs ten rounds on the filtered product graph. A fixed snapshot makes it possible to repeat these computations with the same chronological cutoff and to exclude future purchases from shared features. The live path then needs to maintain only recent counts and duplicate identifiers. The cost is that personal scores remain fixed between publications.

**Keeping a consistent table.** HDFS stores file blocks and Parquet groups values by column. Neither defines which files belong to a particular version of the purchase table. Apache Iceberg supplies that metadata \citep{icebergwrites}. A reader can select files by partition and column bounds, compare snapshots across a cancellation and continue reading a consistent version during file compaction. Section 3 measures the cost of reading and writing those files. Section 4 explains how corrections change the table.

\begin{figure}[htbp]
\centering
\diagram{architecture}
\caption[End-to-end Lambda and Apache Iceberg architecture]{Decoupled batch, speed, lakehouse ACID, and serving paths sharing product identifiers while isolating compute and state.}
\label{fig:arch}
\end{figure}

## State ownership and consistency boundaries

The full workload ran on one host with **four CPU cores, 15 GiB of RAM and no swap**. Two Spark workers share that capacity. They divide computation into tasks. Two HDFS DataNodes serve a different purpose. They hold separate copies of blocks so that a read can continue if one storage process stops. Both copies depend on the same host. The memory budget in Section 3 includes both sets of processes.

Consider a purchase that arrives twice and is later cancelled. The two messages have different Kafka offsets even if they carry the same event identifier. Spark needs the identifier to recognise the retry. Iceberg needs the order and product identifiers to record the cancellation. MongoDB exposes the published ranking that a shopper can read. Table \ref{tab:state-ownership} separates these responsibilities. Each system commits its own state, so a request can legitimately combine an older personal list with a newer trend window. There is no transaction spanning all four systems.

\begin{table}[htbp]
\centering
\small
\begin{tabular}{@{}>{\raggedright\arraybackslash}p{0.23\linewidth}>{\raggedright\arraybackslash}p{0.37\linewidth}>{\raggedright\arraybackslash}p{0.34\linewidth}@{}}
\toprule
\textbf{State owner} & \textbf{Engineering question answered} & \textbf{Durable boundary} \\
\midrule
Kafka partition offsets & Where does each retained message occur? & A position within one of four partition logs \\
Spark checkpoint \& RocksDB & Which event IDs and open windows survive restart? & Query identity, offset frontier, and watermarked state store \\
Apache Iceberg snapshots & Which order lines are active vs.\ cancelled at version $v$? & Single-table atomic HDFS manifests and cancellation tombstones \\
MongoDB serving snapshots & Which complete batch and trend lists can a request blend? & Collection rename and version readiness check \\
\bottomrule
\end{tabular}
\caption[Durable state ownership across the architecture]{Four independent state owners separating message replay, streaming operator recovery, lakehouse ACID history, and serving visibility.}
\label{tab:state-ownership}
\end{table}

Figure \ref{fig:scaling-wall} relates each processing stage to its main resource constraint. A single purchase illustrates why the unit of analysis matters. It contributes one order line to a sales total, several product pairs to the graph and a count in each applicable streaming window.

\begin{figure}[htbp]
\centering
\diagram{scaling-wall}
\caption[Workload-to-infrastructure mapping]{Direct mapping from physical bottlenecks on 33.82M rows to the distributed storage, compute, streaming, and serving components.}
\label{fig:scaling-wall}
\end{figure}

# Data preparation and recommendation methodology

A purchase line links an order to a product. Joining the order identifies the shopper and the position of the basket in that shopper's history. Joining the catalog supplies the aisle and department. The same line can then contribute to a personal purchase frequency, a department total or a relationship between products. These transformations require different grouping keys, but they share the same restriction on which orders are visible at training time.

## Input validation and deterministic event replay

Ingesting 33.82 million relational order lines inside a 15 GiB host requires strict memory bounding before Spark or HDFS is even invoked. Raw CSV files are validated and converted to typed Parquet in bounded chunks: the 32.43M-row prior order-line table is streamed in **2,000,000-row chunks**, event synthesis reads source facts in **65,536-row batches** across **2,000-user windows**, and temporary partition fanout is capped at **32 open writers**. Narrow integer and floating-point types (8-bit flags and department IDs, 16-bit order positions and aisle IDs, 32-bit entity identifiers, and 32-bit day gaps) cut memory footprints sharply compared with default 64-bit pandas inference.

The validation stage checks both the values in each record and the relationships between tables before distributed processing begins.

- **First-order and cap-30 gap reconstruction:** Missing inter-order gaps on a shopper's first order (`order number = 1`) are normalized to `0.0`. Because Instacart caps reported gaps at 30 days even when longer intervals elapsed, capped records are reconstructed to the minimum weekday-consistent gap in $[30, 36]$ days that aligns with the observed day-of-week difference.
- **Referential and domain validation:** Preflight checks enforce valid integer bounds (`day of week` in $[0, 6]$, `hour of day` in $[0, 23]$, binary reorder flags), strip non-breaking spaces from product names, retain unpurchased catalog SKUs so dimension joins stay complete, verify contiguous cart positions starting at 1, and assert zero overlap between prior and held-out evaluation order identifiers.

Because the public Instacart dataset \citep{instacart2017} provides relative inter-order day gaps rather than absolute wall-clock timestamps, offline training and evaluation rely strictly on observed order sequence numbers. For streaming verification, ingestion deterministically synthesizes event timestamps using entity-keyed SplitMix64 hashing (seed 42) over a **4-week initial scatter window** in the live profile, paired with exponential inter-event deltas (mean 30 seconds, clamped to $[5, 120]$ seconds). Entity-keyed hashing guarantees batch-size invariance: the exact same timestamp sequence is produced regardless of chunk boundaries, while clearly acknowledging that synthetic replay timing cannot establish real-world store surge frequency.

## Data populations and chronological separation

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

## Candidate retrieval and next-basket ranking

Scoring every user against every product would materialize $206{,}209 \times 49{,}688 = 10{,}246{,}112{,}792$ user--product pairs (82 GB per 64-bit floating-point column, exceeding 800 GB for a ten-feature matrix before join overhead). To keep feature assembly bounded inside 1,536 MiB Spark executors, Stage 1 constructs a deduplicated union of at most **90 candidates per user** from four complementary retrievers: up to 35 personal historical items, 20 implicit ALS collaborative neighbors \citep{hu2008}, 15 one-hop co-purchase graph neighbors, and 20 global popular items (Figure \ref{fig:candidates}). To prevent prolific shoppers from exploding the graph retrieval join, one-hop graph expansion is explicitly bounded to each shopper's **top 8 historical anchor items**, expanding at most **10 co-purchased neighbors per anchor** before keeping the top 15 aggregated candidates per user. Across all 206,209 users, Stage-2 feature assembly is strictly capped at $\le 18{,}558{,}810$ pairs (a 552$\times$ reduction).

\begin{figure}[htbp]
\centering
\diagram{candidates}
\caption[Two-stage candidate bounding]{Stage-1 candidate union narrows 10.25 billion possible pairs to at most 90 candidates per user ($\le$18.56M total pairs) before Stage-2 feature assembly.}
\label{fig:candidates}
\end{figure}

**How retrieval limits the final ranking.** Suppose both history and popularity retrieve milk. The union contains one row for milk. A graph neighbour such as cereal can enter even if the shopper has never bought it. During training each row receives a binary label. The label is 1 if the product appears in the last prior basket withheld for that shopper and 0 otherwise. A product absent from the candidate set cannot reach the final list, regardless of its score. Candidate recall on the official holdout was 0.53703.

The two stages have different computational costs.

1. **Log-compressed implicit ALS confidence and block partitioning:** In implicit-feedback ALS, confidence scales linearly with interaction strength ($c_{ui} = 1 + \alpha r_{ui}$, with $\alpha = 10.0$). Feeding raw purchase counts allows a shopper buying bananas 90 times to dominate squared loss and distort latent factors for every other aisle. We therefore compress interaction counts logarithmically ($r_{ui} = 1 + \ln(1 + \text{count})$) and configure latent rank 32, L2 regularization 0.1, 10 iterations, and **$16 \times 16$ distributed user/item blocks** (block size 512, dropping cold-start factor rows during internal transforms) so each alternating least-squares shuffle fits cleanly inside 1,536 MiB executors.
2. **Ranking a short list.** Stage 2 standardises ten features (Appendix A) and fits a binary logistic regression with L2 regularisation of 0.05 and up to 20 iterations. A deterministic hash selects up to 15,000 users for fitting. This limits the cost of repeated optimisation passes. Spark then scores candidates for all 206,209 users in parallel. The ranking score orders products and has no demonstrated probability calibration. Logistic regression makes the coefficients easy to inspect, at the cost of missing nonlinear interactions that trees or neural models could learn.

**Evaluation.** The official labelled basket remains separate throughout fitting. Its 131,209 users form the evaluation population in Section 5. The three user counts refer to different operations on overlapping populations. They should never be added together.

\FloatBarrier

# Distributed batch processing and storage

## Resource allocation on the evaluation host

The batch pipeline reads the cleaned tables from HDFS and computes product, department, shopper and time-of-day aggregates in Spark \citep{armbrust2015}. The catalog join retains one row per purchase line. A subsequent aggregation can reduce those rows to one per shopper, whereas pairing products within baskets increases the row count. The following experiments distinguish the memory needed to write partitions, the cost of moving data between workers and the expansion caused by graph construction.

Table \ref{tab:memory-budget} separates the configured heap and cache allowances from measured host use. The batch driver and its two executors account for 4,352 MiB. Services account for another 4,736 MiB. The resulting 8.875 GiB budget excludes Python processes, thread stacks, JVM metadata and native buffers. An executor heap limit therefore cannot predict total memory use. Without swap, memory pressure can lead to a process being killed even when individual heaps are within their limits.

The reported run completed 9,170 Spark tasks with zero failures. Host use peaked at 9.7 GiB and settled at 6.6 GiB during live operation. The 5.3 GiB difference between the peak and installed RAM describes this run. Larger partitions, more concurrent tasks or a second job can change that margin.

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
\caption[Batch memory budget]{Configured JVM heaps and database cache alongside measured host memory use. Spark worker slots describe scheduling capacity and are not additional allocations.}
\label{tab:memory-budget}
\end{table}

## File selection and partitioned writes

**File selection.** A seven-day demand query requires observations for all products within a short interval. Partitioning the interaction table by calendar day allows Spark to exclude unrelated dates before scanning the selected files. Partitioning directly by product would spread the same query across much of the catalog. With 49,688 products and highly concentrated sales, this alternative also risks many small partitions and a few disproportionately large ones. This is a workload-based rationale. The benchmark compares date predicates, without a separate product-partitioned trial.

**Table metadata.** HDFS stores blocks and Parquet organises values by column. Apache Iceberg 1.12.0 records which files constitute each table snapshot. Metadata for a snapshot points to a manifest list. The manifests record file locations, partition values and column bounds. The planner uses these values to exclude files that cannot match a predicate. Readers can continue using an earlier snapshot during an update, subject to snapshot retention. The Hadoop catalog relies on atomic filesystem renames for commits.



**Grouping rows by day.** A task that receives Monday, Wednesday and then Tuesday may need three open output files. In the unsorted layout, two tasks could hold roughly 60 Parquet buffers per executor, exhausting a 1,536 MiB heap. Repartitioning and sorting by day introduces a shuffle but lets the clustered writer finish one partition before opening the next (Figure \ref{fig:lakehouse-write}). With fanout disabled, each task keeps one writer open. The run committed seven Iceberg tables in roughly three minutes.

\begin{figure}[htbp]
\centering
\diagram{lakehouse-write}
\caption[Clustered sorted Iceberg write vs.\ unsorted fanout OOM]{Repartitioning and sorting by partition key with Iceberg's clustered writer bounds each task to a single open columnar writer instead of exhausting executor memory.}
\label{fig:lakehouse-write}
\end{figure}

\FloatBarrier
## Physical execution plans and benchmark controls

Adaptive query execution (AQE) and automatic broadcast selection can cause two logically equivalent queries to converge on the same physical plan. The benchmark disabled both mechanisms in isolated Spark sessions to compare sort-merge and broadcast hash joins explicitly. Routine batch jobs retained adaptive planning and automatic broadcast selection.

The experiment used 24 shuffle partitions on four cores to limit scheduling overhead while distributing the intermediate data. Each comparison included a warm-up followed by three measured repetitions. The reported times are medians. Matching SHA-256 digests of the aggregates established output agreement for the compared Spark plans (Figures \ref{fig:catalyst-plan} and \ref{fig:iceberg-bench}, Table \ref{tab:iceberg-bench}).

\begin{figure}[htbp]
\centering
\diagram{catalyst-plan}
\caption[Sort-Merge vs.\ Broadcast-Hash physical execution plan]{Broadcasting small dimension tables removes fact-table shuffling, sorting, and disk spill while producing identical department aggregates.}
\label{fig:catalyst-plan}
\end{figure}

\begin{figure}[htbp]
\centering
\includegraphics[width=.96\linewidth]{latex/figures/iceberg-benchmarks.pdf}
\caption[Join and scan performance on Iceberg 1.12.0]{Median of three runs with four cores, two 1,536 MiB executors and 24 shuffle partitions. Broadcasting the catalog reduced join time by a factor of 7.10. Both seven-day predicates reduced bytes read by a factor of 108.6 relative to the full scan.}
\label{fig:iceberg-bench}
\end{figure}

\begin{table}[htbp]
\centering
\small
\setlength{\tabcolsep}{5pt}
\begin{tabular}{@{}>{\raggedright\arraybackslash}p{0.24\linewidth}>{\raggedright\arraybackslash}p{0.24\linewidth}>{\raggedright\arraybackslash}p{0.24\linewidth}>{\raggedright\arraybackslash}p{0.21\linewidth}@{}}
\toprule
\textbf{Experiment} & \textbf{Baseline arm} & \textbf{Optimized arm} & \textbf{Verified effect} \\
\midrule
Small local join counterexample (795K rows) & Sort-Merge: 1.041 s & Broadcast-Hash: 1.062 s & No speedup at small scale (broadcast overhead matches shuffle) \\
Full Iceberg join (32.43M prior lines) & Sort-Merge: 16.117 s (292.21 MB shuffle; 402.65 MB mem / 30.28 MB disk spill) & Broadcast-Hash: 2.271 s (6.11 KB shuffle; 0 B spill) & \textbf{7.10$\times$ faster}; no disk spill \\
7-day selective scan (581,017 rows / 33.82M) & Full scan: 1.683 s (141.94 MB, 67 tasks) & Date expr: 0.143 s; Partition key: 0.109 s (both 1.31 MB, 3 tasks) & \textbf{108.6$\times$ less I/O} vs.\ full scan; 1.31$\times$ between equivalent filters \\
Repeated Iceberg aggregation & Uncached: 2.158 s & Explicit cache reuse: 2.095 s & Warm OS page cache leaves negligible margin to amortize build cost \\
\bottomrule
\end{tabular}
\caption[Full-scale Iceberg physical benchmarks and small-scale counterexample]{Physical plan benchmarks comparing small-scale and full-scale joins, Iceberg manifest pruning, and cache amortization.}
\label{tab:iceberg-bench}
\end{table}

**Join cost.** Date pruning helps a time-limited query, whereas the department benchmark requires all 32.43 million prior lines. Here the relevant cost is the movement of rows between workers. Broadcasting is feasible because the product and department tables fit in each executor. A larger dimension could exhaust that memory and favour a distributed join instead.

On the small local run, the broadcast join took 1.062 s and the sort-merge join took 1.041 s. At full scale, broadcasting the small catalog let workers match rows locally. Shuffle fell from 292.21 MB to 6.11 KB and spill fell to zero. The median runtime dropped from 16.117 s to 2.271 s with matching totals. The two environments differ, so the experiments do not establish a universal size threshold.

**Interpreting spill.** The sort-merge plan reported 402.65 MB of memory spill and 30.28 MB of disk spill. Spark measures the size of the data in memory separately from the bytes written to disk. Adding them would count two representations of the same work. Shuffle measures a different cost, the transfer of data between partitions.

**Scan cost.** Both seven-day filters read 1.31 MB across three tasks, compared with 141.94 MB across 67 tasks for the full scan. Iceberg can eliminate files from consideration using partition values and column bounds. A task count alone cannot establish a file count. Appendix C reports the separate plain-Parquet experiment in which the date expression prevented directory pruning.

**Reuse cost.** Once the operating system had warmed its file cache, explicit Spark caching saved only 63 ms per reuse. The cost of building and retaining that cache must be recovered over repeated reads before it is worthwhile.

## Basket size and graph expansion

The department join preserves the number of purchase lines. A self-join within each basket has a different scaling law. A basket of $m$ distinct products emits $m(m-1)/2$ unordered pairs via a self-join on order identifier with strict product-ID ordering ($p_1 < p_2$): a 10-item basket produces 45 pairs, whereas a 100-item basket produces 4,950. Across the 3.21M prior baskets, just **303,410 baskets** with more than 20 items (**9.4\%** of orders) generate **113,678,023 of 238,428,378** raw pair occurrences (**47.7\%**, Figure \ref{fig:basket-expansion}).

\begin{figure}[htbp]
\centering
\includegraphics[width=.90\linewidth]{latex/figures/basket-expansion.pdf}
\caption[Quadratic basket-to-pair expansion skew]{Basket-size skew across 3.21M prior orders: baskets larger than 20 items represent 9.4\% of orders but generate 47.7\% of all 238.43M raw co-purchase pairs.}
\label{fig:basket-expansion}
\end{figure}

To reduce the graph carried into each iteration after the initial pair expansion, the pipeline aggregates pair support first, prunes noisy single-occurrence edges (`support` $\ge 2$), duplicates undirected edges into directed pairs, and repartitions the edge table by source product across **96 partitions** before running iterative GraphFrames PageRank (reset probability 0.15, 10 iterations). We chose distributed topology-only GraphFrames PageRank over single-node graph libraries (which require pulling the full edge list into driver RAM) and over per-user personalized PageRank (which would multiply compute by 206,209 users). Importantly, co-purchase edge counts, personal one-hop graph affinity, and global PageRank measure three distinct signals (Table \ref{tab:graph-distinction}).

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

**Memory between iterations.** The graph and collaborative models reuse intermediate results across iterations. Writing wide stage outputs to HDFS in Parquet and reading them back shortens the execution plan at the cost of additional I/O. Narrow results that are reused within a stage can remain cached until their final consumer finishes.

Spark SQL cache eviction alone leaves some internal MLlib and GraphX datasets resident. The pipeline records the persistent datasets before each algorithm, materialises the required output and releases newly registered datasets when the stage ends. In the recorded run this reclaimed nine GraphX and two MLlib datasets. The driver also retains a bounded history of 50 jobs, 100 stages and 50 SQL executions for monitoring.

The resulting personal lists and graph scores represent the historical cutoff. Store demand can change while those results remain valid, motivating a separate computation over incoming events.

\FloatBarrier
# Event-time processing, recovery and online serving

## Demand estimation over two time horizons

Aggregate volume alone cannot distinguish an emerging store surge from steady background demand. Figure \ref{fig:demand-patterns} illustrates two products with identical 120-second net counts ($C_l = 20$): the first concentrates $C_s = 10$ purchases into the latest 30 seconds, while the second records only $C_s = 2$. Combining short-horizon net count $C_s$ ($S = 30\text{ s}$) and long-horizon net count $C_l$ ($L = 120\text{ s}$) yields a volume-regularized burst velocity score:

$$v = \frac{(L/S)\, C_s}{C_l + 1} \ln(1 + C_s),$$

where $(L/S)\,C_s/(C_l+1)$ measures short-to-long rate acceleration and $\ln(1 + C_s)$ dampens single-event noise, producing **4.567** for the emerging burst versus **0.419** for dispersed demand. Within each finalized window, velocity and log-scaled long volume are max-normalized into $[0, 1]$ and blended ($0.7 / 0.3$).

Three streaming state-management choices keep the speed layer bounded inside two 768 MiB executors:

1. **State placement.** The streaming query must remember recently seen identifiers and unfinished windows. RocksDB keeps much of this working set in native memory and local files, reducing pressure on the JVM heap. Native buffers still consume host RAM. For restart recovery the live deployment stores Spark checkpoints on a shared persistent volume mounted by the streaming processes. This volume is separate from replicated HDFS data.
2. **Chained watermarked operators and 12-pane state math:** The pipeline applies one 30-second event-time watermark, chains event-ID deduplication (State Store 1) directly into a single 120-second sliding window with a 10-second slide (State Store 2), and computes the 30-second short count conditionally inside that same aggregation (`event time` $\ge$ `window end - 30 s`, summing $+1$ for purchases and $-1$ for cancels, floored at 0). Folding both horizons into one aggregation eliminates a third RocksDB store. Because a 120-second window sliding every 10 seconds assigns every event to **$120 / 10 = 12$ overlapping panes**, a rough estimate of active keys, excluding extra retention while the watermark advances, is $(\text{active SKUs} \times 12\text{ panes}) + (\text{event rate} \times 30\text{ s dedup horizon})$.
3. **Append mode, static per-batch ranking, and dual time-scale profiles:** Global top-20 ranking and cross-product max-normalization require seeing *all* products finalized for a given window end, an operation Spark cannot execute inside a continuous stateful operator. Running the query in `append` mode makes results eligible for output when the latest event time advances beyond $\text{window end} + 30\text{ s}$, handing a static DataFrame to micro-batch ranking. Two configured time-scale profiles separate accelerated historical replay (30 m / 120 m windows, 5 m slide, 10 m watermark, 25,000 offsets / 10 s) from real-time live verification (30 s / 120 s windows, 10 s slide, 30 s watermark, 3,000 offsets / 5 s).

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

## Admission control, deduplication and late arrivals

A demand burst can deliver 2,000 events per second. Kafka distributes messages by shopper identifier across four partitions. Records for one shopper retain their partition order, although busy shoppers can still concentrate work. Spark admits up to 3,000 offsets per five-second trigger. At that cadence the nominal rate is 600 events per second. In a five-second interval at the burst rate, approximately 10,000 events arrive and about 7,000 must wait even if Spark finishes its batch on time (Figure \ref{fig:backpressure}). This limit moves waiting work into Kafka. A sustained excess would eventually exceed retention.

**Input progress and state eviction.** Zero lag means Spark has reached the latest observed offsets. A window ending at 12:02 can still be open. With a 30-second delay, an event timestamp of 12:02:31 can advance the watermark to 12:02:01. Once Spark applies that watermark, it can finalise the window and release its state. Simply waiting 31 seconds without newer event times does not have the same effect.

\begin{figure}[htbp]
\centering
\diagram{backpressure}
\caption[Offset-capped Kafka backpressure vs.\ event-time watermark eviction]{Admission control caps per-trigger memory while Kafka absorbs bursts; state eviction depends strictly on event-time watermark progression.}
\label{fig:backpressure}
\end{figure}

- **Malformed payload quarantine (DLQ trade-off):** Both the streaming parser and dead-letter selector share the identical native Spark JSON schema. Rather than splitting the streaming DataFrame into dual sinks with separate checkpoints (which would double Kafka reads on every clean batch), a driver-side side-channel re-reads committed offset ranges containing malformed records and publishes them to the dead-letter topic with broker acknowledgements. The explicit trade-off is documented upfront: DLQ quarantine is **at-most-once** if the driver crashes mid-batch.

**Cancellation semantics.** Within an open window, a purchase and a matching cancellation contribute a net count of zero. Once the window closes, the system retains the published result and reconciles later corrections in the historical table.

## Reconciliation of cancellations after window closure

A cancellation affects both an aggregate and an individual record. The streaming computation estimates net demand within an event-time window. Reopening every previously published window would require retaining historical state indefinitely. The Iceberg table instead records whether each order line remains active, allowing a later cancellation to correct the durable record independently of the published aggregate.

**Logical correction.** The live event table is partitioned by event day. The application identifies an order line by its order and product identifiers. For each incoming group, cancellation takes precedence over purchase. The latest timestamp and then the smallest event identifier resolve ties. A subsequent purchase cannot replace a cancelled line. Retaining the cancellation as a record, or tombstone, makes replay safe even when the cancellation arrives first (Figure \ref{fig:lakehouse-acid}).

**Physical update.** The synchronisation job uses an Iceberg merge and leaves the merge mode at its documented default, copy-on-write \citep{icebergconfig,icebergwrites}. Consider a snapshot consisting of files A, B and C. If an existing purchase in B is cancelled, the writer creates replacement data for B, retaining the other rows in that file. The new snapshot references A, the replacement and C. Publication is atomic at the table level. A reader using the preceding snapshot still sees the original B while that snapshot is retained.

**Cost of the choice.** The live table is updated in bounded synchronisations, independently of the streaming query. Copy-on-write pays the rewrite cost during synchronisation and simplifies later snapshot scans. Even one correction can require rewriting a large file. Merge-on-read can defer some of this work by recording changes separately, at the cost of reconciling them during reads and maintaining the additional files. Frequent updates across many files would justify measuring both modes. The present study did not benchmark them against each other. Neither mode by itself prevents a replayed purchase from replacing a cancellation. That property follows from the precedence rule above.

**Restart and maintenance.** The synchronisation job records the next Kafka offset for each partition after committing the table update. A failure between these two commits can cause the next job to read the same offset range again. The deterministic merge converges on the same logical rows. Snapshot comparisons track active and cancelled lines across versions. Compaction combines qualifying small files with a minimum of two input files. Snapshot expiration retains at least the five most recent snapshots.

\begin{figure}[htbp]
\centering
\diagram{lakehouse-acid}
\caption[Incremental Iceberg ACID reconciliation, time-travel, and compaction]{Kafka events merge deterministically into one terminal row per order--product pair with cancellation tombstones, verified via \texttt{VERSION AS OF} snapshot diffs and compacted to eliminate small HDFS files.}
\label{fig:lakehouse-acid}
\end{figure}

## Recovery of stream state and stored data

A process can restart and still produce an incorrect result if it loses its position or forgets previously processed identifiers. Conversely, a valid checkpoint cannot restore an unavailable input file. The two experiments therefore use different success criteria (Figure \ref{fig:recovery}).

**Checkpoint recovery.** The experiment processes 20 purchases and stops the streaming process. While the process is down, Kafka receives the same 20 identifiers and 500 new events. The restarted query must retain its identity, advance beyond the previous batch and catch up on every partition. Suppression of all 20 repeats tests whether the restored state also retained the identifiers. Catching up alone would be insufficient because a fresh query could count those purchases twice.

**File availability.** With replication factor two, HDFS places each block on both DataNodes. This roughly doubles block storage and adds write traffic. The benefit is observable by stopping one process and comparing the SHA-256 checksum of the same file before and during the outage. One-second heartbeats and a six-second stale interval help the NameNode avoid directing reads to the stopped DataNode. Until the second copy is available again, the surviving copy has no redundancy. A host failure would remove both. A successful read during the outage establishes availability for the tested file on one host.

\begin{figure}[htbp]
\centering
\diagram{recovery}
\caption[Five independent streaming fault and recovery boundaries]{Isolating container restarts, RocksDB checkpoint continuity, at-most-once Kafka DLQ quarantine, durable Iceberg reconciliation, and atomic serving promotion.}
\label{fig:recovery}
\end{figure}

## Snapshot publication and request-time ranking

**Access pattern.** A serving request requires a short ordered list for one shopper and a complete trend window. MongoDB supports these reads through compound indexes while Spark remains outside the request path. Publication must also prevent a reader from selecting a generation that is still being written. Figure \ref{fig:publication} shows the two steps.

1. **Staging and validation.** A lease limits publication to one writer at a time. Executors write to staging collections in unordered groups of 5,000 documents. Publishing 4,124,180 recommendations took 109.97 s and publishing 49,688 graph metrics took 4.57 s. The publisher builds the indexes and checks document counts and index definitions before making each collection visible.
2. **Version selection.** Each validated staging collection replaces its active counterpart through an atomic rename. The publisher marks the generation ready only after both collections pass validation. The separate collection renames do not constitute a transaction across collections. Trend windows are published independently as immutable documents identified by source and window end, with a SHA-256 digest and a time limit on retention.

\begin{figure}[htbp]
\centering
\diagram{publication}
\caption[Two-layer atomic promotion in MongoDB]{Staged bulk writes, index creation, and count validation precede an atomic collection rename and readiness gate, so a reader can check the published version.}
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

**Worked example.** Suppose the personal and graph contributions for water sum to 0.0372 and its initial trend contribution is zero. Increasing its normalised trend by 0.50 adds $0.30 \times 0.50 = 0.15$, giving a score of 0.1872. If the product immediately above water scores 0.16 and the next scores 0.21, water rises from sixth to fifth provided the others stay fixed. A product facing a gap larger than 0.15 would stay in place. The model version, graph version, window end and score therefore convey more information than rank alone.

\FloatBarrier
# Evaluation and deployment limits

The evaluation separates three questions. Can the system process the workload within the available resources? Can it recover its state and publish a newer result? Does the historical ranking place the next purchases near the top? The first two require execution measurements. The third requires held-out purchases.

## Operational evidence from the shared cluster

The four experiments in Table \ref{tab:control-room} distinguish recorded runs from observations that change on each request. An inspection of the deployed dashboard on 14 December 2026 provided a check on the earlier measurements in Section 3. Its stored benchmark recorded 9,178 task attempts with zero failures. The earlier run recorded 9,170. We report the runs separately because timing, task counts and input layouts can vary.

\begin{table}[htbp]
\centering
\small
\begin{tabular}{@{}>{\raggedright\arraybackslash}p{0.18\linewidth}>{\raggedright\arraybackslash}p{0.38\linewidth}>{\raggedright\arraybackslash}p{0.37\linewidth}@{}}
\toprule
\textbf{Measure} & \textbf{Observation on the deployed system} & \textbf{Interpretation and scope} \\
\midrule
Join performance & Matching output digests for the department totals. The median fell from 16.270 s to 2.127 s. & Broadcasting the catalog gave a $7.65\times$ speedup in this run. The earlier measurement was $7.10\times$. Both favoured broadcast. \\[5pt]
Stream recovery & The burst backlog fell from 12,240 to zero across five batches. A separate restart queued 520 events and suppressed 20 repeats. & The query retained its identity and reached the target offset in each partition. These checks cover input progress and duplicate state. They leave final product totals unaudited. \\[5pt]
Storage state & The historical interactions snapshot referenced 33,819,106 rows in 393 files. Both DataNodes were available with no under-replicated blocks. & Iceberg defines table membership. HDFS keeps two block copies. A healthy replica count alone provides no evidence of a read during failure. \\[5pt]
Online serving & The stored batch took 103 minutes. One returning shopper's lookup took 27 ms on the server. An unseen shopper received only trend contributions. & The lookup reads published results. A single request gives neither a latency distribution nor the delay from purchase to publication. \\
\bottomrule
\end{tabular}
\caption[Observations from the deployed system]{Recorded compute and recovery results alongside storage and serving observations. The request time excludes browser and network latency.}
\label{tab:control-room}
\end{table}

**Resource isolation.** In live operation two cores serve the stream and two are available to additional jobs. Exclusive experiments reserve the cluster. In the separate engine comparison, the stream pauses while Pandas and Spark run sequentially against a sampled 2,048 MiB resident-memory budget. The monitor stopped Pandas during its hash merge at 2,185 MiB. Spark completed at a sampled peak of 1,817 MiB across driver and executors. Sampling can detect an excess after it occurs. As only one engine finished, this trial establishes a capacity difference for the tested plans, with no cross-engine equality or speed ratio.

**Controlled inputs.** The quality test adds 60 duplicate copies to 600 records including 30 malformed messages. The cancellation test supplies 199 purchase and cancellation pairs, one event to advance time and one malformed record. The stress test adds 240 duplicates to 12,000 base records at a target of 2,000 base records per second. Across the recorded stress interval, 5,066 state keys expired. This count measures a different operation from consuming the backlog. Session totals can include multiple injections.

**Separate storage checks.** The live event table had no committed rows at inspection. Its synchronisation runs separately from trend publication. Testing a correction requires comparing active and cancelled lines across two committed snapshots. Compaction should preserve the logical rows while consolidating eligible files. The separate DataNode drill requires a matching file checksum during the outage and restoration of both nodes afterwards.

**Freshness protocol.** For one returning shopper, the experiment fixes the model, graph and weights, then injects 1,000 events focused on a selected product. A later window containing that product in the trend list establishes visibility. A rank change is a separate outcome. The optional index probe uses 30 requests across four workers and checks the database query plans for index scans. These procedures describe tests available on the deployment, independent of the observations in Table \ref{tab:control-room}.

**Publication delay.** The 27 ms observation in Table \ref{tab:control-room} measures a request after publication. A separate two-core experiment measured the interval from acknowledgement of events that advanced the watermark to visibility in MongoDB. The trace comprised 48 acknowledged events and two completed windows. The intervals were 12.29 s and 7.33 s. The top product changed while the earlier result remained available. Two observations establish the sequence of events but cannot estimate a latency distribution.

## Ranking quality for repeat and new purchases

For each of 131,209 shoppers we compare the first ten suggestions with the next labelled basket. A correct suggestion near the top earns more credit than the same suggestion near the bottom. NDCG@10 divides this discounted gain by the best possible gain for that basket \citep{jarvelin2002}. A value of 0.422 is a ranking score, not the percentage of products purchased.

Of these shoppers, 122,607 bought at least one product again and 107,008 bought at least one unfamiliar product. A single basket can contribute to both groups. Table \ref{tab:evaluation} and Figures \ref{fig:subgroups} and \ref{fig:ablation} separate the ability to predict staples from the ability to suggest something new.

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

Figure \ref{fig:ablation}b shows a decline in NDCG@10 from 0.42200 for the personal model alone to 0.32472 for the balanced weights and 0.09788 for the trend term alone. The historical data contain no observed store-wide demand stream with absolute timestamps. The five comparisons therefore use historical popularity in place of live demand. These results quantify the cost of substituting that proxy for personal information. Measuring the effect of a genuine surge on subsequent purchases would require an online controlled comparison.

## Architectural alternatives and trade-offs

Table \ref{tab:alternatives} summarizes the major architectural alternatives evaluated during design and the specific physical or operational reason each alternative was rejected.

\begin{table}[htbp]
\centering
\footnotesize
\setlength{\tabcolsep}{5pt}
\begin{tabular}{@{}>{\raggedright\arraybackslash}p{0.21\linewidth}>{\raggedright\arraybackslash}p{0.23\linewidth}>{\raggedright\arraybackslash}p{0.23\linewidth}>{\raggedright\arraybackslash}p{0.26\linewidth}@{}}
\toprule
\textbf{Layer} & \textbf{Selected design} & \textbf{Primary alternative} & \textbf{Reason selected over alternative} \\
\midrule
Overall architecture & Lambda + Iceberg Lakehouse & Streaming-only Kappa & Fixed cutoffs simplify repeated ALS and PageRank passes and avoid retaining full histories in stream state \\
Table format & Apache Iceberg 1.12 (\texttt{HadoopCatalog}) & Plain HDFS Parquet / REST Catalog & Addresses the observed 22.25$\times$ date-filter penalty and enables \texttt{MERGE INTO} tombstones; single-writer fits \texttt{HadoopCatalog} (REST needed for multi-writer prod) \\
Streaming state & RocksDB off-heap StateStore & Default JVM Heap StateStore & Reduces heap pressure while consuming native memory and disk across 12 overlapping sliding panes \\
Horizon aggregation & Single conditional 30 s / 120 s operator & Two independent streaming queries & Eliminates a 3rd RocksDB store and halves Kafka deserialization overhead \\
Stage-2 ranker & Standardized L2 Logistic Regression & Full cross-join / Distributed GBDT & Avoids 10.25B-pair explosion; fits convexly in 1.5 GiB executors with interpretable linear weights \\
Serving publication & Staged MongoDB rename + \texttt{IXSCAN} & Direct upserts / Online Spark & Zero Spark jobs at request time; atomic rename + readiness gate prevents torn reads \\
\bottomrule
\end{tabular}
\caption[Design alternatives considered and rejected across all six layers]{Architectural trade-offs justifying each core Big-Data engineering choice against its strongest practical alternative.}
\label{tab:alternatives}
\end{table}

## Retention, monitoring and deployment scope

Every operational boundary is explicitly separated between **verified controls** and **configured or untested production scale-out requirements**:

- **Monitoring.** The dashboard observes container memory and CPU use, Spark worker capacity, HDFS DataNode availability, Kafka lag, stream watermarks, RocksDB state and MongoDB query plans. Each measure answers a separate question. For example, a healthy Spark process can still be behind the input stream. Offsets reveal that backlog, while the watermark indicates which windows can close.
- **Privacy, retention, and namespace governance:** The public Instacart dataset contains only anonymized integer identifiers with no personally identifiable information (PII). Kafka enforces bounded log retention (24 hours / 2 GiB delete policy), Iceberg expires old snapshots (retaining the last 5) after small-file compaction, MongoDB expires stale trend bundles via TTL indexes, and Kubernetes manifests isolate workloads inside a dedicated namespace. Role-based access control (Kerberos/Ranger), TLS encryption in transit, and hot/cold storage tiering are documented as production governance layers beneath Iceberg rather than simulated on the local container stack.
- **Kubernetes portability:** An 8-pod single-host Minikube deployment (7 infrastructure pods plus 1 serving API pod, Figure \ref{fig:k8s}) validates container orchestration, service discovery, persistent storage, and sequential execution of all six pipeline stages in fixture mode.
- **Deployment scope.** The full run used a single host. The Minikube fixture checks whether the stages work together with Kubernetes services and persistent storage. It uses one DataNode. The two-copy failure experiment belongs to the separate full deployment. A scale-out study would require independent hosts, measurements of network shuffle and data locality, and tests of broker replication and concurrent catalog commits.

\begin{figure}[htbp]
\centering
\diagram{kubernetes}
\caption[Single-host 8-pod Kubernetes deployment topology]{Decoupled 8-pod topology (7 infrastructure services plus 1 serving API) validating containerized orchestration and sequential batch jobs on Minikube.}
\label{fig:k8s}
\end{figure}

## Conclusion

The results support separating historical ranking, event-time aggregation and request-time scoring for this workload. Each stage limits a different source of computational cost. The experimental evidence also distinguishes the recovery of processing state from the availability of stored data.

**Batch cost.** Just 9.4\% of prior baskets generated 47.7\% of product pairs. Grouping writes by day limited each task to one writer. Restricting feature assembly to 90 products per shopper kept the ranking stage below 18.56 million pairs. Broadcasting the catalog reduced join time by a factor of 7.10 on the full workload.

**Recovery.** Replaying event identifiers after a restart tests Spark's memory of prior purchases. Reading the same file during a DataNode outage tests HDFS replication. Recording a cancellation in Iceberg prevents a later retry from restoring the purchase. All three checks depend on storage that survived the experiment.

**Serving and scope.** Combining two published lists limits request-time ranking to 40 products. The offline ranker improved NDCG@10 by 9.1\% over personal frequency. A change in rank during simulated demand demonstrates freshness. Establishing a benefit to shoppers would require real traffic and a controlled comparison. Measuring horizontal scaling would require independent hosts.

\clearpage
\appendix

# Ranking features and normalised coefficient magnitudes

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
# Runtime parameters and resource budgets

Table \ref{tab:params} records the settings used to interpret the experiments. The batch and streaming rows describe different phases of execution. Their core allocations should not be added together.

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
# Historical baseline for plain Parquet

Before migrating to Apache Iceberg 1.12.0, an earlier isolated validation (Oct 2026, 2 cores, $1\times 1$ GiB executor, 32 shuffle partitions, 13-week scatter, 456 daily directories, 177,739 rows in a 7-day slice) measured plain Parquet on HDFS. Because hardware, partition scatter, and slice row counts differ from the live Iceberg cluster, those timings are **not** directly comparable in wall-clock seconds, but they illustrate two qualitative behaviors that motivated our lakehouse upgrade:

1. **Plain-Parquet date-expression gap:** Without Iceberg manifest statistics, filtering by a date expression over timestamps scanned all 456 directories (1.667 s) compared with explicit partition predicates (0.075 s, a 22.25$\times$ penalty). The two filters read the same volume in the Iceberg experiment (0.143 s vs.\ 0.109 s, both reading 1.31 MB).
2. **Cold storage cache break-even:** Under cold plain-Parquet reads (2.110 s uncached vs.\ 2.176 s build + 0.088 s reuse), explicit Spark caching broke even at $n = 2$ identical uses (Figure \ref{fig:cache}). On the live containerized Iceberg host, warm Linux OS page caches compress this gap (2.158 s vs.\ 2.095 s), showing why caching must always be measured rather than assumed.

\begin{figure}[htbp]
\centering
\includegraphics[width=.90\linewidth]{latex/figures/cache.pdf}
\caption[Historical cold plain-Parquet cache amortization model]{Historical Oct 2026 cold plain-Parquet reuse curve ($n=2$ break-even); warm OS page caches on the live Iceberg host compress this margin significantly.}
\label{fig:cache}
\end{figure}

\clearpage
