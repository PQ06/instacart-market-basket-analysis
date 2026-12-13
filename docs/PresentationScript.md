Instacart presentation and live demo

Present slides 1 to 17, show the dashboard, then return to slide 18. Allow about ten minutes for the talk and four to five minutes for the demo.

For rehearsal, use two pauses. At the end of slide 3, give the audience a moment to guess what happens when a basket gets ten times bigger. At the end of slide 10, let them think about the tie before you reveal slide 11. You can answer both questions yourself.

1. Grocery recommendations at scale

Good morning. We're Group 03. Imagine you open your grocery app on a hot afternoon. You buy milk every week. You've never bought bottled water here, but in the last few minutes everyone else seems to be buying it. Which one should the app suggest?

2. What should go in the next basket?

There's room for both. The hard part is knowing when each belongs there. In Instacart, roughly six out of ten purchases were repeats. Your history gives us a good reason to suggest milk. The reason to suggest water is in other people's baskets, and it might be only minutes old.

Let's start with what we can learn from one line on a receipt.

3. How a purchase becomes useful data

Our sample receipt says order 101, product 42. The orders table tells us who shopped. The catalog tells us that 42 is milk. Now we can count how often this person buys milk.

If we want to suggest something new, we can also look for products that turn up alongside milk. That means making pairs.

Ten products make 45 pairs. If I put ten times as many products in the basket, would you expect ten times as many pairs?

4. Why the work grows faster than the data

It's actually 110 times as many. Each new item pairs with everything already in the basket. That's how just nine percent of baskets produced nearly half the pairs.

Scoring the whole catalog for every shopper would add ten billion combinations. Now imagine repeating that work every time someone buys a bottle of water.

5. Lambda architecture for grocery recommendations

Our full historical run took 103 minutes. By the time it finished, we might have missed the entire rush.

So we split the work. The upper path prepares personal lists from past orders. The lower path counts recent store purchases as they arrive. MongoDB holds both results. That's our Lambda architecture. The diagram has two paths, but we had one machine to run them on.

6. How the system shares one machine

Four cores and fifteen gigabytes of memory. We used two Spark workers to divide the calculations. We also used two HDFS DataNodes. They each store a copy of the files so one can still serve a read if the other stops.

Those processes share a tight memory budget. Before we try to make Spark faster, let's see how much data it can skip.

7. Which files contain last week's purchases?

We want last week's sales by department. Organising files by product would help us find milk across all dates. Here we need the opposite. Every product, but only seven dates.

HDFS stores the files. Parquet lets us read selected columns. Iceberg tells Spark which files cover those seven dates. The weekly query read just over one megabyte. Getting the purchases into daily files was where we ran into trouble.

8. Why sorting before writing saves memory

Follow Monday on the left. We start writing Monday, switch to Wednesday and Tuesday, then Monday comes back. Keeping a file open for every day means keeping a buffer for every day. With dozens of dates we ran out of memory.

On the right we sort first. Now a task can finish Monday and release its buffer. That answers the date part of our sales question. For the department, remember product 42?

9. A smaller shuffle cut join time by a factor of 7.1

We still need the catalog to tell us that milk belongs to dairy. We tested that match on all 32 million earlier purchase lines. Spark can move rows between workers until the IDs match. That's a shuffle.

But the catalog fits on each worker. Why move millions of purchases when we can send each worker the catalog? We got the same department totals in just over two seconds instead of sixteen. We still had to match every purchase. For recommendations, we can avoid most comparisons altogether.

10. How we choose 20 products from a shortlist

Remember the ten billion possibilities? ALS finds patterns across shoppers. The graph finds products bought together. We add past purchases and bestsellers. Now we have at most ninety candidates per shopper.

We hide a shopper's last basket and use ten clues from earlier orders, including how recently they bought milk, to predict what was in it. We train on up to fifteen thousand shoppers and score everyone. On a separate test we scored nine percent higher than ranking by purchase frequency alone.

Now back to that hot afternoon. Milk sold twenty units. Water sold twenty. Which one's surging?

11. How can we spot a sudden rush?

From the totals alone, we can't tell. Look at the last thirty seconds. Milk sold two, water sold ten. Half the water sales happened in the last quarter of the window.

Spark compares both time spans every ten seconds. But a purchase made before the window ends can arrive after it. When can we safely finish counting?

12. Why a window stays open after the queue drains

Kafka holds waiting purchases. Spark takes up to three thousand per trigger. RocksDB remembers recent purchase IDs and unfinished counts.

Imagine the queue is empty. That means we've read everything that arrived. A checkout could still send us an older purchase. Spark uses a watermark, a line thirty seconds behind the latest event time. When it passes the window end, Spark can finish the count. What if the customer cancels even later?

13. How Iceberg records a late cancellation

While the window is open, we subtract one. After it closes, we leave the published count alone. At the next sync, we record the cancellation against the order and product so a retry can't bring it back.

Suppose the purchase is in file B. Iceberg writes a corrected B and publishes a new file list in one step. That's copy-on-write. We pay for the rewrite so later readers get the corrected rows directly.

14. Two failures, two recovery checks

Iceberg remembers the cancellation. But the running stream has its own memory. If Spark restarts, does it still recognise a purchase it saw before the restart?

We stopped Spark, queued twenty repeats and five hundred new events, then restarted it. Spark restored its checkpoint and recognised all twenty repeats.

The file itself has separate protection. To test HDFS, we stop one DataNode and compare the file's checksum during the outage. Both copies depend on the same host.

15. A new trend window can change the list

Now back to our shopper. Imagine opening the app and waiting for Spark to scan 33 million rows. We avoid that wait by publishing both lists in advance. MongoDB indexes take us straight to the published lists. We combine them and remove duplicates. That's at most forty products to compare.

For returning shoppers, half the score comes from the personal model, twenty percent from product connections and thirty percent from current demand. That last part lets water move up while the model stays fixed.

16. What the recorded runs showed

Start at the bottom. One request took 27 milliseconds. Does that mean a purchase reaches the screen in 27 milliseconds?

No. That's how quickly we read a result that was already available. Above it you can see the work that happens earlier, including five batches to clear a backlog of more than twelve thousand records.

17. What can we verify in the live system?

We'll check the recorded results first. Then we'll choose a product and create our own rush. Watch for two moments. First, Kafka accepts the purchases. Later, a new demand window reaches the app. Only then can we compare the rankings.

18. What we learned on one host

We started with a choice between milk and water. Milk belongs on the list because of what this shopper does every week. Water can earn a place because of what the store is buying right now.

We made that practical by moving less data, limiting how much Spark processes at once and preparing the lists before anyone asks for them. We tested those decisions on one machine with real baskets and simulated event times. Measuring how they scale across machines is the next experiment. Thank you.

Live demo script · About four to five minutes

Use this after slide 17. Read the quoted lines aloud. The other lines tell you where to look and what to do. The figures below were visible on 14 December 2026. If the screen differs, use its numbers. Skip any result you cannot see.

Before speaking

Open Compute & Plans. Check API Online, two workers and Owner idle. If a job is active, leave it running. Check that a returning shopper and a completed trend window are available on Lambda Serving, then return to Compute & Plans. Keep the long tests for rehearsal. The only new workload in this walkthrough is one targeted burst.

Opening · 10 seconds

“The first three tabs show evidence from work we ran earlier. On the last tab we'll change demand together.”

1. Compute & Plans · About 55 seconds

On the left, point to Catalyst execution decisions. In the Join row, point to Same output before pointing at the two times.

“Remember matching milk to dairy? This green check means the department totals agree. Sending the catalog to each worker took the time from sixteen seconds to just over two. This stored run was 7.65 times faster. The earlier run on slide 9 gave 7.1.”

Optional if time permits. On the right, point to the red Pandas and green Spark results only if both are present. Leave Run comparison alone.

“This is a different test. We gave both engines the same memory budget. Pandas crossed it while joining the tables. Spark divided the join into partitions and finished within budget. Only Spark finished, so we can compare which job fit. We can't compare their completion times.”

If asked how the totals were checked, open Inspect Catalyst physical plans & output parity. Point to the two matching output digests, then close it. The digests compare the two Spark plans on the left.

2. Stream & Recovery · About 70 seconds

Click Stream & Recovery. Start at Streaming workload cockpit, in the completed Overload & catch-up result. Leave the orange and blue buttons alone.

“Here the question changes. Can we keep up with the purchases coming in? The backlog peaked at 12,240. Kafka held them while Spark caught up in five batches. The 5,066 on the right counts keys Spark could forget as event time advanced.”

If the result is missing, use Kafka partition end offsets & lag below the chart.

“This tells us how much input is still waiting. Even with zero lag, Spark can keep a window open for late purchases.”

Move down to Checkpoint recovery drill on the right. Trace Seed IDs, Stop Stream, Buffer Dups and Resume & Check. If it says COMPLETED, point to the three green results in order.

“Getting back to zero is encouraging, but a fresh process could catch up and count things twice. We queued twenty repeats and five hundred new events while Spark was down. That's the 520 here.”

“Same query, all four partitions caught up, twenty repeats caught. That last number tells us Spark remembered the purchases from before the restart.”

If incomplete, say “The test is only complete when the query resumes, catches up and recognises the repeats.” Move on without restarting it.

If asked about the 520 valid records at the top, say “Valid means Spark could read the record. A valid record can still be a duplicate. Those top counters cover the current session.”

3. Lakehouse ACID · About 55 seconds

Click Lakehouse ACID. Scroll to Iceberg snapshot inventory. Click interactions on the left. Point to CURRENT under Snapshot lineage on the right.

“We've checked what Spark remembered. Now look at what Iceberg remembers. These 33.8 million lines are spread across 393 files. This snapshot tells us which files belong together.”

If live_events shows zero, say “This separate table gets its own update when we run the sync. A live trend can already be visible before that happens.”

Move up to HDFS replication & DataNode failover drill. Point to Live DataNodes, Block replication and Under-replicated blocks.

“HDFS looks after the bytes. We have two storage processes, two copies of each block and no missing replicas. That's the healthy starting point. To test failure, we'd stop one process and compare the same file's checksum while it's down. Both processes share this machine, so losing the whole machine would take out both copies.”

Only if a completed drill is visible, replace the last three sentences with “During this test one process was down. The file still had the same checksum. Both processes are back now. This covers a single process failure on one machine.”

Leave Sync & compact and Run DataNode failover drill alone during the short talk. They start separate jobs.

4. Lambda Serving · About 90 seconds

Click Lambda Serving. Choose a returning shopper, such as Shopper 1. Keep Hybrid and Balanced selected. Point across Historical batch, Live demand view and Request-time serving.

“We've gone from 393 files to one shopper. The first number is how long the batch took. The middle one tells us which window we're seeing. The last one is how quickly the server answered. Watch the middle one when we send our burst.”

In Served ranking, point to one blue-heavy product and a product with teal. If useful, click a product to show its historical neighbours on the right.

“Blue is the personal score. Purple comes from products' connections in past baskets. Teal is recent demand across the store. The graph on the right comes from old baskets. A rush today can change teal without rebuilding that graph.”

Under Demand burst target product choose a middle-ranked item with little or no teal. Read its name and position aloud. Point to Model, Graph and Window in the strip above the ranking.

“This product will play the part of the bottled water. Let's see if it can move up for the same shopper without retraining the model.”

Click Send 1,000 events once. Wait for the acknowledgement. Keep the same user, product and weights.

“That's the first moment. Kafka accepted the burst. Now we're waiting for the second one, when the app can read a new window containing this product.”

If After · observed appears, compare Model and Graph first. Only if both stayed fixed, give the next line and read both Target ranks aloud.

“The model and graph stayed fixed. The trend window moved forward. We can now compare this product's position before and after the burst.”

If the rank stayed the same, add “The product kept the same position even after the trend updated.”

If either version changed, say “The baseline changed too. We can't isolate the effect of the burst in this comparison.”

If delivery was acknowledged but Latest observation appears or the update is pending, say “We have confirmation of delivery to Kafka. We haven't yet observed the product in a newer published window, so I can't claim a ranking change.” Do not click Send again.

If the request failed before acknowledgement, say “We didn't get confirmation of this burst. I'll show the most recent published list instead.”

Once the controls are available and a trend exists, click Try unseen user. Point to Unseen user · trend only and the score breakdown on the first item.

“This shopper has no purchase history. The personal and graph contributions are zero. All the score comes from store demand. That's how we can offer a first list before we know anything about this shopper.”

If no trend is available, say “Without a personal list or a published trend, we don't have a recommendation for this shopper yet.”

Closing · 10 seconds

“The same store demand can update an existing list or give a new shopper a first list. Let's return to the basket we started with.”

Return to slide 18 and give the closing paragraph.
