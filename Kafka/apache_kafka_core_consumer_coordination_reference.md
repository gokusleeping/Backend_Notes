<style>
  :root {
    --primary: #0f172a;
    --accent: #2563eb;
    --border: #e2e8f0;
    --bg-badge: #eff6ff;
    --badge-text: #1d4ed8;
  }
  @media print {
    body { font-size: 11pt; color: #111827; }
    h1, h2, h3 { break-after: avoid; }
    pre, blockquote, table { break-inside: avoid; }
    .page-break { page-break-before: always; }
    * { -webkit-print-color-adjust: exact !important; print-color-adjust: exact !important; }
  }
</style>

# Apache Kafka Deep-Dive: Core Architecture & Consumer Coordination

---

## K02 How do topics and partitions determine parallelism?

In Apache Kafka, **partitions are the fundamental unit of parallelism** for both writing (producing) and reading (consuming) messages within a topic. A topic defines the logical category of data, while its partitions define how that data physically splits across the cluster to scale throughput.

---

### 1. Consumer-Side Parallelism (The Primary Bottleneck)

Kafka enforces a strict concurrency rule within consumer groups: **each partition can be consumed by at most one consumer instance within the same group at any given time.**

* **Equal partitions and consumers ($N = N$):** Each consumer thread reads from exactly one partition. This achieves balanced, maximum parallelism.
* **More consumers than partitions ($N_{consumers} > N_{partitions}$):** The extra consumers remain completely idle. They act purely as hot-standbys for failover.
* **Fewer consumers than partitions ($N_{consumers} < N_{partitions}$):** Individual consumers are assigned multiple partitions, dividing their processing bandwidth across them.

```
Topic: Orders (3 Partitions)
[ Partition 0 ] ----> [ Consumer A ]
[ Partition 1 ] ----> [ Consumer B ]
[ Partition 2 ] ----> [ Consumer C ]
                      [ Consumer D ]  (Idle — no partition available)
```

> **Rule:** You cannot increase consumer concurrency beyond the total number of partitions in a topic using standard partition assignment.

---

### 2. Producer-Side Parallelism

Producers achieve parallelism by writing to multiple partitions concurrently:

* **Keyed Messages:** When a record includes a key, Kafka hashes it (`murmur2(key) % total_partitions` in default partitioners) to assign it deterministically to a specific partition. All events with the same key maintain strict ordering, but different keys spread across partitions and process concurrently.
* **Unkeyed / Sticky Partitioning:** Without a key, the producer batches records together and sends them to a partition before switching to another (Sticky Partitioning), saturating network buffers and spreading load evenly across brokers.

More partitions allow more concurrent producer threads/clients to write data without contending for broker resources or disk I/O.

---

### 3. Broker-Level Parallelism & Throughput

Partitions dictate hardware and network scaling across the Kafka cluster:

* **Disk I/O Distribution:** Each partition lives on disk as an append-only log of segment files. Distributing partitions across multiple disks and broker nodes prevents any single broker's disk controller or page cache from becoming a bottleneck.
* **Replica Parallelism:** Partition leaders handle read/write traffic, while follower replicas pull data in parallel. Spreading leaders across the cluster balances CPU and network interface card (NIC) utilization.

---

### Balancing Partition Counts

While more partitions unlock higher throughput, they introduce trade-offs:

| Factor | Impact of Higher Partition Count |
|---|---|
| **End-to-End Latency** | Improves throughput, but too many partitions can slightly increase batch wait times. |
| **Failover / Rebalance Time** | Higher partition counts increase recovery time if a broker crashes, as metadata sync and leader elections take longer. |
| **Open File Handles & Memory** | Each partition segment requires index files and OS file descriptors; thousands of partitions increase broker memory overhead. |

**Practical sizing guideline:** Determine target throughput ($T$) in MB/s. If a single consumer instance processes $C$ MB/s and a single producer produces $P$ MB/s, set partition count to $\max(T / C, T / P)$, leaving buffer headroom for future consumer scaling.

<div class="page-break"></div>

---

## K03 How do you choose a partition key and preserve ordering?

Kafka guarantees ordering **only within a single partition**, never globally across an entire topic. To preserve ordering where it matters while still scaling throughput, partition key selection is the critical design choice.

---

### 1. Choosing the Partition Key: Identify the Ordering Domain

A message key should represent the **smallest independent entity boundary** that requires strict sequence. 

Events belonging to different entities do not depend on each other and should run concurrently. Selecting too coarse a key causes processing bottlenecks, while selecting an overly fine or non-deterministic key breaks ordering.

| Use Case | Recommended Key | Anti-Pattern / Bad Choice | Reason |
|---|---|---|---|
| **E-Commerce Orders** | `order_id` | `customer_id` | A user might place multiple orders; serializing all user activity through one partition creates head-of-line blocking. An individual order's lifecycle (created $\rightarrow$ paid $\rightarrow$ shipped) only needs intra-order ordering. |
| **User Account Ledger / Balance** | `account_id` | `transaction_id` | Account balances depend on sequential debits/credits. Using `transaction_id` scatters balance events across partitions, causing race conditions during balance calculations. |
| **IoT / Fleet Telematics** | `device_id` / `vin` | `region_code` | Thousands of vehicles in one region would congest a single partition, while ordering is only meaningful per individual vehicle. |
| **Inventory State Machine** | `sku_id` | `warehouse_id` | Updates to the same stock unit must be serialized, while different SKUs can update in parallel. |

---

### 2. Guarding Against Key Skew (The "Hot Partition" Problem)

When certain keys generate vastly more traffic than others (e.g., a celebrity user, an enterprise tenant, or a viral product), all their events map to the same partition. This leads to:
* A single consumer thread getting overwhelmed while others sit idle.
* Disk imbalance across brokers.

#### Mitigation Patterns
* **Compound / Salted Keys:** If an entity requires ordering only within sub-categories, compound the key (e.g., `tenant_id + ":" + entity_type`).
* **Multi-Stage Processing:** Route high-volume events to a broad, round-robin topic first, then group by key downstream in memory (e.g., via a Kafka Streams shuffle or an actor/worker thread pool) only for state updates.

---

### 3. Preserving Ordering on the Producer Side

Using the right key is useless if producer-side network retries reorder the records.

#### Essential Producer Configurations (Kafka 3.0+)

```properties
# 1. Enable Idempotence (default since Kafka 3.0)
enable.idempotence=true

# 2. In-flight requests threshold
max.in.flight.requests.per.connection=5

# 3. Require acknowledgments from all in-sync replicas
acks=all

# 4. Unlimited or high retries
retries=2147483647
```

* **Why this works:** When `enable.idempotence=true`, the broker assigns a sequence number to each batch per producer ID (`PID`). Even if network timeouts cause retries and batches arrive out of order, the broker uses the sequence numbers to append records to the log in their original order, deduplicating any repeats.
* **Legacy gotcha:** If `enable.idempotence=false`, setting `max.in.flight.requests.per.connection > 1` can lead to message reordering if batch 0 fails transiently while batch 1 succeeds on its first attempt.

---

### 4. Preserving Ordering During Partition Rescaling

The default partitioner assigns partitions via hashing:

$$\text{partition} = \text{hash}(\text{key}) \pmod{\text{total\_partitions}}$$

If you increase the partition count of an existing topic (e.g., from 12 to 24), the modulus changes. Subsequent events for an existing key will hash to a **different partition**, causing two critical issues:
1. New events arrive at the new partition while older unconsumed events for the same key are still in the old partition.
2. Two separate consumers could process the same entity's events concurrently.

#### Safe Rescaling Strategies
* **Drain Before Writing:** Pause production, allow consumer groups to catch up to the topic log-end offset (`lag = 0`), increase partitions, and resume production.
* **Create a New Topic:** Spin up a new topic with the updated partition count. Dual-write or switch over once consumers finish processing the old topic's backlog.
* **Consistent Hashing Partitioner:** Implement a custom `Partitioner` utilizing a consistent hashing ring so adding partitions only shifts a fraction of keys, though complete order continuity still requires careful lag draining for affected keys.

---

### 5. Preserving Ordering on the Consumer Side

Parallelizing consumption within a single consumer application can inadvertently break ordering:

* **In-Memory Thread Offloading:** If a consumer thread reads a batch from Partition 0 and hands tasks off to an unkeyed `ExecutorService` / worker thread pool, workers can complete tasks out of sequence.
* **The Keyed Worker Pool Pattern:** If you must parallelize downstream of a partition, route records to worker threads based on `hash(key) % worker_pool_size` so all events for a given key stay pinned to a single worker execution queue.

<div class="page-break"></div>

---

## K04 What are offsets, consumer positions, and committed offsets?

In Apache Kafka, reading messages relies on tracking pointers along a partition’s immutable, append-only log. Three distinct pointer concepts govern where data sits, where a consumer is actively reading, and what has been safely acknowledged:

```
Partition Log:
 [0]   [1]   [2]   [3]   [4]   [5]   [6]   [7]   [8]   [9]  (Log End: 10)
                 ▲                 ▲                 ▲
                 │                 │                 │
          Committed Offset    Position/Fetch      Log-End Offset
          (Saved in Kafka)    (Client In-Memory)  (High Watermark)
```

---

### 1. Offsets (Log Offsets)

An **offset** is a sequential 64-bit integer (`long`) assigned to every record written to a partition.

* **Immutable & Monotonic:** Each record in a partition receives a strictly increasing identifier ($0, 1, 2, \dots, N$).
* **Partition-Scoped:** Offsets are unique only within their specific partition. Record offset 42 in Partition 0 has no relation to offset 42 in Partition 1.
* **Log-End Offset (LEO):** The offset of the next record that will be appended to the partition.
* **High Watermark (HW):** The offset of the latest record that has been successfully replicated to all in-sync replicas (`ISRs`). Consumers can only read messages up to the High Watermark to prevent reading uncommitted data that might disappear during a leader election.

---

### 2. Consumer Position (Current Fetch Offset)

The **position** (`consumer.position(TopicPartition)`) is an **in-memory pointer** managed by the consumer client instance.

* **Represents:** The offset of the **next record** the consumer will request from the broker on its next call to `poll()`.
* **Dynamic Lifecycle:**
  1. The consumer calls `poll()`, receiving records with offsets $3, 4,$ and $5$.
  2. The client library updates its internal position for that partition to $6$.
  3. If records $3, 4, 5$ are currently processing in consumer memory, the position is already $6$, even though the processing is not yet marked complete or committed.
* **Scope:** Ephemeral and local to the client process. If the application crashes, uncommitted in-memory position state is lost.

---

### 3. Committed Offset

The **committed offset** is the durable checkpoint saved back to the broker (in the internal `__consumer_offsets` topic) by a consumer group.

* **Represents:** The offset of the **next record the consumer group expects to read upon restart or rebalance**.
  > If a consumer processes records up to offset $4$ and commits, it commits offset **$5$** ($N + 1$).
* **Rebalance Anchor:** When a consumer crashes, restarts, or a rebalance occurs (e.g., adding/removing consumers), the newly assigned consumer retrieves the committed offset via the broker to resume reading where the group left off.
* **Retention:** Offsets stored in `__consumer_offsets` are subject to group metadata retention (default: `offsets.retention.minutes = 10080`, or 7 days after all group members go offline).

---

### Comparison of Key Attributes

| Attribute | Log Offset | Consumer Position | Committed Offset |
|---|---|---|---|
| **Where it lives** | Broker log segments on disk | Consumer client RAM | Broker (`__consumer_offsets`) |
| **Who manages it** | Broker partition leader | Kafka Consumer client thread | Consumer client & Group Coordinator |
| **Durability** | Persistent (follows topic retention) | Transient (cleared on crash/restart) | Durable (survives restarts/rebalances) |
| **Significance** | Identifies a record within a partition | Next record to fetch right now | Checkpoint to resume from after a failure |

---

### How Gaps Between Position and Committed Offset Cause Issues

The difference between a consumer’s **committed offset** and the partition's **Log-End Offset** determines **Consumer Lag**:

$$\text{Consumer Lag} = \text{Log-End Offset} - \text{Committed Offset}$$

How you align position updates with offset commits dictates your delivery semantics:

#### 1. At-Most-Once Delivery (Risk of Data Loss)
* **Flow:** Consumer fetches records $\rightarrow$ commits offset $N+1$ **before** business processing completes $\rightarrow$ executes processing.
* **Crash Scenario:** If the worker crashes mid-processing, the replacement consumer reads from $N+1$. Records up to $N$ are skipped and permanently lost.

#### 2. At-Least-Once Delivery (Standard Pattern, Duplicate Risk)
* **Flow:** Consumer fetches records $\rightarrow$ completes business processing/database write $\rightarrow$ commits offset $N+1$.
* **Crash Scenario:** If the worker crashes before the commit reaches `__consumer_offsets`, the replacement consumer re-fetches records starting from the last committed offset, reprocessing already-handled records. Downstream consumers require **idempotent handling** to prevent side effects.

<div class="page-break"></div>

---

## K05 How do consumer groups provide load balancing and fan-out?

Kafka unifies two traditional messaging models—**queuing** (load balancing) and **publish-subscribe** (fan-out)—into a single architecture using the abstraction of **consumer groups** identified by `group.id`.

Whether messages are distributed across workers or broadcast to multiple services depends entirely on how consumer instances declare their `group.id`.

---

### 1. Load Balancing (Queueing Pattern)

When multiple consumer instances share the **same `group.id`**, they form a cooperative pool. Kafka balances the topic’s partitions evenly across the active members of that group.

```
Topic: Payments (4 Partitions)
[ P0 ] ─────────────► [ Consumer 1 (group.id: "payment-workers") ]
[ P1 ] ─────────────► [ Consumer 1 (group.id: "payment-workers") ]
[ P2 ] ─────────────► [ Consumer 2 (group.id: "payment-workers") ]
[ P3 ] ─────────────► [ Consumer 3 (group.id: "payment-workers") ]
```

#### How It Works
* **1-to-1 Partition Ownership:** Each partition in the topic is assigned to exactly one consumer instance within the group at any given time.
* **Horizontal Scaling:** As ingress traffic surges, you can scale consumer instances up to the total number of partitions ($N_{\text{consumers}} \le N_{\text{partitions}}$). Work is automatically rebalanced across the pool.
* **Failure Handling:** If `Consumer 2` fails, the **Group Coordinator** triggers a rebalance and reallocates `P2` to an active consumer (e.g., `Consumer 1` or `Consumer 3`), preserving throughput without losing message sequence.

---

### 2. Fan-Out (Publish-Subscribe Pattern)

When distinct applications subscribe to the same topic using **different `group.id` strings**, Kafka performs a fan-out. Every consumer group operates as an isolated entity with its own independent committed offsets.

```
Topic: Payments (2 Partitions)
             ┌───────────────────────────────┐
             │                               │
             ▼                               ▼
Group: "fraud-detection"            Group: "analytics-pipeline"
 [ P0 ] ──► [ Fraud Consumer A ]     [ P0 ] ──► [ Analytics Consumer A ]
 [ P1 ] ──► [ Fraud Consumer B ]     [ P1 ] ──► [ Analytics Consumer B ]
```

#### How It Works
* **Independent Offsets:** Group A commits offsets to `__consumer_offsets` independently of Group B.
* **Heterogeneous Processing Speeds:** If the `analytics-pipeline` runs slow batch transformations and accumulates lag, it has zero performance or offset impact on the real-time `fraud-detection` service.
* **Zero Message Duplication in Storage:** Kafka stores the partition log once on disk; it does not duplicate messages across brokers for each subscribed group. Consumers pull data via their own read cursors.

---

### 3. Combining Both: Scaled Fan-Out

In production microservice architectures, systems usually combine both patterns simultaneously:

```
                            ┌──► [ Consumer 1 ] ── (Group: "order-fulfillment")
                            │    [ Consumer 2 ]
[ Orders Topic ] ───────────┼──► [ Consumer 1 ] ── (Group: "invoice-generator")
 (6 Partitions)             │    [ Consumer 2 ]
                            │    [ Consumer 3 ]
                            └──► [ Consumer 1 ] ── (Group: "audit-logger")
```

* **Between groups (Across services):** **Fan-out**. Every downstream microservice receives a complete copy of all events in the topic.
* **Within a group (Inside a service):** **Load balancing**. Each service scales horizontally using an internal pool of workers to divide and process partitions concurrently.

---

### Summary Comparison

| Pattern | Configuration | Scaling Behavior | State Isolation |
|---|---|---|---|
| **Load Balancing** (Queue) | Multiple consumers share **the same** `group.id` | Each consumer handles a subset of partitions; max instances = partition count. | Shared committed offset state across all group members. |
| **Fan-Out** (Pub/Sub) | Each consumer or group uses **a unique** `group.id` | Every group reads the full stream from offset $0$ or latest log-end. | Fully independent offsets and read positions per group. |

<div class="page-break"></div>

---

## K06 What causes rebalancing and how can you reduce disruption?

In Apache Kafka, a **rebalance** occurs when the **Group Coordinator** reassigns topic partitions among the members of a consumer group. While rebalancing is essential for fault tolerance and dynamic scaling, unmanaged rebalances cause processing freezes, duplicate message consumption, and sudden lag spikes.

---

### 1. Root Causes of Rebalancing

Rebalances are triggered by changes in consumer group membership, topic metadata, or health check failures:

* **Consumer Leaves or Crashes:** An application process shuts down, restarts, or crashes unexpectedly.
* **Consumer Added:** Autoscaling or manual deployments add new consumer instances to increase throughput.
* **Topic or Partition Changes:** New partitions are added to an existing subscribed topic, or a newly created topic matches a consumer's wildcard topic pattern (`regex`).
* **Heartbeat Timeout (`session.timeout.ms` exceeded):** The consumer sends periodic background heartbeats to the Group Coordinator. If the coordinator receives no heartbeats within this window (e.g., due to long JVM Stop-the-World GC pauses, severe network partitions, or an OS freeze), it assumes the consumer is dead.
* **Processing Timeout (`max.poll.interval.ms` exceeded):** The consumer calls `poll()`, fetches a batch, and starts processing. If the business logic or database write takes longer than `max.poll.interval.ms` before the consumer invokes `poll()` again, the client intentionally drops out of the group to allow another worker to take over.

---

### 2. Strategies to Reduce Rebalance Disruption

#### A. Switch to Cooperative Sticky Rebalancing
Older Kafka versions relied on the **Eager Rebalance Protocol** (`RangeAssignor`, `RoundRobinAssignor`). Under Eager rebalancing, **every single consumer revokes all of its assigned partitions** before reassignment begins. Processing halts entirely across the whole group ("Stop-the-World" phase).

In contrast, the **Cooperative Sticky Protocol** rebalances incrementally:
* Consumers continue processing unaffected partitions without pause.
* Only the specific partitions migrating between workers are revoked and reassigned across two lightweight rounds.

To enable Cooperative Sticky Assignor in your consumer configuration:
```properties
partition.assignment.strategy=org.apache.kafka.clients.consumer.CooperativeStickyAssignor
```

---

#### B. Eliminate Processing Timeouts (`max.poll.interval.ms`)
Exceeding `max.poll.interval.ms` is the most common reason for recurring, cyclical rebalances (a consumer takes too long $\rightarrow$ drops $\rightarrow$ triggers rebalance $\rightarrow$ picks up messages again $\rightarrow$ times out again).

1. **Tune Batch Sizing:** Lower `max.poll.records` so each poll cycle fetches an amount of work that your downstream service or database can reliably finish well within `max.poll.interval.ms`:
   ```properties
   # Default is 500 records; lower it if individual records require slow DB queries or network calls
   max.poll.records=50
   max.poll.interval.ms=300000  # 5 minutes
   ```
2. **Decouple Fetching from Processing:** Do not run heavy I/O or multi-second external HTTP requests directly on the consumer `poll()` thread. Hand records off to an internal worker thread pool (maintaining key ordering via hashing) while the main thread keeps looping through `poll()`.

---

#### C. Prevent False Dead-Consumer Detections (Heartbeat & GC Tuning)
If long Garbage Collection pauses freeze the consumer process, heartbeats fail and the broker evicts the consumer.

```properties
# Timeout threshold to detect a dead consumer
session.timeout.ms=45000     # 45 seconds (Kafka 3.0+ default is 45s)

# Frequency of heartbeat signals (must be ~1/3 of session.timeout.ms)
heartbeat.interval.ms=15000  # 15 seconds
```

* Ensure `heartbeat.interval.ms` $\le \frac{1}{3} \times \text{session.timeout.ms}$.
* Monitor JVM GC pause metrics (specifically G1GC or ZGC pause times). Avoid sizing heaps such that major GC pauses exceed `session.timeout.ms`.

---

#### D. Enable Static Group Membership (Eliminate Rolling Restart Storms)
During rolling deployments, standard consumers dynamically generate a new ephemeral `member.id` each time they restart. This causes two rebalances per container/pod restart (one when leaving, one when returning).

**Static Membership** assigns a durable identifier to each consumer instance using `group.instance.id`:
```properties
group.instance.id=order-service-worker-pod-1
session.timeout.ms=60000
```
* **Behavior:** When the pod restarts, the coordinator does not trigger an immediate rebalance. It preserves the partition assignment and waits up to `session.timeout.ms` for that exact instance ID to reconnect.
* **Result:** A rolling deployment completes with **zero rebalances**, provided the instance restarts before `session.timeout.ms` expires.

---

### Rebalance Protocol Comparison

| Metric / Feature | Eager Rebalance | Cooperative Sticky Rebalance | Static Membership |
|---|---|---|---|
| **Group Availability** | Completely halted during rebalance | High (only moving partitions pause) | Uninterrupted during restarts |
| **Partition Revocation** | Revokes 100% of partitions | Revokes only migrating partitions | None (held during timeout window) |
| **Typical Downtime** | Seconds to minutes | Tens of milliseconds | Near zero for restarts |
| **Recommended Assignor** | None (Deprecated pattern) | `CooperativeStickyAssignor` | Any Cooperative Assignor |

<div class="page-break"></div>

---

## K07 When should a consumer commit offsets?

A consumer should commit an offset **only when the business processing for that offset (and all preceding offsets in that partition) has reached an acceptable persistence state**, according to your application's delivery guarantee requirements.

Because committing marks the starting point for recovery after a crash or rebalance, the exact timing of the commit dictates whether you risk data loss, duplicate processing, or head-of-line blocking.

---

### 1. By Delivery Guarantee

| Guarantee | When to Commit | Failure Trade-Off | When to Choose |
|---|---|---|---|
| **At-Least-Once** *(Default & Standard)* | **After** the message has been fully processed and downstream side effects (DB writes, RPCs) succeed. | If the consumer crashes before committing, records are reprocessed (duplicates). | Standard microservices, event-driven pipelines where downstream systems are **idempotent**. |
| **At-Most-Once** | **Before** business processing begins (immediately after `poll()` returns records). | If the worker crashes mid-processing, unhandled records are skipped permanently. | High-frequency telemetry/metrics where dropping occasional records is preferable to processing stale ones or delaying traffic. |
| **Effectively Exactly-Once (Transactional)** | Inside a **two-phase commit** or distributed transaction coordinated with downstream sinks. | Higher latency and broker overhead (`transactional.id` required). | Financial ledgers, balance transfers, or Kafka-to-Kafka streams (`processing.guarantee=exactly_once_v2`). |

---

### 2. Implementation Strategies: When in the Loop to Commit

#### A. Batch Processing (At End of Poll Loop)
Commit once the entire batch returned by `poll()` has been handled:

```java
while (running) {
    ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));
    for (ConsumerRecord<String, String> record : records) {
        processBusinessLogic(record);
    }
    // Commit all processed records up to the end of the batch
    consumer.commitSync(); 
}
```
* **When to use:** Moderate throughput with fast, uniform processing per record.
* **Failure window:** If processing fails at record 450 out of 500, records 0–449 will be reprocessed upon restart.

---

#### B. Synchronous vs. Asynchronous Strategy (Commit Pipelining)
Calling `commitSync()` on every iteration blocks the main polling thread, adding network round-trip latency to the Group Coordinator. A common production pattern combines asynchronous commits during normal execution with a synchronous flush on shutdown:

```java
try {
    while (running) {
        ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));
        for (ConsumerRecord<String, String> record : records) {
            processBusinessLogic(record);
        }
        // Non-blocking commit for current loop
        consumer.commitAsync();
    }
} catch (WakeupException e) {
    // Ignore if closing
} finally {
    try {
        // Guarantee the final state is durably written before consumer leaves group
        consumer.commitSync();
    } finally {
        consumer.close();
    }
}
```
* **Why this works:** If an intermediate `commitAsync()` fails, a subsequent asynchronous commit with a higher offset will supersede it. The final `commitSync()` in the `finally` block ensures no in-flight state is lost when the consumer exits.

---

#### C. Fine-Grained / Per-Record Checkpointing
For long-running tasks (e.g., executing a multi-second external API call per message):

* Commit periodically using manual partition-offset maps (`consumer.commitSync(Collections.singletonMap(partition, new OffsetAndMetadata(offset + 1)))`).
* Committing after every single record minimizes duplicate processing during a failure, but introduces substantial latency overhead due to repeated broker round trips. Balance this by committing every $N$ records or on a scheduled time interval.

---

#### D. During Partition Revocation (Rebalance Hook)
When using the Cooperative Sticky protocol or handling rebalances, you must commit in-flight progress inside a `ConsumerRebalanceListener`:

```java
consumer.subscribe(Collections.singletonList("orders"), new ConsumerRebalanceListener() {
    @Override
    public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
        // Commit offsets for partitions being taken away BEFORE rebalance finalizes
        consumer.commitSync(currentOffsets);
    }

    @Override
    public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
        // Read initial state / initialize local caches if needed
    }
});
```
* **Why:** If the coordinator revokes a partition and hands it to another instance, any uncommitted work causes the new owner to reprocess messages.

---

### Summary Checklist: When to Commit

1. **Never commit during concurrent thread execution** unless the worker thread pool guarantees that no earlier offset is still pending or failed (avoid "offset gaps").
2. **Never rely on `enable.auto.commit=true`** for critical business data; it commits automatically based on clock intervals (`auto.commit.interval.ms`), regardless of whether processing succeeded or crashed.
3. **Always commit $N + 1$:** The committed offset must be the offset of the *next* record to consume, not the last record processed.
4. **Always flush via `commitSync()`** inside a shutdown hook / `finally` block before calling `consumer.close()`.

<div class="page-break"></div>

---

## K08 How do you diagnose consumer lag?

Diagnosing Kafka consumer lag requires isolating whether the bottleneck is on the broker/topic configuration, the ingestion pipeline (producer burst), the consumer instance itself, or downstream sinks (database/API latency).

---

### 1. Inspect Lag Metrics via CLI

Run `kafka-consumer-groups.sh` to obtain an immediate, partition-by-partition snapshot:

```bash
kafka-consumer-groups.sh --bootstrap-server <broker-host>:9092 \
  --describe --group <group-name>
```

#### Key Output Columns to Evaluate:
* **`CURRENT-OFFSET`:** The latest offset committed by this consumer instance.
* **`LOG-END-OFFSET`:** The highest offset written to that partition by producers.
* **`LAG`:** `LOG-END-OFFSET - CURRENT-OFFSET`.
* **`CONSUMER-ID` / `HOST`:** The specific consumer thread or container handling that partition.

#### What the Output Signals:
* **All partitions lagging equally:** Consumer group processing rate is globally insufficient for topic ingress, or a shared downstream dependency (e.g., database) is throttled.
* **A single partition lagging (`Hot Partition`):** Severe key skew (e.g., disproportionate messages sharing the same key), or the consumer handling that partition is frozen/stuck.
* **`CONSUMER-ID` is `-` with lag increasing:** The consumer assigned to this partition died or dropped out, and the group has not rebalanced or partitions were orphaned.

---

### 2. Isolate the Root Cause

Work through the diagnostic matrix below to pinpoint why the lag is growing:

| Observation / Metric | Likely Cause | Diagnostic Check |
|---|---|---|
| **High consumer CPU / memory** | Heavy deserialization, unoptimized business logic, or Stop-the-World GC. | Inspect JVM metrics (`jvm.gc.pause`, thread dumps) and CPU utilization. |
| **Low consumer CPU, steady lag growth** | Downstream I/O blocking (slow SQL queries, unbatched API calls). | Check DB connection pool saturation and write latency metrics. |
| **Periodic sharp spikes in lag** | Producer batch job or upstream cron flush. | Check producer rate (`MessagesInPerSec` on broker) vs. consumer rate. |
| **Frequent rebalances / lag resets** | Consumers exceeding `max.poll.interval.ms` or failing heartbeats. | Check consumer logs for `CommitFailedException` or `Revoking assigned partitions`. |
| **Idle consumers in the group** | More consumer instances than partitions ($N_{\text{consumers}} > N_{\text{partitions}}$). | Compare topic partition count with consumer thread count. |

---

### 3. Key JMX Metrics to Monitor

Instead of relying solely on point-in-time CLI checks, track these time-series metrics:

#### Consumer Metrics
* **`records-lag-max`:** Maximum lag observed across all partitions assigned to the consumer instance.
* **`records-consumed-rate`:** Total records consumed per second. If this drops to zero while lag rises, the thread is blocked or deadlocked.
* **`poll-idle-ratio-avg`:** Fraction of time the consumer spends waiting in `poll()`. A ratio near `0.0` means the consumer thread is 100% saturated with processing.
* **`time-between-poll-avg` / `time-between-poll-max`:** If this approaches `max.poll.interval.ms`, the consumer is at risk of being evicted from the group.

#### External / Dedicated Tools
* **Burrow (LinkedIn):** Monitors lag from the cluster perspective without actively polling consumers, classifying lag as either `OK`, `WARNING` (lag increasing), or `ERROR` (consumer stopped moving).
* **Kafka Exporter + Prometheus / Grafana:** Scrapes `kafka_consumergroup_lag` for dashboarding and alerting.

---

### 4. Step-by-Step Remediation Playbook

1. **If processing is slow due to I/O:**
   * Batch downstream database writes (e.g., JDBC batch inserts rather than single-record inserts).
   * Offload slow non-dependent operations to an internal keyed worker pool while keeping `poll()` responsive.
2. **If processing exceeds poll intervals:**
   * Decrease `max.poll.records` (e.g., from default 500 down to 50–100) to ensure the batch completes well before `max.poll.interval.ms`.
3. **If consumers are saturated and CPU-bound:**
   * Scale up consumers within the group. If $N_{\text{consumers}} = N_{\text{partitions}}$, increase topic partitions first, then spin up additional consumer pods.
4. **If key skew is present:**
   * Salt keys upstream or redesign the partitioning key to balance partition message distribution evenly.