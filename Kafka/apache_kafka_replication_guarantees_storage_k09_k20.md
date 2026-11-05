# Apache Kafka Deep-Dive: Replication, Semantics & Storage (K09–K20)

<div class="toc">
  <div class="toc-title">Table of Contents</div>
  <ul>
    <li><a href="#k09-how-do-leaders-followers-and-replication-work">K09 How do leaders, followers, and replication work?</a></li>
    <li><a href="#k10-what-is-the-isr-and-why-does-it-matter">K10 What is the ISR and why does it matter?</a></li>
    <li><a href="#k11-what-do-acks0-acks1-and-acksall-guarantee">K11 What do acks=0, acks=1, and acks=all guarantee?</a></li>
    <li><a href="#k12-what-happens-during-leader-failure-and-how-can-data-be-lost">K12 What happens during leader failure and how can data be lost?</a></li>
    <li><a href="#k13-what-are-at-most-once-at-least-once-and-exactly-once-semantics">K13 What are at-most-once, at-least-once, and exactly-once semantics?</a></li>
    <li><a href="#k14-how-does-an-idempotent-producer-prevent-duplicates">K14 How does an idempotent producer prevent duplicates?</a></li>
    <li><a href="#k15-how-do-kafka-transactions-support-exactly-once-processing">K15 How do Kafka transactions support exactly-once processing?</a></li>
    <li><a href="#k16-how-would-you-build-a-reliable-kafka-to-database-workflow">K16 How would you build a reliable Kafka-to-database workflow?</a></li>
    <li><a href="#k17-why-is-kafka-fast-and-what-does-zero-copy-mean">K17 Why is Kafka fast and what does zero-copy mean?</a></li>
    <li><a href="#k18-how-do-batching-and-compression-affect-performance">K18 How do batching and compression affect performance?</a></li>
    <li><a href="#k19-how-do-retention-and-log-compaction-differ">K19 How do retention and log compaction differ?</a></li>
    <li><a href="#k20-how-do-kraft-and-cluster-scaling-change-system-design">K20 How do KRaft and cluster scaling change system design?</a></li>
  </ul>
</div>

<div class="page-break"></div>

## K09 How do leaders, followers, and replication work?

In Apache Kafka, high availability and fault tolerance are achieved by replicating each partition across multiple brokers. A partition is not stored on a single machine; instead, it is duplicated according to the topic's **replication factor** ($N$), where one replica acts as the **Leader** and the remaining $N-1$ replicas act as **Followers**.

---

### 1. The Core Roles: Leader vs. Follower

| Dimension | Leader Replica | Follower Replica |
|---|---|---|
| **Primary Responsibility** | Coordinates all client traffic (reads/writes) and tracks replica progress. | Replicates data from the leader to maintain parity; acts as a passive standby. |
| **Write Handling** | Receives all produce requests, appends records locally, and manages offset watermarks. | Does not accept writes from producers. |
| **Read Handling** | Serves all consumer fetch requests by default. | Can serve consumer reads **only** if Rack Awareness / Fetch from Closest Replica (KIP-392) is explicitly configured. |
| **Failure Mode** | Triggers leader election via KRaft/Controller when it fails or falls out of sync. | Evicted from the ISR if it lags too far behind; rejoins automatically once caught up. |

---

### 2. The Replication Mechanism Under the Hood

Replication in Kafka is **pull-based**, not push-based. The follower behaves like an internal consumer pulling from the leader's log:

```
[Producer] 
    │ (1) Produce Record
    ▼
┌───────────────────────────────┐
│     Broker 101 (Leader)       │
│  Log: [0][1][2][3][4] (LEO=5) │
│  HW:  [2]                     │
└───────────────┬───────────────┘
                │
                │ (2) Fetch Request (fetch_offset=4)
                ▼
┌───────────────────────────────┐
│     Broker 102 (Follower)     │
│  Log: [0][1][2][3]    (LEO=4) │
└───────────────────────────────┘
```

1. **Produce Request:** The producer writes a batch to the partition leader. The leader appends it to its local log and updates its **Log-End Offset (LEO)**.
2. **Follower Fetch Request:** Followers continuously send internal `FetchRequest` calls to the leader specifying the next offset they need (`fetch_offset`).
3. **Log Append & Acknowledgment:** The leader sends the data; the follower appends the records to its local disk.
4. **Advancing the High Watermark:** On the follower's subsequent fetch request, it reports its updated LEO to the leader. Once all required replicas report holding a given offset, the leader advances its **High Watermark (HW)** and acknowledges the producer (if `acks=all`).

---

### 3. Log-End Offset (LEO) vs. High Watermark (HW)

Two internal markers govern replication and message visibility:

* **Log-End Offset (LEO):** The offset of the next record to be written to a replica's log. Every replica (leader and followers) maintains its own local LEO.
* **High Watermark (HW):** The highest offset that has been replicated to all members of the **In-Sync Replicas (ISR)** set. 
  * Records strictly below the HW are deemed committed and durable.
  * Consumers can **only read up to the HW**. This prevents consumers from seeing uncommitted records that could vanish if the leader crashes before replication finishes.

---

### 4. The In-Sync Replicas (ISR) Set

The leader maintains a dynamic pool of replicas that are actively keeping up with the log, called the **ISR (In-Sync Replicas)**:

* **In-Sync Criteria:** A follower stays in the ISR as long as it fetches from the leader within the configured threshold:
  ```properties
  replica.lag.time.max.ms=30000  # Default: 30 seconds
  ```
* **Eviction from ISR:** If a follower experiences a GC pause, disk bottleneck, network split, or crash and fails to send a fetch request within `replica.lag.time.max.ms`, the leader drops it from the ISR.
* **Rejoining the ISR:** Once the follower recovers, it truncates any uncommitted records beyond the last known leader epoch/watermark, catches up to the current leader's LEO, and the leader admits it back into the ISR.

---

### 5. Leader Failure & Election

If the partition leader crashes or becomes unresponsive:

1. **Failure Detection:** The KRaft active controller (or ZooKeeper in older clusters) detects the broker failure via heartbeat timeout.
2. **Leader Election:** The controller elects a new leader:
   * **Clean Leader Election (Default):** The controller selects a member from the existing **ISR** list. Because all ISR members hold all committed data (up to the HW), zero data loss occurs.
   * **Unclean Leader Election (`unclean.leader.election.enable=true`):** If all ISR members are dead, Kafka allows an out-of-sync replica (non-ISR) to become leader. This prioritizes availability over consistency, but sacrifices any un-replicated records, causing data loss and log divergence.

---

### 6. The Epoch Mechanism (`LeaderEpoch`)

In early Kafka versions, replicas used only the High Watermark to reconcile logs after a failure, which could lead to silent data loss or divergent logs during rapid power outages.

Modern Kafka uses the **Leader Epoch** (`leader-epoch-checkpoint`):
* An epoch is an integer incremented every time a new leader takes over.
* It pairs with the starting offset of that leader's reign: `(Epoch, StartOffset)`.
* When a recovering follower reconnects, it queries the leader's epoch vector to find the exact intersection point where logs diverged, preventing truncation of valid committed data and eliminating orphan records.

<div class="page-break"></div>

## K10 What is the ISR and why does it matter?

The **In-Sync Replicas (ISR)** is the dynamic subset of partition replicas that are fully caught up with the partition leader's log and actively communicating with it. 

While a partition may have a replication factor of $N$ (e.g., 3 brokers assigned to hold copies), not all replicas are guaranteed to be healthy or up to date at any given moment. The ISR tracks which specific replicas are safe to rely on for data durability and leader failover.

---

### 1. Criteria for Being in the ISR

The partition leader constantly monitors the health and progress of its follower replicas. A follower remains in the ISR if it meets a single primary condition:

* **Time-Based Liveness (`replica.lag.time.max.ms`):** The follower must issue fetch requests to the leader within this threshold (default: `30000` ms, or 30 seconds). 
* **Progress Tracking:** The follower does not have to match the leader’s log-end offset (`LEO`) at every single millisecond. However, it must continuously send fetch requests that actively consume new data within `replica.lag.time.max.ms`.

If a follower crashes, suffers network partitioning, or experiences a long Stop-the-World garbage collection pause that prevents it from fetching within that window, the leader detects the delay and **drops the follower from the ISR**. Once the follower recovers and catches up to the leader's log, it is automatically readmitted to the ISR.

---

### 2. Why the ISR Matters

#### A. Enforces the Durability Contract (`acks=all`)
When a producer writes with `acks=all` (or `acks=-1`), the leader does not acknowledge the write as successful until the message has been written to **all current members of the ISR**:
* If `Replication Factor = 3` and all 3 replicas are in the ISR, all 3 must persist the record before an acknowledgment is returned.
* If 1 replica crashes and drops out, the ISR shrinks to 2. The write will succeed as soon as those 2 ISR members acknowledge it.

#### B. Determines the High Watermark (HW)
The **High Watermark** represents the highest offset replicated to every member of the ISR. 
* Consumers can **only read up to the High Watermark**, never past it.
* This rule protects consumer applications from reading "dirty" records that could disappear if the leader crashes before replication finishes.

#### C. Provides the Candidate Pool for Leader Election
If the partition leader fails, the cluster controller selects a new leader. 
* Under standard operation (**Clean Leader Election**), the new leader **must** be chosen from the ISR set.
* Because every broker in the ISR is guaranteed to hold all records up to the High Watermark, a clean election guarantees **zero data loss**.

---

### 3. Durability Guarantees: ISR vs. `min.insync.replicas`

The ISR size changes dynamically as brokers fail or recover. To prevent a scenario where multiple broker failures shrink the ISR down to just the leader (effectively reducing your cluster to a single point of failure without errors), Kafka provides the broker/topic configuration:

```properties
min.insync.replicas=2
```

How `min.insync.replicas` and `acks=all` interact:

| Metric State | Behavior on Produce (`acks=all`) | Durability Status |
|---|---|---|
| **$\text{ISR Size} \ge \text{min.insync.replicas}$** | The write succeeds once all current ISR members append the record. | Guaranteed durable across multiple nodes. |
| **$\text{ISR Size} < \text{min.insync.replicas}$** | The leader rejects the write and throws `NotEnoughReplicasException` (or `NotEnoughReplicasAfterAppendException`). | Protects data integrity by refusing writes when redundancy cannot be guaranteed. |

> **Production Standard:** For mission-critical topics, set `replication.factor=3`, `min.insync.replicas=2`, and produce with `acks=all`. This setup allows any single broker to fail without interrupting reads or writes while guaranteeing no committed message is lost.

---

### 4. What Happens When All ISR Members Fail?

If all replicas in the ISR crash simultaneously, the partition becomes unavailable. The cluster's recovery behavior depends on `unclean.leader.election.enable`:

* **`unclean.leader.election.enable=false` (Default):** The partition remains offline until one of the previous ISR members boots back up. **Consistency is favored over availability**; no data loss occurs.
* **`unclean.leader.election.enable=true`:** Kafka allows an out-of-sync follower (outside the ISR) to become leader. **Availability is favored over consistency**; the cluster resumes accepting writes, but any records not replicated to that follower before the crash are permanently lost, causing log divergence.

<div class="page-break"></div>

## K11 What do acks=0, acks=1, and acks=all guarantee?

The producer configuration `acks` controls the durability contract between the producer and the Kafka cluster. It defines how many broker replicas must acknowledge receiving a record before the producer considers the write successful and moves on to the next request.

---

### 1. `acks=0` (Fire and Forget)

The producer sends the record over the network socket buffer and immediately treats it as committed. It does not wait for any response or acknowledgment from the broker.

* **Durability Guarantee:** None. 
* **Data Loss Risk:** **Very High.** Messages are lost silently if:
  * The leader broker is offline or crashes before receiving the network packet.
  * The record violates broker limits (e.g., exceeds `max.message.bytes`).
  * An authentication, authorization, or corrupted payload error occurs.
* **Latency & Throughput:** Lowest latency, highest raw throughput (no network round-trip time for ACK packets).
* **Retries:** The `retries` configuration has no effect because the client never receives an error response to trigger a retry.
* **Common Use Cases:** Non-critical, high-volume telemetry, metrics collection, or clickstream tracking where throughput outweighs data loss.

---

### 2. `acks=1` (Leader Acknowledgment Only)

The leader broker writes the record to its local log and immediately returns a success response to the producer, without waiting for follower replicas to fetch and replicate the data.

* **Durability Guarantee:** Guaranteed written to the partition leader's local disk log.
* **Data Loss Risk:** **Moderate.** 
  * If the leader acknowledges the record and crashes *before* follower replicas can fetch it, and an unclean leader election takes place (or an un-replicated follower becomes leader), the message is permanently lost.
* **Latency & Throughput:** Moderate latency (one network round-trip between producer and leader), good throughput.
* **Retries:** Retries function normally if the leader fails to receive or write the record initially.
* **Historical Context:** `acks=1` was the default producer setting in Apache Kafka prior to version 3.0.

---

### 3. `acks=all` or `acks=-1` (Full In-Sync Replica Quorum)

The partition leader writes the record to its local log and waits until **all current members of the In-Sync Replicas (ISR)** set have fetched and committed the record before sending the success acknowledgment back to the producer.

* **Durability Guarantee:** Strongest durability available in Kafka. Committed records survive the failure of the leader and any number of followers, provided at least one in-sync replica remains operational.
* **Latency & Throughput:** Highest latency (requires follower replication round-trips before ACK), slightly lower throughput compared to `acks=0` or `acks=1`.
* **The `min.insync.replicas` Dependency:** `acks=all` only guarantees durability across multiple brokers if paired with `min.insync.replicas`:
  * If `min.insync.replicas=1` and all followers fall out of the ISR, `acks=all` degrades into `acks=1` (only the leader acknowledges).
  * With `replication.factor=3`, `min.insync.replicas=2`, and `acks=all`, the write is guaranteed to reside on at least two independent brokers before the producer gets a success response. If fewer than 2 replicas are in the ISR, the leader rejects the write with `NotEnoughReplicasException`.
* **Default Setting:** `acks=all` has been the default setting in Kafka since version 3.0.

---

### Side-by-Side Comparison

| Setting | When ACK is Sent | Durability | Data Loss Risk | Typical Throughput |
|---|---|---|---|---|
| **`acks=0`** | Immediately after packet leaves client socket | None | Very High | Maximum |
| **`acks=1`** | After leader appends to local log | Leader-only | Moderate (crash window before replication) | High |
| **`acks=all` (`-1`)** | After leader and all ISR members write to log | Leader + ISR | Minimal to Zero (when `min.insync.replicas >= 2`) | Moderate / Balanced |

<div class="page-break"></div>

## K12 What happens during leader failure and how can data be lost?

When a partition leader broker fails or disconnects, Kafka executes a leader election to maintain partition availability. How smoothly this transition occurs—and whether data is lost—depends on cluster configurations, producer acknowledgment contracts, and replica synchronization states.

---

### 1. Step-by-Step: What Happens During Leader Failure

```
┌─────────────────┐      Heartbeat Fails      ┌──────────────────────┐
│  Broker 101     │ ────────────────────────► │ KRaft Controller /   │
│  (Dead Leader)  │                           │ Metadata Quorum      │
└─────────────────┘                           └──────────┬───────────┘
                                                         │
                                    Elects New Leader    │ Updates Cluster
                                    from ISR Set         │ Metadata
                                                         ▼
                                              ┌──────────────────────┐
                                              │     Broker 102       │
                                              │     (New Leader)     │
                                              └──────────────────────┘
                                                         │
                                     Metadata Broadcast  │
                                                         ▼
                                              [Producers & Consumers]
                                              Reconnect to Broker 102
```

1. **Failure Detection:** The KRaft active controller (or ZooKeeper in older clusters) detects that the leader broker is unresponsive due to missed heartbeats or broken TCP connections.
2. **Leader Election:** 
   * The controller reads the partition's metadata and checks the **In-Sync Replicas (ISR)** list.
   * By default (**Clean Leader Election**), it selects an active broker from the ISR to become the new leader.
3. **Leader Epoch Bump:** The new leader increments the **Leader Epoch** (e.g., from Epoch $N$ to $N+1$). This creates a definitive version boundary in the partition logs to handle log reconciliation cleanly.
4. **Metadata Broadcast:** The controller writes the new leader assignment to the metadata partition (`@metadata`) and broadcasts the updated metadata cache to all brokers.
5. **Client Redirection:** When producers and consumers attempt to contact the dead leader, they encounter connection errors or receive `NOT_LEADER_OR_FOLLOWER`. Clients refresh their local metadata cache, identify the new leader, and redirect their requests.

---

### 2. How Data Can Be Lost During Leader Failure

Even though Kafka provides high durability, data loss can occur in specific architectural failure modes:

#### A. Producing with `acks=1` or `acks=0`
* **Mechanism:** With `acks=1`, the leader writes records to its local disk and acknowledges the producer **before** followers fetch them. 
* **Failure Window:** If the leader crashes immediately after acknowledging the record but before any follower replicates it, the record exists only on the dead broker's disk.
* **Result:** The controller elects an ISR follower as the new leader. Because the new leader never received that record, the record vanishes from the active partition timeline.

---

#### B. `min.insync.replicas=1` paired with `acks=all`
* **Mechanism:** A producer might configure `acks=all`, believing writes are safe. However, if followers fall out of sync due to network latency or GC pauses, the ISR drops to `1` (only the leader remains).
* **Failure Window:** Since `min.insync.replicas=1`, the leader satisfies the produce request by writing only to itself. If this single surviving broker crashes before followers catch up, those writes are lost.

---

#### C. Unclean Leader Election (`unclean.leader.election.enable=true`)
* **Mechanism:** If all ISR members fail or crash simultaneously, the partition goes offline. If `unclean.leader.election.enable=true` is configured, Kafka allows an **out-of-sync follower** (a broker outside the ISR) to become the new leader to restore availability.
* **Result:** Any message appended to the old leader that had not yet reached this lagging follower is permanently lost. Furthermore, when the old leader recovers, it must truncate its log back to the new leader's epoch, discarding committed messages.

```
Old Leader (Broker 101 - Crashes): [0][1][2][3][4] (LEO=5)
Lagging Follower (Broker 103 - Non-ISR): [0][1]       (LEO=2)

-- Unclean Leader Election triggers, Broker 103 becomes Leader --

New Leader (Broker 103):           [0][1][5]       (Offsets 2, 3, 4 are lost forever!)
```

---

#### D. Operating System Crash Before Disk Flush (`fsync`)
* **Mechanism:** By default, Kafka relies on the Linux OS Page Cache rather than issuing synchronous `fsync` calls for every write (`log.flush.interval.messages` / `log.flush.interval.ms` are left at default unbounded values). 
* **Failure Window:** If a broker experiences a sudden power outage or kernel panic, unwritten data in the volatile page cache is lost. 
* **Mitigation:** Kafka's architecture counters this through replication to distinct nodes, not single-node disk flushing. However, if multiple replicas experience correlated power failure simultaneously, un-flushed page cache data can be lost.

---

#### E. Client Misconfiguration: Non-Idempotent Producer Retries
* If `enable.idempotence=false` and network issues cause a transient failure during leader transition, producer retries might append duplicates or fail silently depending on application error-handling logic, leading to missing business records downstream.

---

### 3. The Zero Data Loss Configuration Checklist

To guarantee zero data loss during leader failure, configure this triad:

| Component | Setting | Purpose |
|---|---|---|
| **Producer** | `acks=all` (or `-1`) | Forces writes to be acknowledged by all current members of the ISR. |
| **Producer** | `enable.idempotence=true` | Guarantees in-order delivery and prevents duplicate appends during retries. |
| **Topic / Broker** | `replication.factor=3` | Ensures sufficient redundancy across independent physical nodes/zones. |
| **Topic / Broker** | `min.insync.replicas=2` | Refuses producer writes with `NotEnoughReplicasException` if fewer than 2 ISR members exist. |
| **Broker** | `unclean.leader.election.enable=false` | Blocks out-of-sync replicas from ever becoming leader, preserving data consistency. |

<div class="page-break"></div>

## K13 What are at-most-once, at-least-once, and exactly-once semantics?

In stream processing and messaging systems like Apache Kafka, processing semantics define how many times an event is processed and delivered between producers, the message broker, and downstream consumers. 

The three primary delivery tiers are **At-Most-Once**, **At-Least-Once**, and **Exactly-Once Semantics (EOS)**.

---

### 1. At-Most-Once Delivery (Risk of Loss, Zero Duplicates)

Messages may be lost if failures occur, but a message is **never delivered or processed more than once**.

* **How it works:**
  * **Producer:** Fires messages without retries (`retries=0`) or uses fire-and-forget (`acks=0`). If a network blip or broker failover occurs, the producer drops the message and moves forward.
  * **Consumer:** Commits offsets **before** completing business processing or writing to a downstream database (e.g., auto-commit enabled on a periodic interval or manual commit directly after `poll()`).
* **Failure Mode:** If the consumer crashes midway through processing record 42, the newly elected consumer starts reading from offset 43 (the committed offset). Record 42 is permanently skipped and lost.
* **Trade-Offs:** Lowest latency and minimal overhead, but zero data durability.
* **Typical Use Cases:** High-volume telemetry, real-time metrics, log streaming, or online gaming coordinate feeds where dropping occasional frames/records is harmless compared to the latency penalty of retries.

---

### 2. At-Least-Once Delivery (Zero Loss, Risk of Duplicates)

A message is **guaranteed to be delivered and processed at least once**, but failures or retries may cause duplicate processing.

* **How it works:**
  * **Producer:** Configured with retries (`retries > 0` or default `Integer.MAX_VALUE`) and waits for broker acknowledgments (`acks=all` or `acks=1`). If an ACK times out, the producer retries sending the batch.
  * **Consumer:** Commits offsets **after** the message processing and downstream persistence operations succeed.
* **Failure Mode:** If the producer sends a message, the broker writes it, but the network drops the ACK response, the producer resends the message—resulting in two identical messages in the log. Similarly, if a consumer writes record 42 to a database but crashes before committing offset 43 to `__consumer_offsets`, the replacement consumer re-reads record 42 and executes the processing a second time.
* **Trade-Offs:** Complete durability with moderate processing overhead. However, downstream consumers **must implement idempotency** (e.g., unique database constraint keys, UPSERT operations, or deduplication caches) to prevent duplicate side effects.
* **Typical Use Cases:** General-purpose event-driven microservices, order handling, notification systems, and audit trails.

---

### 3. Exactly-Once Semantics (EOS)

Every message is processed **effectively once**, meaning side effects and final state updates match what would happen if no network failures, retries, or node crashes ever occurred.

In distributed systems, physical duplicate deliveries across the wire cannot be completely eliminated. Instead, EOS ensures **end-to-end deduplication and atomic commits across partitions and downstream state**.

Kafka achieves EOS through three interconnected features:

1. **Idempotent Producer (`enable.idempotence=true`):**
   * The broker assigns a unique Producer ID (`PID`) to the client, and the producer tags every batch with a monotonically increasing Sequence Number.
   * If a producer retries due to a network timeout, the broker recognizes that the incoming sequence number has already been appended to that partition and discards the duplicate write transparently.
2. **Transactional API (`transactional.id`):**
   * Coordinates atomic writes across multiple topics and partitions via a dedicated **Transaction Coordinator** and internal `__transaction_state` log.
3. **Atomic Read-Process-Write Loop (`sendOffsetsToTransaction`):**
   * When consuming from Topic A and producing to Topic B, the consumer's offset commits are sent to the transaction rather than written directly to `__consumer_offsets`.
   * The output messages in Topic B and the committed offsets in `__consumer_offsets` are committed or aborted together as a single atomic unit. Downstream consumers set `isolation.level=read_committed` to skip aborted transactions.

* **Trade-Offs:** Higher end-to-end latency and broker coordination overhead compared to basic at-least-once.
* **Typical Use Cases:** Financial ledger transactions, billing and invoicing calculations, stream analytics counters, and Kafka-to-Kafka pipelines (Kafka Streams / Flink).

---

### Comparison Matrix

| Dimension | At-Most-Once | At-Least-Once | Exactly-Once (EOS) |
|---|---|---|---|
| **Data Loss Risk** | Yes | No | No |
| **Duplicate Risk** | No | Yes | No (Deduplicated) |
| **Producer Settings** | `acks=0`, `retries=0` | `acks=all`, `retries > 0`, `enable.idempotence=false` | `acks=all`, `enable.idempotence=true`, `transactional.id` |
| **Consumer Commit Timing** | Before business logic completes | After business logic completes | Sent inside a Kafka transaction |
| **Downstream Requirement** | Must tolerate lost data | Must be idempotent or deduplicate | Read-committed isolation |
| **Latency Overhead** | Lowest | Medium | Higher (two-phase commit) |

<div class="page-break"></div>

## K14 How does an idempotent producer prevent duplicates?

An idempotent producer in Apache Kafka ensures that even if a producer sends the same message to a broker multiple times (e.g., due to network blips, socket timeouts, or retry loops), the message is written to the broker's commit log **exactly once**, without duplicates or log reordering.

Idempotence is enabled by setting:
```properties
enable.idempotence=true # Default since Apache Kafka 3.0
```

---

### 1. The Two Core Tracking Identifiers

Kafka implements idempotence at the partition level using two metadata fields embedded into every record batch header:

* **Producer ID (`PID`):** A unique 64-bit identifier assigned automatically to each producer client by the broker (KRaft Controller or Transaction Coordinator) when the producer initializes. It is completely transparent to the application.
* **Sequence Number (`SeqNum`):** A monotonically increasing 32-bit integer starting at `0`. The producer maintains a distinct, independent sequence counter for **each partition** it writes to. Every batch sent to partition $P$ is stamped with the starting sequence number of the records in that batch.

```
Producer (PID: 1001)
  │
  ├── Writes to Partition 0 ──► Batch [SeqNum: 0, 1, 2]
  └── Writes to Partition 1 ──► Batch [SeqNum: 0, 1]
```

---

### 2. The De-duplication Mechanism on the Broker

Each partition leader tracks the last successfully committed sequence number for every active `PID`:

$$\text{Expected Next Sequence} = \text{Last Committed Sequence} + 1$$

When the partition leader receives a record batch stamped with $(\text{PID}, \text{SeqNum})$, it checks the sequence against its in-memory cache:

| Sequence Check Condition | Broker Action | Outcome |
|---|---|---|
| **$\text{SeqNum} = \text{Last} + 1$** | **Appends to log:** The batch is sequential and expected. The leader appends it to disk, updates its cached last sequence number for that PID, and sends an ACK. | Normal write |
| **$\text{SeqNum} \le \text{Last}$** | **Drops duplicate:** The broker recognizes this batch was already successfully appended in a previous attempt. It **silently drops the payload** from being written again, but still returns a success ACK to the producer. | Prevents duplicates on retries |
| **$\text{SeqNum} > \text{Last} + 1$** | **Rejects write:** Indicates that intermediate messages were skipped or lost in transit. The broker rejects the batch with an `OutOfOrderSequenceException`. | Preserves strict order |

---

### 3. Step-by-Step: Handling a Network Failure Scenario

Consider what happens when an ACK is dropped over the wire:

```
[Producer: PID 1001]                     [Partition Leader Broker]
         │                                          │
         │ (1) Send Batch (SeqNum: 5)               │
         ├─────────────────────────────────────────►│ ──► Appends to log (LEO advances)
         │                                          │      Updates cached SeqNum = 5
         │                                          │
         │   x─── ACK drops due to network timeout  │
         │                                          │
         │ (2) Producer retries Batch (SeqNum: 5)   │
         ├─────────────────────────────────────────►│ ──► Checks: SeqNum 5 <= Cached 5
         │                                          │      Action: Discard payload
         │                                          │
         │ (3) Success ACK returned                 │
         │◄─────────────────────────────────────────┤ ──► Producer marks write complete
```

Without idempotence, step (2) would result in offset $N$ and offset $N+1$ holding identical payload data in the partition log. With idempotence, the broker detects the duplicate `SeqNum`, drops the data, and returns a successful ACK, resolving the retry cleanly.

---

### 4. Preservation of Ordering with In-Flight Requests

Historically, setting `max.in.flight.requests.per.connection > 1` risked message reordering if batch 0 failed transiently while batch 1 succeeded.

With `enable.idempotence=true`, Kafka supports:
```properties
max.in.flight.requests.per.connection=5 # Allowed maximum for idempotent producers
```

Because the broker verifies that every batch matches $\text{Last} + 1$:
* If Batch 0 encounters a momentary network delay, Batch 1 ($\text{SeqNum} = 1$) arrives at the broker first.
* The broker sees $\text{SeqNum} = 1$ when it expects $\text{SeqNum} = 0$.
* The broker rejects Batch 1 or buffers it until Batch 0 is retried and committed, ensuring that records can never be written out of sequence even when pipelining multiple requests across the wire.

---

### 5. Scope & Limitations of the Idempotent Producer

* **Partition-Level Only:** Idempotence guarantees deduplication strictly within a single partition. If a producer retries a write to a different partition (e.g., custom partitioner logic), deduplication cannot occur across partition boundaries.
* **Producer Session-Bound:** If the producer application process crashes and restarts, it initializes a brand new `PID`. The broker has no knowledge that the new `PID` is related to the previous instance. (Guaranteeing deduplication across application restarts or across multiple partitions requires Kafka's **Transactional API** with a stable `transactional.id`).
* **Prerequisite Settings:** In Kafka clients prior to 3.0 where it was not default, enabling idempotence requires `acks=all` (or `-1`) and `retries > 0`. If `acks` is set to `0` or `1` while `enable.idempotence=true`, the client throws a `ConfigException` on startup.

<div class="page-break"></div>

## K15 How do Kafka transactions support exactly-once processing?

Kafka transactions enable **Exactly-Once Semantics (EOS)** across a **read-process-write** loop. They guarantee that consuming input messages from topic $A$, producing transformed messages to topic $B$, and committing consumer offsets to the internal `__consumer_offsets` topic all succeed or fail together as a single **atomic unit**.

```
[Input Topic A]
       │
       ▼ (1. Read)
 [Stream Worker] ──(2. Process & Produce transformed)──► [Output Topic B]
       │
       └─────────(3. Commit Consumer Offsets)─────────► [__consumer_offsets]
                          ▲
                          │  All writes in (2) & (3) commit or abort 
                          └── atomically via the Transaction Coordinator
```

---

### 1. Core Architectural Components

Kafka transactions rely on four primary elements working in coordination:

* **Transactional Coordinator:** A dedicated module running inside a broker (the leader of the `__transaction_state` partition determined by hashing the producer's `transactional.id`). It manages transaction state machines and logs state transitions.
* **Transaction Log (`__transaction_state`):** An internal, append-only, compacted Kafka topic that stores durable records of transaction states (`Empty`, `Ongoing`, `PrepareCommit`, `CompleteCommit`, `PrepareAbort`, `CompleteAbort`).
* **Transactional ID (`transactional.id`):** A persistent, user-defined identifier assigned to a producer instance. It survives client restarts and maps the client to its specific Transaction Coordinator.
* **Control Batches / Markers:** Special marker messages (`COMMIT` or `ABORT`) appended to partition logs by the coordinator. They are not visible to applications but tell downstream consumers whether to surface or discard the preceding batch of messages.

---

### 2. End-to-End Workflow: The 7-Step Atomic Loop

A standard transactional cycle proceeds in seven distinct phases:

```
Producer               Transaction Coordinator        Topic Partitions / __consumer_offsets
   │                              │                                     │
   ├── 1. InitTransactions() ────►│ (Fences zombies, allocates PID)    │
   ├── 2. BeginTransaction()      │                                     │
   ├── 3. AddPartitionsToTxn() ──►│ (Logs partitions to __txn_state)    │
   ├── 4. Send Records ───────────┼────────────────────────────────────►│ (Written with ongoing txn flag)
   ├── 5. SendOffsetsToTxn() ────►│ (Routes offsets to coordinator)     │
   │                              │ ── Adds __consumer_offsets to txn ─►│
   ├── 6. CommitTransaction() ───►│ (Logs PREPARE_COMMIT to txn log)   │
   │                              │                                     │
   │                              │─── 7. Writes COMMIT Markers ───────►│ (Markers committed to logs)
   │                              │ (Logs COMPLETE_COMMIT to txn log)   │
   │◄── Ack Transaction Done ─────┤                                     │
```

1. **Finding the Coordinator & Zombie Fencing (`initTransactions()`):**
   * The producer contacts any broker to locate its designated Transaction Coordinator based on `transactional.id`.
   * The coordinator increments the **Producer Epoch** associated with that `transactional.id`. 
   * Any older running instance of the producer with the same ID but a lower epoch is immediately fenced with a `ProducerFencedException`, preventing "split-brain" zombie instances from corrupting state.
2. **Starting the Scope (`beginTransaction()`):**
   * The producer starts the transaction locally. No broker coordination occurs yet.
3. **Registering Target Partitions (`send()` $\rightarrow$ `AddPartitionsToTxnRequest`):**
   * Before the producer writes data to any target partition, it informs the coordinator which topic-partitions are participating in this transaction.
   * The coordinator writes an `ONGOING` state to `__transaction_state`.
4. **Writing Data Records (`send()`):**
   * The producer sends record batches to partition leaders as usual. The records contain the producer's PID, epoch, and a transaction flag. 
   * The broker appends the records to disk, but they are not yet visible to consumers in `read_committed` mode.
5. **Enrolling Consumer Offsets (`sendOffsetsToTransaction()`):**
   * The producer sends the consumer's current offsets to the Transaction Coordinator.
   * The coordinator adds the corresponding `__consumer_offsets` partition to the active transaction and forwards the offsets to the Group Coordinator via a transactional commit protocol.
6. **Two-Phase Commit Phase 1 (`commitTransaction()` $\rightarrow$ `PREPARE_COMMIT`):**
   * The producer requests a commit. The coordinator writes a `PREPARE_COMMIT` record to `__transaction_state`. Once this record is written, the transaction is guaranteed to complete even if the coordinator broker crashes.
7. **Two-Phase Commit Phase 2 (Writing Markers & `COMPLETE_COMMIT`):**
   * The coordinator writes a **Commit Marker** to each partition that received records during the transaction, including `__consumer_offsets`.
   * After all markers are appended to the partition logs, the coordinator writes `COMPLETE_COMMIT` to `__transaction_state` and returns success to the producer.

---

### 3. Downstream Isolation: `isolation.level=read_committed`

A transaction is meaningless on the write side if consumers can read uncommitted data. Kafka addresses this through consumer isolation levels:

* **`read_uncommitted` (Default):** The consumer reads all records up to the High Watermark, including messages from active or aborted transactions.
* **`read_committed`:** The consumer filters its view using a boundary called the **Last Stable Offset (LSO)**:
  * The LSO is the offset of the first message belonging to an open, in-flight transaction.
  * The consumer buffers messages up to the LSO. It holds back records from ongoing transactions until it encounters a `COMMIT` marker (which releases the messages to the application) or an `ABORT` marker (which causes the consumer to silently drop the messages).

```
Partition Log:
 [Msg 0: Committed] [Msg 1: Txn A] [Msg 2: Txn A] [Commit Marker Txn A] [Msg 3: Txn B (Open)]
                                                                        ▲
                                                                       LSO
 * A read_committed consumer yields Msg 0, Msg 1, and Msg 2, then halts at Msg 3 until Txn B resolves.
```

---

### 4. Minimal Code Template (Java)

```java
KafkaProducer<String, String> producer = new KafkaProducer<>(producerProps);
KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consumerProps);

producer.initTransactions();
consumer.subscribe(Collections.singletonList("input-topic"));

while (running) {
    ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));
    if (records.isEmpty()) continue;

    producer.beginTransaction();
    try {
        Map<TopicPartition, OffsetAndMetadata> offsetsToCommit = new HashMap<>();

        for (ConsumerRecord<String, String> record : records) {
            ProducerRecord<String, String> transformed = process(record);
            producer.send(transformed);

            // Track next offset (N + 1)
            offsetsToCommit.put(
                new TopicPartition(record.topic(), record.partition()),
                new OffsetAndMetadata(record.offset() + 1)
            );
        }

        // Atomically bind consumer offsets to this producer transaction
        producer.sendOffsetsToTransaction(
            offsetsToCommit, 
            consumer.groupMetadata()
        );

        producer.commitTransaction();
    } catch (ProducerFencedException | InvalidProducerEpochException e) {
        // Unrecoverable: another producer with the same transactional.id started
        producer.close();
        break;
    } catch (KafkaException e) {
        // Abort on transient errors and reset consumer position
        producer.abortTransaction();
        resetToLastCommittedPositions(consumer, offsetsToCommit.keySet());
    }
}
```

---

### 5. Critical Boundaries & Limitations

* **Kafka-to-Kafka Scope:** Exactly-once semantics via Kafka transactions apply strictly when consuming from Kafka and producing to Kafka. If your processing loop writes to an external sink (e.g., PostgreSQL, Elasticsearch, S3), Kafka cannot coordinate a distributed two-phase commit with that external datastore. External sinks require **idempotent writes** (UPSERTs, deterministic document IDs) or two-phase commit frameworks.
* **Latency Overhead:** The coordinator must write state transitions to `__transaction_state`, and consumers must wait for transactions to resolve to advance past the LSO. Transactional loops should be tuned to balance commit frequency against latency.
* **Zombie Fencing Requires Fixed IDs:** Each concurrent producer worker must have a stable, unique `transactional.id` (e.g., `order-worker-pod-0`, `order-worker-pod-1`). Random UUIDs break zombie fencing.

<div class="page-break"></div>

## K16 How would you build a reliable Kafka-to-database workflow?

Building a reliable Kafka-to-database pipeline requires solving three foundational distributed systems problems: **duplicate delivery handling**, **backpressure and throughput mismatch**, and **failure isolation (poison pills)**. 

Because Kafka's native transactions do not extend to external datastores like PostgreSQL, MySQL, or MongoDB, you cannot achieve end-to-end exactly-once processing via two-phase commit alone. Instead, the industry standard is **At-Least-Once delivery paired with Idempotent Persistence**.

---

### 1. Architectural Patterns

There are two primary ways to implement this pipeline:

```
Pattern A: Managed (Kafka Connect)
[Kafka Topic] ──► [Kafka Connect Worker + JDBC Sink] ──► [Target Database]
                         │
                         └── Offset committed to Kafka only after DB write succeeds

Pattern B: Custom Consumer Application
[Kafka Topic] ──► [Consumer Loop] ──► [In-Memory Buffer] ──► [Batch Insert (UPSERT)] ──► [Manual Commit]
```

* **Kafka Connect (JDBC / Debezium Sink):** The preferred approach for standard tabular pipelines. Handles offset management, batching, schema evolution, and automatic retries out of the box.
* **Custom Consumer Service:** Recommended when data requires complex enrichment, multi-table domain aggregation, or business validation before storage.

---

### 2. Ensuring Idempotence (At-Least-Once $\rightarrow$ Effectively Exactly-Once)

Because consumers retry failed batches or re-read records after a rebalance, the database must tolerate seeing the same message multiple times without corrupting state.

#### Technique A: Deterministic Key Upserts (`ON CONFLICT` / `MERGE`)
Derive a unique natural key or carry the Kafka record key into the table as a primary or unique key constraint.

```sql
-- PostgreSQL Example
INSERT INTO orders (order_id, customer_id, amount, status, updated_at)
VALUES (?, ?, ?, ?, ?)
ON CONFLICT (order_id) 
DO UPDATE SET 
    status = EXCLUDED.status,
    amount = EXCLUDED.amount,
    updated_at = EXCLUDED.updated_at
WHERE EXCLUDED.updated_at >= orders.updated_at; -- Prevents out-of-order overwrite
```
* **Ordering Guard:** Always include a monotonic version, sequence number, or timestamp check (`WHERE EXCLUDED.updated_at >= orders.updated_at`) to ensure delayed duplicate messages don't overwrite newer state.

#### Technique B: Deduplication Table / Outbox Verification
For databases without native upsert capability:
1. Maintain an internal `processed_events` table with `(event_id, processed_at)`.
2. Wrap the business insert and the event ID insert into a **single local database transaction**:
   ```sql
   BEGIN TRANSACTION;
   INSERT INTO processed_events (event_id) VALUES ('evt_101'); -- Fails on duplicate PK
   INSERT INTO account_balance ... ;
   COMMIT;
   ```
3. If `event_id` already exists, the unique constraint violates, the transaction rolls back, and the consumer treats the message as safely acknowledged.

---

### 3. Throughput & Backpressure: Batching Writes

Executing an individual `INSERT` per Kafka record results in severe database connection pool and disk I/O exhaustion. 

* **Micro-Batching:** Fetch a batch using `poll()`, build a multi-row statement using JDBC batching (`addBatch()` / `executeBatch()`), and commit the database transaction before committing Kafka offsets.
* **Tuning Consumer Parameters:**
  ```properties
  # Fetch reasonable chunks from the broker
  max.poll.records=500
  
  # Allow enough time for slow database batch operations to complete
  max.poll.interval.ms=300000 # 5 minutes
  ```

---

### 4. Offset Management: The Post-Write Commit

To avoid data loss, **never use `enable.auto.commit=true`**.

```
1. Fetch Batch from Kafka
         │
2. Transform & Validate
         │
3. Execute DB Batch Write / Commit DB Txn
         │
4. If DB Write Fails ──► Retry with Exponential Backoff (Do NOT commit offset)
         │
5. If DB Write Succeeds ──► Commit Kafka Offset (commitSync or commitAsync)
```

```java
try {
    while (running) {
        ConsumerRecords<String, OrderEvent> records = consumer.poll(Duration.ofMillis(100));
        if (records.isEmpty()) continue;

        // 1. Write batch to database inside a local DB transaction
        databaseService.batchUpsertOrders(records);

        // 2. Commit offsets ONLY after database confirms write
        consumer.commitSync();
    }
} catch (SQLException e) {
    // 3. Database is down: do not advance offsets; pause consumption or retry
    log.error("Database unavailable. Pausing consumer...", e);
    reconnectOrBackoff();
}
```

---

### 5. Handling Malformed Records: Dead Letter Queues (DLQ)

A **poison pill** is a record (e.g., malformed JSON, schema violation) that permanently fails deserialization or database constraints. If unhandled, it causes the consumer to throw an exception, restart, re-read the same record, and loop infinitely (consumer stall).

```
[Main Topic] ──► [Consumer] ──► [Valid Record] ──► [Database]
                      │
                      └──► [Invalid Record / Schema Error] ──► [Dead Letter Queue (DLQ)]
```

* **Validation Boundary:** Validate payloads before sending to the database.
* **Routing:** Catch unrecoverable data errors, route the corrupted payload along with failure metadata (headers: `x-original-topic`, `x-exception-message`, `x-timestamp`) to a Dead Letter Queue (`orders-dlq`), and commit the offset to unblock the partition.
* **Transient vs. Poison Failures:**
  * **Transient errors** (e.g., DB connection pool exhausted, network timeout): Retry with exponential backoff; do not commit.
  * **Deterministic errors** (e.g., column length overflow, malformed JSON): Route to DLQ and advance offset.

---

### 6. Architectural Checklist for Production

| Component | Recommendation | Anti-Pattern |
|---|---|---|
| **Offset Commits** | Manual commit (`commitSync()`) strictly after database transaction commits. | `enable.auto.commit=true` |
| **Write Strategy** | Multi-row batch UPSERT (`ON CONFLICT DO UPDATE`). | Single-record row-by-row `INSERT`. |
| **Poison Record Handling** | Route deterministic schema/data errors to a Dead Letter Queue topic. | Crash-looping the consumer container. |
| **Out-of-Order Safety** | Filter updates by record version or state transition machine. | Blindly overwriting rows with incoming values. |
| **Backpressure** | Set `max.poll.interval.ms` comfortably higher than the maximum DB timeout. | Processing arbitrarily large unbounded batches. |

<div class="page-break"></div>

## K17 Why is Kafka fast and what does zero-copy mean?

Apache Kafka achieves millions of messages per second with sub-millisecond latencies through an architecture built directly around the mechanical characteristics of modern hardware and operating system kernels.

Rather than treating the operating system as an abstraction layer to bypass or fight against, Kafka relies on four core design principles: **Sequential Disk I/O**, the **OS Page Cache**, **End-to-End Batching & Compression**, and **Zero-Copy Data Transfer**.

---

### 1. Sequential Disk I/O (Bypassing Random Access Penalties)

A common misconception is that disk storage is inherently slow compared to memory. While **random disk I/O** (seeking physical disk tracks or scattered SSD flash blocks) is orders of magnitude slower than RAM, **sequential disk I/O** is extremely fast:

* Sequential writes on standard mechanical hard drives (HDDs) can achieve sustained speeds of 100–300 MB/s.
* High-performance NVMe SSDs sustain multi-gigabyte-per-second sequential writes.
* In many benchmark environments, sequential writes to disk approach the throughput limits of network interfaces.

Kafka formats its storage as an **append-only commit log**. When producers publish records, brokers append them strictly to the end of the current partition log segment file. There are no updates, table locks, or in-place B-tree page rebalancings. The disk heads or flash write controllers never waste time jumping across addresses.

---

### 2. Heavy Reliance on the OS Page Cache (Instead of JVM Heap)

Most Java applications store caches inside the JVM heap. Kafka takes the opposite approach: **brokers maintain almost zero internal cache in the JVM heap**, keeping the JVM process lightweight and delegating all caching directly to the Linux **OS Page Cache**.

```
Standard JVM Application:
[Disk File] ──► [OS Page Cache] ──► [JVM Memory Buffer] ──► [Application Logic]
                                          │
                               (Double buffering + heavy GC overhead)

Kafka Broker Architecture:
[Disk File] ◄──────────────────────► [OS Page Cache] ◄──────────────────────► [NIC Socket]
                               (Managed by OS Kernel)
```

#### Why Page Cache Beats JVM Heap Caching:
* **No JVM Garbage Collection (GC) Overhead:** Storing tens of gigabytes of messages in the JVM heap causes prolonged Stop-the-World GC pauses. By storing nothing in the heap, Kafka brokers run smoothly on small heaps (e.g., 4–8 GB) while utilizing 64–256 GB of host RAM entirely for the page cache.
* **Warm Cache Across Restarts:** If a Kafka broker process restarts or crashes, its in-memory JVM heap is cleared. However, the OS page cache remains intact in the operating system kernel memory, allowing the broker to serve consumer reads instantly without disk warm-up.
* **Elimination of Double Buffering:** If Kafka cached messages in the JVM, the data would exist twice: once in the OS page cache and once in JVM memory. Kafka avoids this redundancy completely.

---

### 3. End-to-End Batching and Compression

Kafka groups records into batches at every stage of the pipeline:

* **Producer Batching:** Producers buffer records using `linger.ms` and `batch.size`, grouping multiple events into a single compressed network packet.
* **Broker Preservation:** The broker does not decompress or deserialize records just to store them. It validates the record batch header and writes the raw compressed byte payload directly to disk.
* **Consumer Fetching:** Consumers pull records in multi-megabyte chunks (`fetch.min.bytes`, `max.partition.fetch.bytes`).

Because compression happens once at the producer (using algorithms like Zstandard, Snappy, LZ4, or Gstandard) and decompression happens only at the consumer, the broker spends zero CPU cycles decompressing data.

---

### 4. What Does "Zero-Copy" Mean?

In a traditional application serving data from disk to a network socket, the operating system executes **4 context switches** between User Space and Kernel Space, and makes **4 memory copies** (2 via CPU):

```
Traditional File Transfer (4 Copies, 4 Context Switches):
1. Disk ──[DMA Copy]──► OS Read Buffer (Kernel)
2. OS Read Buffer ──[CPU Copy]──► Application Buffer (User Space)  <-- Context switch
3. Application Buffer ──[CPU Copy]──► Socket Buffer (Kernel)        <-- Context switch
4. Socket Buffer ──[DMA Copy]──► NIC Network Buffer (Hardware)
```

#### The Zero-Copy Optimization via `sendfile()`
In Linux, the `sendfile()` system call (exposed in Java via `FileChannel.transferTo()`) allows the operating system to route data directly from the page cache to the network socket, bypassing user space entirely.

```
Zero-Copy Transfer via sendfile() (2 Copies, 2 Context Switches):
1. Disk ──[DMA Copy]──► OS Page Cache (Kernel)
                             │
            [DMA Copy with Scatter-Gather / NIC Ring Buffer]
                             ▼
2. OS Page Cache ──────────────────────────────────────────► NIC Network Buffer (Hardware)
```

#### How Zero-Copy Operates:
1. **Context Switches Halved:** The application invokes `transferTo()`. The CPU switches from user space to kernel space only once to initiate the call, and once to return (2 switches total).
2. **Zero CPU Copies:** The CPU never moves bytes into or out of application memory buffers.
3. **Scatter-Gather DMA:** Modern network interface cards (NICs) support gather operations. The operating system appends only a small descriptor (containing the memory address and length of the data in the page cache) to the socket buffer. The network card’s Direct Memory Access (DMA) engine reads the payload directly from the OS page cache and transmits it across the wire.

---

### Summary: Why Kafka Outperforms Traditional Message Brokers

| Characteristic | Traditional Message Brokers (JMS, AMQP) | Apache Kafka |
|---|---|---|
| **Storage Engine** | B-Trees, relational tables, or random access indexes | Append-only sequential commit logs |
| **Caching Strategy** | In-memory heap caches with paging to disk | Linux OS Page Cache directly |
| **Garbage Collection** | Heavy GC pauses as message queues grow in memory | Negligible GC impact; broker memory footprint is fixed |
| **Data Transfer** | Reads into user-space heap, then writes to socket | Zero-Copy via OS `sendfile()` / `FileChannel.transferTo()` |
| **Broker CPU Overhead** | High (deserializes, evaluates routing rules, creates per-consumer queues) | Low (treats message batches as opaque byte streams) |

<div class="page-break"></div>

## K18 How do batching and compression affect performance?

Batching and compression are two complementary mechanisms in Apache Kafka that trade a small amount of latency and client CPU for massive gains in throughput, network efficiency, and broker disk utilization.

---

### 1. How Batching Affects Performance

Batching amortizes the fixed overhead of network round-trips, system calls, and disk operations across hundreds or thousands of messages.

```
Individual Sends (High Overhead):
[Msg 1] ──► TCP Packet ──► OS Syscall ──► Broker Log Append
[Msg 2] ──► TCP Packet ──► OS Syscall ──► Broker Log Append
[Msg 3] ──► TCP Packet ──► OS Syscall ──► Broker Log Append

Batched Send (Low Overhead):
[Msg 1, Msg 2, Msg 3 ... Msg N] ──► Single TCP Packet / Syscall ──► Single Sequential Log Append
```

#### The Performance Impacts of Batching:
* **Drastic Reduction in Network & OS Overhead:** Instead of generating TCP headers, packet framing, and kernel context switches for every single message, a batch collapses them into a single I/O operation.
* **Optimized Disk Writes:** Brokers write batches sequentially to disk segment files. Larger batches result in larger, contiguous sequential writes, maximizing OS page cache write-combining and disk I/O bandwidth.
* **Throughput vs. Latency Trade-Off:** Squeezing maximum throughput out of batching requires buffering records briefly, which introduces a small artificial delay for individual messages.

#### Key Producer Configurations:
* **`batch.size`** (Default: `16384` bytes / 16 KB): The maximum memory buffer allocated per active partition. Once full, the producer dispatches the batch immediately. Setting this too low (e.g., 16 KB under heavy load) causes small, fragmented batches. Increasing it to `64 KB`–`512 KB` significantly boosts throughput in high-volume pipelines.
* **`linger.ms`** (Default: `0` ms): How long the producer waits for additional records to fill the batch before sending it. 
  * At `linger.ms=0`, the producer sends immediately whenever a network thread is free.
  * Setting `linger.ms=5` to `20` introduces a negligible delay (5–20 ms) that allows records arriving in rapid succession to pack into the same batch, often multiplying throughput by 3x–5x.

---

### 2. How Compression Affects Performance

Kafka compresses data at the **batch level** on the producer, not per message. Because messages within the same topic partition typically share identical schemas, field keys, and metadata structures, compressing a batch yields dramatically higher compression ratios than compressing individual records.

```
Producer                     Broker Disk                    Consumer
[Batch of 100 msgs]
       │
       ▼ (Compress batch)
[Compressed Byte Buffer] ──► [Stored Directly] ───────────► [Decompresses buffer]
                             (Zero broker CPU overhead)
```

#### The End-to-End Performance Advantage:
* **Zero Broker Decompression:** Brokers treat compressed record batches as opaque byte arrays. The broker validates batch headers and writes the compressed bytes directly to disk via the OS page cache without decompressing them. Decompression happens exclusively on the consumer.
* **Bandwidth & Storage Reduction:** Reduces egress/ingress bandwidth costs across cloud availability zones and shrinks long-term disk consumption by 40%–80%, depending on the codec and data format (e.g., JSON/Avro/Protobuf).
* **Increased Broker Throughput & Cache Density:** Because messages consume less space in the Linux OS page cache, a single broker can keep far more historical data in RAM, dramatically increasing cache hit rates for consumers reading older offsets.
* **Client CPU Trade-Off:** Compression consumes CPU cycles on the producer (compression) and consumer (decompression).

---

### 3. Comparing Compression Codecs

Kafka supports four compression algorithms, enabled via `compression.type` on the producer:

| Codec (`compression.type`) | Compression Speed | Decompression Speed | Compression Ratio | CPU Resource Cost | Best Used For |
|---|---|---|---|---|---|
| **`none`** | N/A | N/A | 1.0x (Baseline) | Lowest | Extreme low-latency or pre-compressed payloads (images, video). |
| **`lz4`** | Extremely Fast | Extremely Fast | Moderate (~1.5x–2.5x) | Minimal | **Best default balance** for high-throughput, low-latency production microservices. |
| **`snappy`** | Very Fast | Very Fast | Moderate (~1.5x–2.0x) | Low | Solid, general-purpose enterprise default; balanced CPU/throughput profile. |
| **`zstd`** | Fast to Moderate | Very Fast | High (~3.0x–5.0x+) | Moderate (tunable) | High-volume logs/JSON; optimizes network bandwidth and disk storage. |
| **`gzip`** | Slow | Moderate | Highest | High | Infrequently used due to high producer CPU cost; suitable for archiving pipelines. |

---

### 4. How Batching and Compression Amplify Each Other

Batching and compression have a **multiplicative effect**:

1. **Larger batches improve compression ratios:** Compression dictionaries find repetitive strings, keys, and patterns across adjacent messages. A 100 KB batch compresses far more efficiently than ten separate 10 KB batches.
2. **Better compression fits more data per network packet:** Compressing batches allows each network request to carry more logical records, reducing the total count of network requests needed to move a given dataset.

---

### Recommended Production Tuning Presets

#### High-Throughput / Cost-Optimized Pipeline (Logs, Metrics, Ingestion)
```properties
# Maximize batch density and data reduction
compression.type=zstd
batch.size=131072       # 128 KB
linger.ms=20            # Wait up to 20ms to pack batches
```

#### Low-Latency Transactional Pipeline (Payments, Real-Time Alerts)
```properties
# Optimize for rapid transmission with minimal CPU overhead
compression.type=lz4
batch.size=32768        # 32 KB
linger.ms=2             # Minimal buffering to catch micro-bursts
```

<div class="page-break"></div>

## K19 How do retention and log compaction differ?

In Apache Kafka, **Retention** (deletion) and **Log Compaction** are two distinct log cleanup policies configured via `cleanup.policy`. They determine how Kafka reclaims broker disk space and prunes historical partition data over time.

---

### 1. Retention Policy (`cleanup.policy=delete`)

Under the default `delete` policy, Kafka discards entire historical log segment files based purely on **temporal or spatial thresholds**, completely ignoring message keys and payload contents.

* **Trigger Mechanisms:**
  * **Time-based (`log.retention.hours` / `log.retention.ms`):** Deletes any log segment whose newest record timestamp is older than the configured TTL (default: 7 days / 168 hours).
  * **Size-based (`log.retention.bytes`):** Deletes oldest segments when the total partition size on disk exceeds this threshold.
* **Granularity:** Segments are purged as **whole files**, not record-by-record. An entire `.log` segment file (and its index) is deleted once all records inside it fall outside the retention window.
* **Ordering & Gaps:** Deleting older segments advances the partition's starting offset (Log Start Offset).
* **Primary Use Case:** Ephemeral event streams, logs, telemetry, and metrics where old events lose relevance after a defined time window.

---

### 2. Log Compaction Policy (`cleanup.policy=compact`)

Log compaction ensures that Kafka retains **at least the most recent value for every message key** within a partition log. Instead of discarding data based on age, it removes obsolete mutations of existing keys.

```
Log Before Compaction (Head + Dirty tail):
Offset:     [0]      [1]      [2]      [3]      [4]      [5]
Payload:  (K1, v1) (K2, v1) (K1, v2) (K3, v1) (K2, v2) (K1, v3)

Log After Cleaner Thread Runs:
Offset:              [3]      [4]      [5]
Payload:           (K3, v1) (K2, v2) (K1, v3)
(Note: Offsets 0, 1, 2 are removed; surviving offsets retain their original numbers)
```

#### How Compaction Works Internally:
1. **Log Head vs. Log Tail:**
   * **Clean Section (Tail):** Previously compacted segments containing only the latest values for keys.
   * **Dirty Section (Head):** Newly appended records that may contain duplicate keys.
2. **Log Cleaner Threads:** Background broker threads periodically scan the dirty section, build an in-memory hash map of `key -> latest_offset`, and copy only the latest state into new clean segment files.
3. **Offset Preservation:** Survived records **retain their original assigned offsets**. Offsets are never renumbered, which leaves non-contiguous gaps in the compacted partition log.
4. **Deletions via Tombstones:** To delete a key completely, a producer publishes a record with that key and a `null` payload (a **tombstone**). The cleaner keeps the tombstone across a grace period (`delete.retention.ms`, default 24 hours) so active consumers can detect the deletion before the tombstone record itself is purged.

---

### 3. Combined Policy (`cleanup.policy=compact,delete`)

Kafka allows specifying both policies simultaneously. Under this configuration:
* The log is compacted so that older updates for a key are pruned.
* Records or segments that exceed the time/size retention window are still deleted even if they represent the latest value for that key.
* Useful for GDPR/compliance requirements where change data capture (CDC) state must be kept deduplicated, but cannot be retained past a regulatory retention cutoff (e.g., 90 days).

---

### Side-by-Side Comparison

| Dimension | Retention (`delete`) | Log Compaction (`compact`) |
|---|---|---|
| **Primary Goal** | Free disk space by aging out old data | Preserve latest state per entity/key indefinitely |
| **Pruning Trigger** | Time elapsed (`retention.ms`) or disk usage (`retention.bytes`) | Presence of a newer record with the same key |
| **Message Key Requirement** | Key is optional (works with unkeyed/round-robin) | **Key is mandatory** (null-keyed messages are dropped or kept arbitrarily) |
| **Offset Sequence** | Continuous offsets (until earliest segments expire) | Offsets have non-contiguous gaps |
| **Deletion Mechanism** | Deletes entire `.log` segment files from disk | Recopies active keys and purges obsolete records via cleaner threads |
| **Deletions of Specific Entities** | Impossible to delete a specific key on demand | Supported by sending a **Tombstone** (`null` payload) |
| **Typical Use Cases** | Event logs, clickstreams, order event streams, time-series metrics | CDC (Change Data Capture), user profiles, cache hydration, Kafka Streams KTable backing |

<div class="page-break"></div>

## K20 How do KRaft and cluster scaling change system design?

In Apache Kafka, **KRaft (Kafka Raft Metadata Mode)** replaces Apache ZooKeeper by managing cluster metadata directly inside Kafka itself using an event-driven Raft consensus protocol (KIP-500). 

Eliminating ZooKeeper fundamentally alters how Kafka handles scaling, controller failover, partition density, and operational topology.

---

### 1. Architectural Shift: ZooKeeper vs. KRaft

```
ZooKeeper-Based Architecture (Dual-System Bottleneck):
[Brokers] ◄──────RPC / Watches──────► [External ZooKeeper Ensemble]
   ▲                                              ▲
   └────────── Active Controller Broker ──────────┘
       (Syncs state via dual-writes & full RPC pushes)

KRaft Architecture (Unified Log-Based Consensus):
┌────────────────────────────────────────────────────────┐
│ Kafka Cluster                                          │
│                                                        │
│  [Broker 1]       [Broker 2]       [Broker 3]          │
│      │                │                │               │
│      ▼                ▼                ▼               │
│  ┌──────────────────────────────────────────────────┐  │
│  │ Controller Quorum (Active Leader + Followers)    │  │
│  │ Replicates internal metadata log: @metadata-0    │  │
│  └──────────────────────────────────────────────────┘  │
└────────────────────────────────────────────────────────┘
```

| Dimension | ZooKeeper Mode | KRaft Mode | System Design Implication |
|---|---|---|---|
| **Metadata Storage** | Hierarchical external z-nodes in ZooKeeper ensemble. | Internal append-only partitioned log (`@metadata-0`). | Metadata is replicated just like normal topic data with log compaction and snapshots. |
| **State Synchronization** | Active Controller loads state from ZK and pushes `UpdateMetadataRequest` RPCs to all brokers. | Brokers pull metadata updates from the active controller log (fetch-based replication). | Replaces massive fan-out RPC bursts with continuous streaming replication. |
| **Failover Time** | **$O(N)$ with partition count:** Controller crash requires re-reading all partition z-nodes from ZK (seconds to minutes). | **$O(1)$ constant time:** Standby controllers track `@metadata` in real time. Election takes milliseconds. | Minimizes cluster downtime and client connection stalls during maintenance or failovers. |
| **Partition Ceiling** | Capped at ~200k partitions per cluster due to ZK watch/memory overhead. | Scales to **millions of partitions** per cluster. | Unlocks fine-grained multi-tenancy and micro-partitioning without cluster sprawl. |
| **Operational Footprint** | Two distinct distributed systems to monitor, secure, tune, and backup. | Single binary, unified security/networking, and consolidated operational tooling. | Streamlines Kubernetes operators, container footprints, and firewall rules. |

---

### 2. How KRaft Changes Controller Failover

Under ZooKeeper, controller failover was a high-risk operation on large clusters:
1. When the active controller broker died, an election occurred in ZooKeeper.
2. The newly elected controller had to initialize its state by **reading the full metadata tree across thousands of z-nodes**.
3. It then serialized and pushed full metadata snapshots via RPC to every broker in the cluster. During this window, topic creations, leader rebalances, and metadata updates were completely frozen.

In **KRaft**, metadata is stored as an event log in the `@metadata` topic:
* The Controller Quorum consists of dedicated or shared controller nodes running Raft.
* One node is elected **Active Controller Leader**, while the others are **Followers**.
* Follower controllers continuously replicate the `@metadata` log and apply records to their local in-memory metadata cache.
* When the active controller fails, the remaining quorum members elect a new leader via Raft immediately. Because the new leader’s in-memory state is already warm, failover completes in **tens to hundreds of milliseconds**, irrespective of partition count.

---

### 3. Impact on Partition Scaling and Topic Topologies

Before KRaft, architecting Kafka required strict partition rationing to prevent cluster degradation:

* **Micro-Partitioning Without Fear:** Systems can now split workloads into finer-grained partitions (e.g., partition-per-tenant or high-cardinality routing) without hitting ZooKeeper write bottlenecks.
* **Rapid Topic Provisioning:** Topic creation is simply appending a metadata record to `@metadata`. Topics and partitions provision near-instantaneously rather than waiting for multiple z-node round-trips.
* **Elimination of Watch Overhead:** ZooKeeper relied on watches for metadata change notification. Under heavy cluster events, watch storms overwhelmed the ensemble. KRaft replaces watches with consumer-style pull replication from brokers.

---

### 4. Cluster Topologies: Combined vs. Isolated Controller Roles

KRaft introduces flexible deployment topologies via the `process.roles` property:

```properties
# Valid values: "broker", "controller", or "broker,controller"
process.roles=broker,controller
```

#### A. Shared / Combined Nodes (`process.roles=broker,controller`)
* **Layout:** Every node runs both the broker server and the controller quorum logic.
* **Best Used For:** Small-to-medium clusters, staging/dev environments, edge computing, or cost-sensitive setups.
* **Trade-Off:** Broker traffic (disk I/O spikes, high network saturation) can compete with the controller quorum for CPU, disk throughput, and memory.

#### B. Dedicated / Isolated Nodes (Recommended for Production)
* **Layout:** Distinct controller nodes (`process.roles=controller`) and distinct broker nodes (`process.roles=broker`).
* **Quorum Sizing:** Typically **3 or 5 dedicated controller nodes** to tolerate 1 or 2 node failures ($2F + 1$ consensus).
* **Benefits:** 
  * Isolates the metadata quorum disk and network from high-throughput client traffic.
  * Allows independent scaling: scale brokers horizontally to expand storage and compute without touching the metadata consensus group.

---

### 5. Cluster Scaling & Rebalancing Design Changes

Scaling a Kafka cluster traditionally meant two things: expanding metadata limits and reallocating disk storage. KRaft transforms both:

1. **Broker Scale-Out:** Adding a new broker requires zero changes to ZooKeeper or metadata trees. The new broker connects to the cluster, issues a `Fetch` request against the controller's metadata partition, downloads the latest metadata snapshot plus subsequent log deltas, and begins accepting partition assignments.
2. **Metadata Snapshots:** To prevent the `@metadata` log from growing indefinitely, the active controller periodically produces a compact metadata snapshot file. New or recovering brokers read this point-in-time snapshot directly, allowing rapid node bootstrap.
3. **Storage Balancing Still Requires Coordination:** While KRaft solves metadata scaling, **data distribution remains an append-only log problem**. Adding new brokers does not automatically shift existing log segments. Rebalancing tools (such as Cruise Control or commercial orchestrators) are still required to reallocate partition replicas evenly across newly added storage.