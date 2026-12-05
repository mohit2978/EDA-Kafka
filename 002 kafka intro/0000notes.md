
**"Kafka is Distributed event streaming platform that allows us to publish, store, and subscribe to events"**

### Word by word

**Distributed** — Kafka doesn't run on one server. It runs as a cluster of multiple brokers. If one crashes, the others keep going. This is what makes it reliable at scale.

**Event** — a record of something that happened in your system. `OrderPlaced`, `UserSignedUp`, `PaymentFailed`. Immutable — once written, never changed.

**Streaming** — events flow continuously in real time, not in scheduled batches. The moment OrderService publishes an event, InventoryService can start consuming it — not 5 minutes later.

**Platform** — it's not just a queue library. It's a full system with brokers, topics, partitions, consumer groups, replication, and APIs all built in and managed together.





---

### One sentence summary


> *"Kafka is a distributed system that runs across multiple servers, where services can publish events, Kafka stores them in an ordered log on disk, and any number of other services can subscribe to read and react to those events — all in real time."*


### Core Kafka terms

**Producer** — any service that writes events to Kafka. It picks a topic, optionally a partition key, and calls `send()`.

**Topic** — a named category of events, like a folder. All `order-events` go into one topic, all `user-events` into another. A topic lives across one or more brokers.It do not hold the events. Many producer can write to same topic.

**Partition** — a topic is split into partitions, each an independent ordered log. This is what enables parallelism. Events with the same key always go to the same partition, guaranteeing order for that key. A topic can have many partitions. Events are stored on disk in partitions so this is actually where events are stored.



![alt text](image-10.png)

![alt text](image-11.png)

see partitions are having log file.

**Offset** — the position number of an event within a partition. Offsets are immutable and permanent. Offset 5 in Partition 0 is always the same event, forever.It is incremental. Parition assigns an offset to event.

Each partition has its own offset ,Within a single partition order is guaranteed. So from a parition consumer consumes in incremental manner.


Order cant be mainatined globally,event in partition1 happened before event in partition2 cant be guarnateed.

![Partition Ordering vs Global Ordering](partition-ordering-animated.svg)

#### Ordering Within a Partition vs Across Partitions

- **Within a single partition (Order IS guaranteed):**
  - Each partition maintains its own sequential `next offset` counter (`0, 1, 2, ...`).
  - Events are appended strictly to the end of that partition's log and read in increasing offset order. Kafka never re-orders events inside a partition.
  - Example: In `Partition 0`, if `E0` is at `offset 0`, `E3` at `offset 1`, and `E5` at `offset 2`, we **know for sure** `E0` happened before `E3`, and `E3` happened before `E5`.

- **Across multiple partitions (NO Global Order guaranteed):**
  - Every partition has its **own independent offset sequence** (`Partition 1` has `offset 0, 1, ...` and `Partition 2` also has `offset 0, 1, ...`).
  - There is no global offset or shared clock across partitions, and consumers/brokers fetch from different partitions at independent speeds.
  - Example: Even if `E1` (`Partition 1, offset 0`) was produced at `t=1s` before `E2` (`Partition 2, offset 0`) at `t=2s`, a consumer can read `E2` before `E1`. However, `E1` (`Partition 1, offset 0`) is still guaranteed to be read before `E4` (`Partition 1, offset 1`).
  - **Rule of thumb:** If two events must be processed in strict order (e.g., `OrderCreated` → `OrderPaid` → `OrderCancelled`), give them the **same partition key** (like `orderId`) so they always land in the **same partition**.

**Broker** — a single Kafka server. A cluster has multiple brokers for redundancy. Each broker holds some partitions as leader, and some as replicas.

**Replica / Leader** — each partition has one leader broker (handles reads/writes) and N replica brokers (copies for fault tolerance). If the leader dies, a replica is elected.


**ZooKeeper / KRaft** — manages cluster metadata: which broker is the leader, which consumers are alive, what topics exist. Modern Kafka (2.8+) is replacing ZooKeeper with its own KRaft protocol.

**Consumer** — any service that reads events from a topic by polling Kafka and tracking its offset.

**Consumer group** — a named group of consumers that share reading a topic. Kafka ensures each partition goes to exactly one consumer in the group — this is how you scale consumers horizontally without duplicating work.

**Consumer offset** — each consumer group tracks *its own* offset per partition. Two groups reading the same topic each have independent offsets — they never interfere with each other.

---



### Append-Only Partition Logs

Every partition is stored on disk as an **append-only log**. When a new event arrives (for example, `E5` routed to `Partition 2`), Kafka appends it strictly at the end of `order-events-2`'s log file and assigns the next incremental offset — existing events are never modified or re-ordered.

![Append-Only Partition Logs Animated](append-only-log-animated.svg)

---

### Segments — Splitting a Partition's Log File

Instead of keeping **one giant `.log` file** per partition, Kafka splits each partition into **multiple segment files** with fixed offset ranges:

```text
kafka-logs/                            ← Kafka data directory
│
└── order-events/                      ← TOPIC (folder)
    │
    ├── order-events-0/                ← PARTITION 0 (subfolder)
    │     ├── 00000000000000000000.log   ← segment: offsets 0 → 999,999
    │     ├── 00000000000001000000.log   ← segment: offsets 1,000,000 → 1,999,999
    │     ├── 00000000000002000000.log   ← active segment: offsets 2,000,000 → now
    │     └── 00000000000000000000.index ← sparse index (fast offset lookup)
    │
    ├── order-events-1/                ← PARTITION 1 (subfolder)
    │     ├── 00000000000000000000.log
    │     └── 00000000000001000000.log
    │
    └── order-events-2/                ← PARTITION 2 (subfolder)
          └── 00000000000000000000.log
```

![Partition Log Segments Animated](log-segments-animated.svg)

#### Why Kafka splits into multiple segment files

- **One giant file problem:**
  - Cannot delete old expired events (retention) without rewriting the entire file.
  - Slow to search through millions of records.
- **Segment files solution:**
  - **Instant cleanup:** When an old segment expires, Kafka just deletes that single file without touching active segments.
  - **Fast jump:** Kafka reads segment filenames + `.index` files to jump directly to any offset.
  - **Active segment:** The last file is always the active segment where new writes append. When it reaches the configured size/time limit, Kafka closes it and opens a new segment.

> Think of segments like monthly logbooks — instead of one massive book, you keep one book per month. When January's book expires, you throw it away without touching February or March.

#### The filename tells you the offset range

```text
00000000000000000000.log  ← starts at offset 0
00000000000001000000.log  ← starts at offset 1,000,000
00000000000002000000.log  ← starts at offset 2,000,000
```

The **filename is the base (first) offset** in that segment. If a consumer asks for `offset 1,500,000` (or `offset 650` in `000000` / `000500` / `001000`), Kafka instantly narrows it down to the exact segment file without scanning earlier segments.

---

### Sparse `.index` File — Instant Byte-Position Lookup

Even inside a single segment (for example, 1 GB), scanning sequentially from the start of the `.log` file would be slow. That is why every segment has a matching **`.index`** file that maps **`offset → physical byte position`** after every *N* bytes written.

![Segment Index Lookup Animated](segment-index-lookup-animated.svg)



Every segment has a matching `.index` file alongside the `.log` file.

The index file is what makes Kafka **blazing fast** at finding any offset.

### The complete file pair per segment

Every segment on disk is always **two files together** — never one without the other:

```
order-events-0/
  ├── 00000000000000000000.log      ← actual event data
  ├── 00000000000000000000.index    ← offset → byte position map
  ├── 00000000000000000000.timeindex ← timestamp → offset map (bonus!)
  │
  ├── 00000000000001000000.log
  ├── 00000000000001000000.index
  ├── 00000000000001000000.timeindex
  │
  ├── 00000000000002000000.log      ← active segment (writes happen here)
  ├── 00000000000002000000.index    ← grows as new events arrive
  └── 00000000000002000000.timeindex
```

There is also a `.timeindex` file — same idea but maps **timestamp → offset** instead of offset → byte. This is how Kafka lets you seek by time: `consumer.seekToTimestamp("2026-05-24 10:00:00")`.

---

### Why the index is sparse (not every offset)

```
offset=0    → byte 0
offset=100  → byte 4,820      ← checkpoint every ~100 offsets
offset=200  → byte 9,640
offset=300  → byte 14,460

NOT:
offset=0   → byte 0
offset=1   → byte 48          ← this would make the index huge
offset=2   → byte 96
...
```

Storing every single offset in the index would make it massive. Instead Kafka stores a checkpoint every few kilobytes. So the worst case is a tiny sequential scan of maybe 50-100 records after jumping to the nearest checkpoint — still essentially instant.

---



```
kafka-logs/
└── order-events/              ← Topic     (folder)
    └── order-events-0/        ← Partition (subfolder)
        ├── 0000...0000.log    ← Segment   (chunk of event data)
        ├── 0000...0000.index  ← Index     (offset → byte map for fast lookup)
        └── 0000...0000.timeindex  ← Time index (timestamp → offset map)
```



![alt text](image-20.png)

offset 4 is put in segment 1 as `4300>4096`


## How producer decides a event goes to which partition??





![Producer Partitioner Animated](producer-partitioner-animated.svg)

A Kafka topic is split into **multiple partitions**. When a producer sends a record, it must choose **exactly one partition** of that topic. The producer uses a **Partitioner** on the producer side to make this decision (default: `org.apache.kafka.clients.producer.internals.DefaultPartitioner`).

### 1) Ways Partition is decided

| Case | When it happens | How partition is chosen | Notes / Example |
|---|---|---|---|
| **1. Key is provided** | Record has a non-null key | `partition = hash(key) % number_of_partitions` (uses **Murmur2** hash internally) | Same key always goes to the same partition. Good for ordering by key. |
| **2. Key is `null`** | No key is provided | Round-robin across available partitions (`0 → 1 → 2 → … → N-1`) | Helps distribute load evenly across partitions. |
| **3. Custom Partitioner** | You configure your own partitioner | Your custom logic decides the partition | Implement the `Partitioner` interface. |
| **4. Sticky Partitioner** *(since Kafka 2.4)* | Default for `null` key (improves batching, especially with idempotence enabled) | Writes to the same partition until the batch is full or timed out, then picks another partition | Improves throughput by filling batches faster and reducing metadata/request overhead. |

### 2) Important points

- Only **one partition** is chosen for each record.
- The partitioner runs on the **producer side** (before sending over the network).
- If a partition is unavailable, the producer routes to available partitions.
- Ordering is guaranteed **only within a partition**, not across partitions.

### 3) Example (`Topic: Orders` → 4 partitions: `0, 1, 2, 3`)

```text
key = "A"        → hash("A") % 4 = 2        → Partition-2
key = "B"        → hash("B") % 4 = 1        → Partition-1
key = "user-123" → hash("user-123") % 4 = 2 → Partition-2
key = null       → round-robin / sticky     → 0, 1, 2, 3, ...
```

> **Remember:**
> - **Same key** → Same partition
> - **Null key** → Distributed (round-robin or sticky)









## What is a Kafka Broker?

- A **Broker** is a **single Kafka server instance** (each broker in a cluster has a unique ID, e.g., `Broker 1`, `Broker 2`, `Broker 3`).
- It is the server that **actually stores event data on disk** (inside partition `.log` and `.index` files) and **serves client requests** — receiving writes (`Produce`) from Producers and serving reads (`Fetch`) to Consumers.
- A broker holds **some partitions of some topics**.

### 1) Single Broker

![Single Kafka Broker Animated](single-broker-animated.svg)

- In a single-broker setup, **one Kafka server** holds every topic and every partition (`P0`, `P1`, `P2` of `order-events`).
- **Pros:** Simple for local development and testing.
- **Cons:**
  - **Single point of failure** — if `Broker 1` goes down, all topics and partitions become unavailable.
  - **Limited capacity** — disk, CPU, and network throughput are capped by a single machine.

### 2) Multiple Brokers (Kafka Cluster)

![Multiple Kafka Brokers Cluster Animated](multiple-brokers-animated.svg)

In production, Kafka runs as a **cluster of multiple brokers**, so topics and partitions are distributed across servers:

- **One broker does NOT hold all topics.**
- **Even if a topic is present on a broker, it does NOT hold all partitions of that topic** (e.g., `Broker 1` may hold `order-events: P0` as Leader, `Broker 2` holds `P1` as Leader, and `Broker 3` holds `P2` as Leader).
- **Leader & Replicas:** One broker is the **Leader** for a partition (handles all reads/writes) while other brokers store **Follower Replicas** (in-sync backups).
- **Why multiple brokers matter:**
  - **Horizontal scalability:** Producers and consumers read/write across multiple machines in parallel.
  - **High availability / Fault tolerance:** If one broker crashes, a replica on another broker is elected as the new Leader so data stays available.



