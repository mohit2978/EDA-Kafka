# Kafka End-to-End Flows, Log Cleanup, Performance & Failure Scenarios

---

## Complete Flow — Producer Write

![Producer Write Cluster Animated](producer-write-cluster-animated.svg)

By this point: Topic is created, Leader/Follower assignment is decided, and all Brokers have been updated with Cluster Metadata (via the Controller).

This is the full picture — Producer1 writes to Broker-1 (P0 leader), Broker-2 holds P1 leader + P2 follower, Controllers exchange heartbeats/metadata updates, and two independent Consumer Groups (notification, analytics) read from the brokers.

![Producer Write Flow Animated](producer-write-flow-animated.svg)

### Step-by-step — Producer Write Flow

1. **Step 1:** Producer creates event.
   - Publish with `acks=all`: `{ topic: "order-events", key: order-123, value: orderJson }`
2. **Step 2:** Producer requests metadata from any broker (first time or on refresh).
   - Broker-1 (any broker) asks the Active Controller: "give me metadata".
   - Controller responds with metadata:

     | topic: order-events | leader |
     |---|---|
     | partition0 | Broker1 |
     | partition1 | Broker2 |
     | partition2 | Broker3 |
3. **Step 3:** Producer calculates partition — `Partition = hash(order-123) % 3 = 1`
4. **Step 4:** Look up which broker is leader of Partition 1 → **Broker2**.
5. **Step 5:** Producer sends event directly to Broker2.
6. **Step 6:** Broker2 writes event to Partition 1 log.
   - Partition1 Log: `Segment_00000.log` [0][1][2]…[100][101] (new event at offset 101)
7. **Step 7:** `acks=all` → Broker2 waits for ISR (in-sync replicas) to update the event.
   - Broker1 (follower) and Broker3 (follower) continuously poll and ACK once they've updated their partition logs.
8. **Step 9:** Once all ISR members ACK, Broker2 sends response back to Producer: **"Event Published"**.

Note: the producer never needs to know which broker is the controller — it just asks any broker, and metadata is cached/refreshed as needed.

---

## Complete Flow — Consumer Read

![Consumer Join Flow Animated](consumer-join-flow-animated.svg)

1. **Step 1:** Consumer starts, wants to join Group — `group.id = "notification-service"`
2. **Step 2:** Finds the partition number of internal topic `_consumer_offsets`
   - `hash("notification-service-group-id") % 50 = 23` → Partition 23 of topic `_consumer_offsets`
3. **Step 3:** Consumer requests metadata — it asks any broker (first time or refresh).
   - Broker-1 (any broker) asks the Active Controller → gets metadata back:

     | topic: _consumer_offsets | leader |
     |---|---|
     | partition 0 | Broker 1 |
     | partition 2 | Broker 2 |
     | partition 23 | Broker 3 |

Everything is handled by Kafka — producer and consumer are clients.

In case of consumer, the Leader (of that `_consumer_offsets` partition) is called the **`Group coordinator`**.

4. **Step 4:** Invokes Broker3 (Group Coordinator) and requests to join the "notification-service" group.
5. **Step 5:** Broker3 (group coordinator):
   - Group: notification-service
   - Topic: order-events
   - Assigns partitions to consumers in the group:
     - Consumer1 → handles Partition-0
     - Consumer2 → handles Partition-1
     - Consumer3 → handles Partition-2
   - Broker3 waits for all followers (Broker1, Broker2 — partition 23 followers, which do continuous polling and ACK when they've updated their partition logs) to update the events in topic `_consumer_offsets` partition 23.
   - Once all followers get the latest update, the Group Coordinator responds: **"Partition-2 assigned for topic order-events"**. We need all followers to acknowledge. There is no option for `ack=0` (or 1) for consumer — internally the consumer acts like `acks=all`.

![Consumer Fetch Commit Animated](consumer-fetch-commit-animated.svg)

6. **Step 6:** Consumer fetches last committed offset for Topic "order-events" Partition-2. So it goes to the Group coordinator.
7. **Step 7:** Broker3 (Group Coordinator) looks at `_consumer_offsets`.
   - Creates a key: `group.id_topic_partition`
   - key: `"notificationGroupId_order-events_Partition-2"` and gets the value
   - `value: offset 100` → so we have read till 100, we need to start from 101.
8. **Step 8:** Check the metadata and invoke the Leader Broker of Topic "order-events" Partition-2 → fetch from offset 101, max bytes send: 200 bytes.
9. **Step 9:** Broker2 (leader of Topic "order-events" Partition-2) returns offset 101–501 events.
10. **Step 10:** Consumer processes events.
11. **Step 11:** Consumer commits offset (manual, batch-wise) → Commit → ACK.
12. **Step 12:** Broker3 (Group Coordinator) writes to `_consumer_offsets`, Partition 23: (group, topic, partition) → offset processed till = 501.
13. **Step 13:** Continuous polling → move back to Step 8.

> **Note:**
> - Consumer offset details are **NOT** cluster metadata.
> - They are stored like normal topic data (`_consumer_offsets`), **NOT** in Controller nodes.
> - There is no option to provide `ack=0` or `ack=1` for consumer commits — internally, consumer commit acts like `ack=all`.

**Key takeaway from the full flow:** Consumer follows a **PULL model** — it asks the broker for events. Kafka does **not** use a PUSH model.

---

## Log Compaction Strategies

Two policies control how Kafka cleans up old log segments:

- **Policy 1:** Delete (Default)
- **Policy 2:** Compact

### Policy 1 — Delete

Delete old segments based on **TIME** or **SIZE**. It's an async job.

Configuration:

```properties
cleanup.policy = delete
retention.ms    = 604800000   # 7 days
retention.bytes = 1073741824  # 1 GB
```

**Behavior — time based:**

| Segment | Created | Result |
|---|---|---|
| Segment1 | 8 days ago | DELETED |
| Segment2 | 6 days ago | KEPT |

**Behavior — size based:** total partition log size exceeds 1 GB:

| Segment | Size |
|---|---|
| Segment1 | 1 GB |
| Segment2 | 200 MB |
| **Total** | **1.2 GB** → Kafka deletes the OLDEST segment (Segment1) |

![Log Retention Delete Animated](log-retention-delete-animated.svg)

### Policy 2 — Compact

Keep only the **LATEST** value for each key.

Configuration:

```properties
cleanup.policy = compact
```

Before compaction:

| offset | key | record |
|---|---|---|
| 100 | user1 | v1 |
| 101 | user2 | v1 |
| 102 | user1 | v2 |
| 103 | user3 | v1 |
| 104 | user2 | v2 |

Duplicate keys' old values are deleted. After compaction — only the latest value per key survives:

| offset | key | record |
|---|---|---|
| 102 | user1 | v2 |
| 104 | user2 | v2 |
| 103 | user3 | v1 |

![Log Compaction Animated](log-compaction-animated.svg)

**Compaction facts:**

- Happens at segment level
- Is asynchronous
- Does NOT block writes
- Does NOT guarantee immediate cleanup

---

## Why is Kafka so fast despite reading/writing to disk?

### Page Cache Optimization for Writes

- Kafka trusts the OS for caching log files efficiently.
- No blocking disk wait.
- Sequential write (best case for disks) — because Kafka is **APPEND-ONLY**:
  - No insert in the middle
  - Never modifies old data
  - Never updates a record in place
  - Only ever writes at the end → disk head keeps moving forward

Leader Broker "writes to disk" → RAM (OS Page Cache) → Asynchronously flush to Disk

![Page Cache Write Animated](page-cache-write-animated.svg)

### Zero-Copy Optimization for Reads

- **Normal disk read flow:** Disk → OS Page Cache → User Space → Network
- **Kafka's flow** (using the `sendfile()` system call): Disk → OS Page Cache → Network (skips User Space entirely)

Kafka does not bring data into User Space; no copy is maintained in the Kafka JVM.

![Zero Copy Read Animated](zero-copy-read-animated.svg)

**Advantages:**

- Data copy time and memory saved
- CPU cycles saved
- High throughput

---

## Edge Cases and Failure Scenarios (video-6)

### 1. Active Controller fails

**Initial State:** Controller1: Leader · Controller2: Follower · Controller3: Follower

1. Controller1 crashes → Controller2 & 3 detect no heartbeat from leader.
2. Election starts:
   - Controller2: Starts election, requests votes
   - Controller3: Votes for Controller2
   - Controller2 wins (2/3 majority) → becomes new leader
   - Controller3: Remains follower

**Impact:** New leader elected, cluster continues.

![Edge Active Controller Fails Animated](edge-active-controller-fails-animated.svg)

### 2. Leader Partition fails

**Setup:** Partition 0 (RF=3) — Leader: Broker1 · Follower: Broker2 · Follower: Broker3

1. **Step 1:** Broker1 (leader) crashes.
2. **Step 2:** Controller detects leader failure (no heartbeat).
3. **Step 3:** Controller triggers leader election.
   - Candidates: Broker2, Broker3 (both in ISR)
   - New Leader: Broker2 (selected from ISR)
4. **Step 4:** Controller updates metadata.
   - Leader: Broker1 → Broker2
   - ISR: {Broker2, Broker3}
5. **Step 5:** Clients receive metadata update → Producers/Consumers reconnect to Broker2.
6. **Step 6:** System resumes normal operation.

**Impact:** NO data loss (new leader has all committed data). Automatic recovery.

![Edge Leader Partition Fails Animated](edge-leader-partition-fails-animated.svg)

### 3. Follower Partition fails

**Setup:** Partition 0 (RF=3) — Leader: Broker1 · Follower: Broker2 · Follower: Broker3

1. **Step 1:** Broker3 crashes.
2. **Step 2:** Leader (Broker1) detects Broker3 is unresponsive (no timely fetch calls).
3. **Step 3:** Controller removes Broker3 from ISR — ISR: {Broker1, Broker2, Broker3} → {Broker1, Broker2}
4. **Step 4:** System continues normally.
   - Producers still write (`acks=all` waits for 2 replicas)
   - Consumers still read — NO downtime
5. **Step 5:** Broker3 recovers.
6. **Step 6:** Broker3 catches up with leader.
7. **Step 7:** Broker3 added back to ISR — ISR: {Broker1, Broker2} → {Broker1, Broker2, Broker3}

**Impact:** NO data loss. NO downtime.

![Edge Follower Partition Fails Animated](edge-follower-partition-fails-animated.svg)

### 4. Topic fails?

Trick question — a Topic never "fails". It's just a logical category/folder. It's the **PARTITION** that can fail (covered above).

### 5. Consumer fails

**Scenario 1 — Consumer crashes BEFORE committing offset (manual commit, batch-wise):**

1. **Step 1:** Consumer polls events (offsets 100–199).
2. **Step 2:** Consumer processes events 100–150.
3. **Step 3:** Consumer CRASHES (before commit).
4. **Step 4:** Consumer restarts.
5. **Step 5:** Consumer asks Kafka: "What's my last offset?"
6. **Step 6:** Kafka responds: Offset 99 (last committed).
7. **Step 7:** Consumer reprocesses events 100–150 (**DUPLICATES**).

**Result:** At-least-once delivery (duplicates possible).

![Edge Consumer Crash Before Commit Animated](edge-consumer-crash-before-commit-animated.svg)

**Scenario 2 — Consumer heartbeat timeout (long processing time):**

1. **Step 1:** Consumer polls events.
2. **Step 2:** Consumer starts processing (takes 6 minutes).
3. **Step 3:** `max.poll.interval.ms` (5 minutes) exceeded.
4. **Step 4:** Group Coordinator considers consumer DEAD (no heartbeat — busy processing).
5. **Step 5:** Rebalance triggered.
6. **Step 6:** Partitions reassigned to other consumers.
7. **Step 7:** Original consumer finishes processing.
8. **Step 8:** Original consumer tries to commit.
9. **Step 9:** Group coordinator rejects commit (consumer not in group anymore).

**Result:** Wasted processing.

![Edge Consumer Poll Timeout Animated](edge-consumer-poll-timeout-animated.svg)

*Note (added from video, `[Part5 ~11:36–13:15]`): after Step 5/6, the video walks through a worked example on the whiteboard of exactly how the rebalance reassigns partitions — consumers C1/C2/C3 and partitions across brokers B1/B2/B3 get re-mapped so the partitions previously owned by the "dead" consumer are picked up by the remaining consumers in the group. The notes above already capture the "what" (rebalance triggers, partitions get reassigned); this is just the concrete walk-through of the "how," not a new concept.*

**Solution:**

1. Increase `max.poll.interval.ms`
2. Reduce `max.poll.records` (process smaller batches)
3. Optimize processing logic (faster processing)
4. Use a separate thread pool for processing

### 6. Broker fails

**Setup:** Cluster: 3 brokers. Topic: order-events (6 partitions, RF=3)

1. **Step 1:** Broker1 crashes.
2. **Step 2:** Controller detects failure (no heartbeat).
3. **Step 3:** For each partition where Broker1 was **LEADER**: new leader elected from ISR, metadata updated.
4. **Step 4:** For each partition where Broker1 was **FOLLOWER**: removed from ISR, partition continues with remaining replicas.
5. **Step 5:** Clients receive metadata update.
6. **Step 6:** System continues normally.

**Impact:** NO data loss. Automatic recovery.

![Edge Broker Fails Animated](edge-broker-fails-animated.svg)
