# Kafka Controller, KRaft, ISR & Ordering

---

## 1. Who decides partition placement?

Now, one question might have come to your mind.

**Who decides:**

- Which Broker hosts which Partition replica?
- Which partition replica becomes leader?
- Which partition replica stays as follower?

> **Answer is: Controller**

It's a special broker whose responsibilities are:

- Creation of Topic
- Elect partition leaders and followers
- Detect Broker failures (using heartbeats)
- Notify all Brokers about the changes

In short, **Controller manages the Cluster metadata** (info about topics, partitions, brokers etc.).

### Controller node: dedicated vs dual-role

A Controller node can either:

- have **dual responsibility**: Normal Broker + Controller Role (same process, does both jobs)
  **or**
- have **just 1 responsibility**: Controller Role (dedicated controller, no broker duties)

For simplicity, I am taking the example of a Controller node which has just 1 responsibility, i.e. the Controller Role.

| Dual Role (same process) | Dedicated Controller |
|---|---|
| Normal Broker role **+** Controller role | Controller role only |
| Does both jobs | No broker duties |

**Benefits of a Dedicated Controller**

- ✓ Better performance
- ✓ No resource competition
- ✓ More stable cluster management

---

## 2. Kafka Controller explained

### ① Creation of Topic

When you run `kafka-topics.sh --create`, the request reaches the controller.

- It creates the topic record.
- Splits it into N partitions.
- Decides which broker hosts which partition (leader + replicas).
- All of this is written to `_cluster_metadata.log`.

Example request: **Create Topic** (topic = `orders`, partitions = 3, replication.factor = 2) → Client → **CONTROLLER (Controller Node)** → `_cluster_metadata.log` (append only) → Cluster (Broker-1, Broker-2, Broker-3).

`_cluster_metadata.log` (append only) contains:

- **Topics:** orders
- **Partitions:** orders-0, orders-1, orders-2
- **Assignment:** which broker is leader, which brokers are replicas

![Create Topic Flow Animated](create-topic-flow-animated.svg)

### ② Elect partition leaders and followers

For every partition the controller decides which broker will be **LEADER** and which will be **FOLLOWER** (replica).

Example (RF = 2):

| Partition | Leader | Follower (Replica) |
|---|---|---|
| P0 | Broker-1 | Broker-2 |
| P1 | Broker-2 | Broker-3 |
| P2 | Broker-3 | Broker-1 |

**Why this distribution?**

- Leaders are spread evenly so no single broker is overloaded.
- Re-election is triggered whenever a broker dies or comes back.
- Controller always keeps the cluster balanced and available.

### ③ Detect broker failures — via heartbeats

Every broker sends a heartbeat to the controller every few seconds.

- Broker-1 ♥ ♥ ♥ ♥ ♥ → Alive
- Broker-2 ♥ ♥ ♥ ♥ ♥ → Alive
- Broker-3 ♥ ♥ . . . → **Missed heartbeat**

**Controller decides:** Broker-3 missed heartbeat → **DEAD**. Trigger new leader election for all partitions that had Broker-3 as leader.

### ④ Notify all brokers about changes

After any change (new topic, broker crash, leader change) the controller broadcasts the updated metadata to every broker.

> **Broadcast Message:** "Broker-3 is down. P2's new leader is Broker-1. Update your routing tables."

- All brokers now know where to send P2 traffic.
- Producers and consumers automatically redirect.
- No manual intervention required.

![Broker Heartbeat Failure Animated](broker-heartbeat-failure-animated.svg)

### What does the Controller manage? (Cluster Metadata)

`_cluster_metadata.log` — **Single Source of Truth**

| Item | Meaning |
|---|---|
| Topics | what topics exist |
| Partitions | how many, on which brokers |
| Leaders | which broker is leader for each partition |
| Brokers | which brokers are alive right now |

- **Controller (Only Writer)** — ✓ Only the controller writes/updates the metadata.
- **All Brokers (Readers)** — ✓ Every broker has a copy of this metadata. ✓ They read from it to serve clients.

**Why is this important?**

- ✓ All decisions are centralized.
- ✓ Consistency across the cluster.
- ✓ Fast detection of failures.
- ✓ Automatic leader re-election & rebalancing.

---

## 3. A cluster with a dedicated controller

We are choosing a controller having 1 responsibility, so see below.

![Single Controller Cluster Animated](single-controller-cluster-animated.svg)

Here the controller has only one responsibility, i.e. **controlling the brokers!!**

All cluster info is stored in `_cluster_metadata.log`.

![Create Topic Request Path Animated](create-topic-request-path-animated.svg)

---

## 4. RF → Replication Factor

**Replication Factor = how many copies of each partition exist across the cluster.**

> **Replication Factor = how many total copies of each partition exist** across the cluster. 1 copy is the leader, the rest are followers.

---

### In code — where you set it

```bash
# When creating a topic via CLI
kafka-topics.sh --create \
  --topic order-events \
  --partitions 3 \
  --replication-factor 3    # ← set RF here
  --bootstrap-server localhost:9092
```

```java
// Or via Spring Boot
@Bean
public NewTopic orderEventsTopic() {
    return TopicBuilder.name("order-events")
        .partitions(3)
        .replicas(3)          // ← replication factor = 3
        .build();
}
```

---

### The critical rule

```
RF cannot be greater than number of brokers

RF=3, brokers=3 → OK ✓ (each partition on a different broker)
RF=3, brokers=2 → ERROR ✗
  "Replication factor: 3 larger than available brokers: 2"

You need AT LEAST RF brokers in your cluster.
```

---

### RF vs fault tolerance

```
Fault tolerance = RF - 1

RF=1 → can lose 0 brokers → useless for production
RF=2 → can lose 1 broker  → risky (losing 1 of 2 = 50% gone)
RF=3 → can lose 2 brokers → production standard
RF=5 → can lose 4 brokers → mission critical systems

Most companies use RF=3. It is the sweet spot between
safety and storage cost (3x data stored vs 1x).
```

---

## 5. Kafka ISR (In-Sync Replicas) explained

### ① What is ISR?

- ISR (In-Sync Replicas) is the set of replicas that are **fully caught up** with the leader.
- These replicas have the same data as the leader (same **high watermark**).
- Only replicas in ISR are considered for acknowledgments (`acks=all`) and for **becoming leader** in case of leader failure.

> **Key Idea:** ISR = Healthy replicas that are in-sync with the leader.

### ② How ISR works?

1. Leader writes data to all followers.
2. Followers replicate the data.
3. When a follower is **fully caught up** (i.e., replicated up to the leader's latest offset), it is part of ISR.
4. If a follower falls behind beyond a threshold, it is **removed** from ISR.

![How ISR Works Animated](isr-how-it-works-animated.svg)

### ③ ISR vs Replication Factor

- Replication Factor (RF) = total number of replicas of a partition.
- ISR = subset of replicas that are in-sync with the leader.

| RF | Total Replicas | ISR (Example) | Meaning |
|---|---|---|---|
| 1 | 1 | { Leader } | Only leader (no replicas) |
| 2 | 2 | { Leader, Follower1 } | Both in-sync |
| 3 | 3 | { Leader, F1, F2 } | All in-sync |
| 3 | 3 | { Leader, F1 } | F2 is behind (out of ISR) |
| 3 | 3 | { Leader } | Both followers are behind/fail |

### ④ Example walkthrough (RF = 3)

![ISR Walkthrough Animated](isr-walkthrough-animated.svg)

(Offset-by-offset version of this: see [§14 ISR](#14-isr-in-sync-replica--important-cluster-metadata).)

### ⑤ What happens if the leader fails?

- Before failure: B-1 Leader, B-2 Follower, B-3 Follower, `ISR = { B-1, B-2 }`.
- Leader (B-1) fails ✗.
- After failure: B-2 Leader, B-3 Follower, `ISR = { B-2 }`.

- Only replicas in ISR (`{B-1, B-2}`) are eligible to become leader.
- B-3 was out of ISR, so it cannot become leader.
- B-2 becomes the new leader.

![ISR Leader Failover Animated](isr-leader-failover-animated.svg)

### ⑥ How ISR is managed?

- Kafka uses **heartbeats** between leader and followers.
- Follower sends **Fetch requests** to leader.
- If follower is within `replica.lag.time.max.ms` and `replica.lag.max.messages` thresholds, it stays in ISR.
- If it falls behind beyond the thresholds, it is **removed** from ISR.
- When it catches up again, it is **added back** to ISR.

> **Important Configs**
> - `replica.lag.time.max.ms` (default 10000 ms)
> - `replica.lag.max.messages` (default 4000)
>
> These control how much a follower can lag behind before being removed from ISR.
>
> Note: `replica.lag.max.messages` only exists in old Kafka (removed in 0.9). Modern Kafka uses only `replica.lag.time.max.ms`.

### ⑦ Write path and ISR

When a producer sends data with `acks=all`:

- Leader writes the data.
- Data is replicated to followers.
- Only when **all** replicas in ISR acknowledge, the write is considered successful.

![acks=all Write Path Animated](acks-all-write-path-animated.svg)

> Acks are from replicas in ISR only.

### ⑧ Summary table

| Aspect | Details |
|---|---|
| Definition | Set of replicas that are in-sync with the leader. |
| Purpose | Ensures data safety and consistency. |
| Used For | Write acknowledgments (`acks=all`) and leader election. |
| Eligibility for Leader | Only replicas in ISR can become leader. |
| Dynamic | ISR changes as followers fall behind or catch up. |
| Related Configs | `replica.lag.time.max.ms`, `replica.lag.max.messages` |
| Visible In | `kafka-topics.sh --describe` and Admin APIs (describe replicas) |

### ⑨ Key takeaways

- ✓ ISR is not the same as Replication Factor.
- ✓ ISR is a dynamic set of healthy, in-sync replicas.
- ✓ Only ISR replicas are used for `acks=all` and leader election.
- ✓ If a replica is slow or down, it is removed from ISR.
- ✓ When it catches up, it is added back to ISR.
- ✓ This mechanism ensures high availability and data consistency in Kafka.

> **Golden Rule:** Kafka trusts only in-sync replicas for write safety and leadership.
>
> **Remember:** RF gives you copies, ISR gives you confidence in those copies.

### Connection to ISR

```
RF=3 means each partition has 3 copies
ISR tracks which of those 3 are fully caught up

RF=3, all in sync:    ISR = {B1, B2, B3}  → any can be elected leader
RF=3, B3 lagging:     ISR = {B1, B2}      → only B1 or B2 can be leader
RF=3, B2+B3 lagging:  ISR = {B1}          → only B1 can be leader
                                            (cluster still works but at risk)
```

Replication factor is the **promise** of how many copies exist. ISR is the **reality** of how many are actually ready to use at any moment.

---

## 6. Create topic end-to-end ("order-events", 3 partitions, RF = 2)

### ① Producer / Admin CLI — Create topic "order-events"

```bash
kafka-topics.sh --create \
    --topic order-events \
    --partitions 3 \
    --replication-factor 2 \
    --bootstrap-server localhost:9092
```

Or from Java (Spring):

```java
@Bean
public NewTopic orderEventsTopic() {
    return TopicBuilder.name("order-events")
        .partitions(3)
        .replicas(2)      // RF = 2
        .build();
}
```

You just connect to any broker.

### ② Any Broker → Controller

You connect to ANY broker. Every broker knows who the controller is and forwards the request automatically.

![Any Broker Forwards Animated](any-broker-forwards-animated.svg)

Example: `bootstrap-servers = broker1:9092,broker2:9092,broker3:9092`
Client connects to whichever broker is reachable first. That broker forwards the request to the controller.

### ③ Controller does 5 things

1. **Validates request** — is replication-factor ≤ number of brokers? (RF=2, brokers=3 ✓)
2. **Creates topic record** — topic "order-events" now officially exists.
3. **Creates 3 partitions** — P0, P1, P2.
4. **Assigns leader + follower for each partition** (round-robin)
   - P0: leader = Broker-1, follower = Broker-2
   - P1: leader = Broker-2, follower = Broker-3
   - P2: leader = Broker-3, follower = Broker-1
5. **Updates `_cluster_metadata.log`** — permanent record of who holds what.

```
_cluster_metadata.log  (append only)
Topic: order-events
Partitions:
  - order-events-0
  - order-events-1
  - order-events-2
Assignment (RF=2):
  + P0: L=B1, F=B2
  + P1: L=B2, F=B3
  + P2: L=B3, F=B1
```

### ④ Controller notifies each broker

Controller tells every broker which partitions it must host, and whether it is **LEADER** or **FOLLOWER**.

| Broker | Message from Controller (Broker-2) | Result |
|---|---|---|
| Broker-1 | You are Leader for P0, Follower for P2 | P0 → LEADER, P2 → FOLLOWER |
| Broker-2 | You are Leader for P1, Follower for P0 | P1 → LEADER, P0 → FOLLOWER |
| Broker-3 | You are Leader for P2, Follower for P1 | P2 → LEADER, P1 → FOLLOWER |

### What happens on each broker disk?

```
Broker-1 / kafka-logs/
  order-events-0/        (LEADER)
    order-events-0/00000000000000000000.log
    order-events-0/00000000000000000000.index
  order-events-2/        (FOLLOWER)
    order-events-2/00000000000000000000.log
    order-events-2/00000000000000000000.index
  ...

Broker-2 / kafka-logs/
  order-events-1/        (LEADER)
    order-events-1/00000000000000000000.log
    order-events-1/00000000000000000000.index
  order-events-0/        (FOLLOWER)
    order-events-0/00000000000000000000.log
    order-events-0/00000000000000000000.index
  ...

Broker-3 / kafka-logs/
  order-events-2/        (LEADER)
    order-events-2/00000000000000000000.log
    order-events-2/00000000000000000000.index
  order-events-1/        (FOLLOWER)
    order-events-1/00000000000000000000.log
    order-events-1/00000000000000000000.index
  ...
```

### ⑤ Why RF = 2 means each partition appears on 2 brokers

RF = 2 → every partition has exactly 2 copies (1 leader + 1 follower).

| Partition | Leader | Follower | Copies (Brokers) |
|---|---|---|---|
| P0 | Broker-1 | Broker-2 | Broker-1 + Broker-2 (2 copies) |
| P1 | Broker-2 | Broker-3 | Broker-2 + Broker-3 (2 copies) |
| P2 | Broker-3 | Broker-1 | Broker-3 + Broker-1 (2 copies) |

If RF = 3:

| Partition | Leader | Follower | Follower | Copies |
|---|---|---|---|---|
| P0 | Broker-1 | Broker-2 | Broker-3 | 3 copies |
| P1 | Broker-2 | Broker-3 | Broker-1 | 3 copies |
| P2 | Broker-3 | Broker-1 | Broker-2 | 3 copies |

> RF=3 can survive 2 broker failures. (Production Standard)

### After creation — Topic is live!

- Producer can send events to "order-events".
- Events are written to the **LEADER** of the partition.
- Leader replicates to follower.
- Follower stays in-sync (ISR) as long as it keeps up.
- If leader fails, a follower from ISR is promoted to leader automatically.

![Topic Live Replication Animated](topic-live-replication-animated.svg)

### ⑥ Connection to ISR

RF = 3 means each partition has 3 copies. ISR tracks which of those 3 are fully caught up.

| Scenario (RF=3) | ISR (In-Sync Replicas) | Who can be Leader? | Cluster State |
|---|---|---|---|
| All in-sync | { B1, B2, B3 } | B1, B2 or B3 | Fully healthy |
| B3 lagging | { B1, B2 } | Only B1 or B2 | Still healthy |
| B2 + B3 lagging | { B1 } | Only B1 | At risk (only 1 copy in-sync) |
| Only B1 alive | { B1 } | Only B1 | Cluster running but high risk (data loss if B1 fails) |

> Replication Factor (RF) is the **PROMISE** of how many copies exist.
> ISR is the **REALITY** of how many are actually ready to use right now.

---

## 7. Problem: a single controller

- **1 Controller is a bottleneck for the Kafka cluster.**
  Why? Because the Controller is the one that:
  - stores the Cluster metadata.
  - Creates/Deletes topics.
  - Decides Partition Leader and Followers.
  - Keeps track of Broker heartbeats and timely detects any Broker failure.
  - If any Broker fails, distributes its Topic and Partitions to other Brokers.
  - Keeps other Brokers up to date about the cluster information.

So, if this Controller fails, then the Cluster is unavailable. We cannot create new Topics; if any broker is down, no one will be able to take over its partition responsibility. All cluster metadata information is lost.

So, we need **Multiple Controllers**.

![Multiple Controllers Cluster Animated](multiple-controllers-cluster-animated.svg)

---

## 8. Who handles multiple controllers?

Add one more controller…

so who manages that??

so that's the loop.

### 1. The Problem and the Loop Question

- **Problem:** 1 controller = single point of failure. Controller fails → cluster dead → no topic creation, no leader election, metadata lost.
- **OK Fix:** use multiple controllers.
- **New Question:** "who coordinates THEM?" "do we need another controller for controllers?" "won't that become an infinite loop?"
- **Answer:** **NO** — they coordinate THEMSELVES using a **consensus algorithm**. No external manager needed.

### 2. Why a Single Controller is a Bottleneck

If the one controller dies — everything it does stops:

- Stores cluster metadata
- Creates / deletes topics
- Decides partition leaders
- Tracks broker heartbeats
- Detects broker failures
- Redistributes partitions
- Keeps brokers updated

→ **Result: cluster is completely unavailable.**

### 3. The Solution: Multiple Controllers

![Controller Layers Animated](controller-layers-animated.svg)

### 4. The Key Insight — How Controllers Coordinate Themselves

| OLD way (ZooKeeper) | NEW way (KRaft) |
|---|---|
| Controllers ask external ZooKeeper: "who is active?" | Controllers vote among themselves using Raft |
| ZooKeeper answers → coordination achieved | Majority vote → one wins → becomes Active |
| **Problem:** ZooKeeper is yet another system to manage | Standby controllers monitor Active via heartbeats |
| | Active dies → remaining two vote → new Active elected |
| | **Problem solved** — no external system, no loop, no bottleneck |

> **Raft guarantees:** ✓ Leader Election ✓ Consistency ✓ Fault Tolerance ✓ High Availability

![ZooKeeper vs KRaft Animated](zookeeper-vs-kraft-animated.svg)

---

## 9. ZooKeeper vs KRaft

We will not cover ZooKeeper, as it has become deprecated in the latest versions of Kafka (>=3.x), and it's been replaced with KRaft.

Both help Kafka manage cluster metadata (topics, partitions, brokers, controller election).

ZooKeeper is an external distributed system, which Kafka has to:

- Deploy separately
- Monitor separately
- And maintain separately from Kafka

Whereas KRaft (Kafka Raft) is built into Kafka. So there is less overhead of managing an external system.

---

Both ZooKeeper and KRaft use a Consensus algorithm:

- ZooKeeper: uses **Zab** Consensus
- KRaft: uses **Raft** Consensus

---

## 10. KRaft and Quorum

And only **1 controller is Active (Leader)** in 1 cluster. The other controllers act as Followers (Stand By).

Now the question is: **who will decide among Controllers, who is Leader and who is Follower?**

We cannot have another Controller to control these Controllers (it would become a loop).

That's where **KRaft** (*implements the RAFT Consensus algorithm*) comes into the picture.

In this Consensus algorithm, **all decisions are taken by QUORUM**.

**Quorum means: majority of the nodes.**

Let's say we have 3 controllers, so Quorum would be: `(N/2) + 1`

**(3/2) + 1 = 2** (integer division)

So this many controller nodes should agree on any decision before it can be final.

For example, Quorum happens on:

- Which controller node should become the leader (Active) controller.
- Any change in Cluster Metadata information.
- Etc.

### 1. The Loop Problem and KRaft Answer

| | |
|---|---|
| **Problem:** | multiple controllers needed for fault tolerance |
| **Question:** | who decides which controller is Active (Leader)? |
| **Naive answer:** | another controller! |
| **Problem:** | who controls THAT controller? → infinite loop! |
| **Real answer:** | **KRaft** — controllers vote among THEMSELVES. No external manager. No loop. All decisions by **QUORUM** = majority vote. |

3 controllers → Q = (3/2)+1 = 2 → any 2 must agree before a decision is final.

> **Quorum** means majority of nodes.

### 2. When Quorum is Used

Quorum fires for **TWO** types of decisions:

1. **Controller election** — "Which controller becomes Active?"
   → all 3 vote → first to get 2 votes wins → Active controller
2. **Any cluster metadata change** — "Topic created, partition leader changed, broker died"
   → Active controller writes → sends to standbys
   → 2 out of 3 must confirm write → then commit
   → only then is the change official

---

## 11. Quorum in action — 5 controllers

**5 Controllers — A B C D E. Quorum = (5/2)+1 = 3**

![Quorum Failures Animated](quorum-failures-animated.svg)

**Initial state — all 5 alive. A wins election with 3 votes.**

- All 5 start. A times out first → calls election → votes for itself → asks B, C, D, E.
- B votes YES. C votes YES. A now has 3 votes ≥ quorum(3) → A **WINS** immediately.
- D and E votes don't even matter — A already has majority.
- State: A ACTIVE ★ · B, C, D, E Stand-By · Alive: 5, Q=3 ✓

**Failure 1 — A (Active controller) goes down**

- B, C, D, E stop receiving heartbeat from A → A is dead.
- New election starts among B, C, D, E (4 alive). Quorum still = 3.
- B times out first → votes for itself → asks C, D, E.
- C votes YES. D votes YES. B has 3 votes ≥ quorum(3) → B WINS.
- State: A DEAD ✗ · B ACTIVE ★ · C, D, E Stand-By · Alive: 4, Q=3 ✓

**Failure 2 — B (new Active) goes down**

- C, D, E stop receiving heartbeat from B → B is dead.
- New election among C, D, E (3 alive). Quorum = 3. Exactly at the limit!
- C times out first → votes for itself → asks D, E.
- D votes YES. E votes YES. C has 3 votes = quorum(3) → C WINS. Just barely!
- State: A, B DEAD ✗ · C ACTIVE ★ · D, E Stand-By · Alive: 3, Q=3 ⚠

**Failure 3 — C goes down. Now only D and E alive.**

- D and E stop receiving heartbeat from C → C is dead.
- D calls election → votes for itself → asks E.
- E votes YES. D has 2 votes. But quorum = 3. 2 < 3 → CANNOT WIN!
- E calls election → votes for itself → asks D.
- D votes YES. E has 2 votes. Still 2 < 3 → CANNOT WIN!
- No one can reach quorum. **CLUSTER STALLS.** No active controller.
- State: A, B, C DEAD ✗ · D, E no quorum · Alive: 2, 2 < Q=3 ✗

**Summary — 5 controllers tolerate exactly 2 failures**

- A dies → B elected. B dies → C elected. C dies → D+E cannot reach quorum=3. Cluster stalls.
- Fault tolerance = N − quorum = 5 − 3 = 2 failures max.
- Exactly as the formula predicts.

---

## 12. Raft voting — can controllers say NO?

### 1. YES — controllers CAN and DO say NO

Let me explain exactly when a controller votes NO and why.

**The 3 rules that decide YES or NO** — a controller votes YES only if ALL 3 rules pass:

| Rule | Question | If it fails |
|---|---|---|
| **Rule 1** | "Have I already voted this election round?" | If YES → vote **NO** immediately (one vote per round per node) |
| **Rule 2** | "Is candidate's term number ≥ mine?" | If NO → candidate is from old era → vote **NO** |
| **Rule 3** | "Is candidate's log at least as up to date as mine?" | If NO → candidate is behind → would lose data → vote **NO** |

All 3 pass → vote **YES**. Any 1 fails → vote **NO**.

> **Quick Summary:** YES only if Rule 1 ✓ AND Rule 2 ✓ AND Rule 3 ✓. Else → NO.

**Why in our A, B, C, D, E scenario everyone said YES**

- It was a fresh startup scenario:
  - All logs empty (offset 0) → Rule 3 ✓ (all equal)
  - All term = 0 → Rule 2 ✓ (candidate increments to 1)
  - No one voted yet → Rule 1 ✓
- So ALL rules passed → everyone said YES → winner elected instantly.

In **REAL production** it is not always this clean. Two controllers can call election simultaneously → split votes → retry.

### 2. What happens when NO votes block a winner

Example: 5 controllers A, B, C, D, E. A and C both call election simultaneously.

| Request | Reply | Note |
|---|---|---|
| A asks B | B votes **YES** for A | 1 for A |
| C asks D | D votes **YES** for C | 1 for C |
| A asks D | D says **NO** (already voted for C) | ← Rule 1 violation |
| C asks B | B says **NO** (already voted for A) | ← Rule 1 violation |
| A asks E | E votes **YES** for A | 2 for A now |
| C asks E | E says **NO** (already voted for A) | ← Rule 1 violation |

**Result:**

- A has 3 votes (self + B + E) → wins!
- C has 2 votes → loses → becomes Stand-By.
- C accepts A as leader and resets.

> **Key Insight:** Each controller can vote for ONLY ONE candidate per election round. After voting, it rejects all other candidates. (YES = voted for, NO = rejected)

![Raft Split Vote Animated](raft-split-vote-animated.svg)

### 3. The term number — prevents zombie leaders

Term number = election round counter. Increments every election. It prevents old leaders from coming back and causing chaos.

1. **Normal election** — All terms = 1. Election happens ↓ Everyone votes ✓✓✓✓✓ → All votes → B wins.
2. **Leader elected** — B becomes leader. Term = 2. Cluster runs normally. Current term = 2.
3. **Old node comes back** — A was isolated (missed term=2). Still thinks term = 1. A calls election with term = 2? No! A's term = 1. → Old candidate (outdated term).
4. **Everyone rejects old node** — Everyone compares terms: A's term (1) < current term (2) → NO NO NO NO. A gets 0 votes → cannot win → accepts B as leader → updates its term to 2.

> **Why this matters:** Without term numbers, a dead/old leader could come back and think it is still the leader. Term numbers make sure only the newest and most up-to-date leader can win.

![Raft Term Number Animated](raft-term-number-animated.svg)

---

## 13. Create topic inside KRaft (consensus flow)

When a create topic request comes, it comes to any broker.

Then it goes to the active controller/leader.

![KRaft Commit Flow Animated](kraft-commit-flow-animated.svg)

### Big Picture: Create Topic Flow (7 steps)

1. **Producer / Admin CLI** — Admin runs: create topic "order-events", 3 partitions, replication.factor = 2.
2. **Any Broker** — Broker receives the request and forwards it to the Active (Leader) Controller.
3. **Controller1 (Active)**
   - Creates topic / partitions.
   - Decides which broker is leader and which is follower for each partition.
   - Creates a metadata record.
4. **KRaft Consensus (Quorum)** — Active controller appends the metadata record to its local log at offset 100 (example). Then replicates that record to the other controllers (C2, C3).
5. **Controller2 / Controller3 (Stand-By / Follower)**
   - Each standby controller writes the record to its local log (offset 100).
   - But it is NOT committed yet.
   - Last committed offset is still 99.
   - Local log on C2 and C3: offset 99 : record ✓ · offset 100 : record (not committed) · last committed offset = 99
6. **Quorum Check & Commit**
   - When a majority (quorum) of controllers have written the record, the entry is SAFE.
   - Commit happens.
   - All controllers mark offset 100 as COMMITTED.
7. **All Brokers** — Active controller notifies all brokers about the new topic and the partition assignments. Brokers create the partitions on disk. **Topic is now LIVE!**

### Detailed Explanation (what happens inside the consensus)

**3. Active Controller1 creates the metadata record**

Example record: "Create topic order-events, 3 partitions, RF=2, assignments …". It appends this to its local replicated log at offset 100. But it is not committed yet (Controller1 last committed offset = 99).

**4. Replicate the record to other controllers**

Controller1 → sends offset 100 record → Controller2 and Controller3. They write it as offset 100 (not committed); their last committed offset is still 99.

**5. Followers acknowledge (written successfully)**

- Controller2 → ACK
- Controller3 → ACK

Now we have 3/3 wrote it. Quorum for 3 controllers = 2. Since 3 ≥ 2 → record is SAFE. Proceed to COMMIT.

**6. Commit the record**

All controllers update their logs: offset 100 ✓, last committed offset = 100.

![KRaft Log States Animated](kraft-log-states-animated.svg)

**7. Notify brokers and make it real**

Active controller sends the new metadata (topic + assignments) to all brokers. Each broker creates the partition(s) on its disk according to the assignment. Now producers and consumers can use the new topic.

> **Why not commit immediately?** If Controller1 alone committed offset 100 and then crashed:
> - Controller2 and Controller3 would only have committed offset 99.
> - The new topic would be **LOST** forever!
> - This is why we need quorum commit.

> **Key Takeaways**
> - Leader proposes.
> - KRaft quorum replicates.
> - Majority write → commit.
> - Brokers apply the change.
>
> This guarantees **ZERO** metadata loss.

### The Full 7-Step Flow Explained

- **Step 1:** Admin CLI sends "create order-events, 3P, RF=2".
- **Step 2:** Any broker receives it → forwards to Active Controller1.
- **Step 3:** Controller1:
  - creates topic/partitions record
  - decides leaders/followers
  - writes to local log at offset 100
  - C1 log: offset 99 ✓, offset 100 (NO COMMIT YET)
  - last committed = 99
  - passes to KRaft layer
- **Step 4:** KRaft sends offset 100 record to C2 and C3: "please append this to your local log"
  - C2 log: offset 100 written, NOT committed, last committed = 99
  - C3 log: offset 100 written, NOT committed, last committed = 99
- **Step 5:** C2 and C3 ACK back to KRaft: "written to my local file — but NOT yet committed"
- **Step 6:** KRaft checks → 3/3 wrote it → 3 ≥ quorum(2) → SAFE! COMMIT fires. ALL controllers update: offset 100 ✓, last committed = 100.
- **Step 7:** Active Controller notifies ALL brokers: "topic created, here are your partition assignments". Broker1, Broker2, BrokerN create partition folders on disk. Topic is now LIVE.

> **The Key Insight — why wait for quorum before committing?**
>
> If C1 commits offset 100 alone and then crashes:
> - C2 and C3 have last committed = 99
> - New Active (C2) thinks topic was never created
> - Topic creation is LOST!
>
> With quorum commit (2/3 must write first):
> - Even if C1 crashes after commit —
> - C2 already has offset 100
> - New Active sees it → topic still exists
> - ZERO metadata loss — ever
>
> This is the entire reason KRaft exists — no single controller crash can ever lose cluster metadata.

### Heartbeat carries the last committed offset

And when the Active Controller sends its heartbeat to Stand-by Controllers, it also sends the **last committed offset**, so that they can also update their local cluster metadata logs.

![Heartbeat Committed Offset Animated](heartbeat-committed-offset-animated.svg)

---

## 14. ISR (In-Sync Replica) — important cluster metadata

The Controller also maintains one more important piece of cluster metadata, i.e. **ISR**.

**ISR:** For each partition, ISR represents the list of replicas which are fully caught up with the leader.

Example:

- Topic: order-events
- Partition: 1
- Replication factor = 3
- Leader: Broker 1
- Followers: Broker 2, Broker 3
- Possible ISR: `ISR = {Broker 1, Broker 2, Broker 3}`

If, say, Broker 3 lags too much (Broker1 leader at latest offset 9, Broker2 in-sync at 9, Broker3 out-of-sync at 6):

`ISR = {Broker1, Broker2}`

Broker 3 is temporarily removed from ISR.

![ISR Shrink Animated](isr-shrink-animated.svg)

### How does the leader decide a follower is out of sync?

Now the question is, how does the Broker (Leader) decide a particular follower is out of sync?

A follower is considered **in-sync** if:

- Its replica offset is close enough to the leader's log end offset.
- It stays within `replica.lag.time.max.ms`.

If a follower:

- Stops fetching
- Or is too slow

it gets removed from ISR.

Once the leader identifies that a particular follower broker is out of sync, it **requests the Controller to alter the ISR**.

#### 1. How leader detects a follower is out of sync

Broker config:

```properties
replica.lag.time.max.ms = 10000
// 10 seconds (default)
```

**What leader does:** Leader continuously checks every follower: "Has this follower fetched recently AND is its offset close to mine?"

**OUT-OF-SYNC if:**

- Follower stops fetching from leader
- OR
- Follower takes > 10 seconds to catch up

1. Leader detects out-of-sync follower B3
2. Leader → requests Controller: "Remove B3 from ISR"
3. Controller decides → updates `_cluster_metadata.log`
4. ISR shrinks: {B1, B2, B3} → {B1, B2}

> **Key point:** Leader DETECTS but Controller DECIDES and UPDATES ISR. Leader never edits ISR directly.

---

## 15. What is the use of ISR? — Producer acks

![Producer Publish Animated](producer-publish-animated.svg)

Now the Producer has used: **`ack=all`**

So, the Broker (Leader) will wait for all ISR replicas to update the events. Only then does it send "successfully published event" to the Producer.

### Possible ACK values

**0 - Fire and Forget**

- Producer sends record to leader.
- Producer does **not wait** for any response.
- Producer immediately considers the send successful.

**1 - Wait for Leader**

1. Producer sends record.
2. Leader writes record to its local log.
3. Leader sends ACK back.
4. Producer waits for that ACK.

**All - Wait for all ISR replicas to write**

![ACK Modes Animated](acks-modes-animated.svg)

### 2. Why ISR matters for producers

1. Producer (`ack = all`) sends the event.
2. Leader (Partition P2) writes the event to its log.
3. ALL ISR members must write it.
4. ACK sent back to Producer.

This is ISR's purpose: it defines **WHO** must confirm for `ack = all`.

Examples:

- `ISR = {B1, B2, B3}` → all 3 must write → then ACK sent
- `ISR = {B1, B2}` → only 2 must write → B3 is already removed (out-of-sync)

### 3. Three ACK values

| | ack = 0 — Fire and Forget | ack = 1 — Wait for Leader | ack = all — Wait for ISR |
|---|---|---|---|
| Flow | Producer sends record. Does NOT wait for any response at all. | 1. Producer sends. 2. Leader writes to its log. 3. Leader sends ACK. | 1. Producer sends. 2. Leader + ALL ISR members write. 3. Leader sends ACK. |
| Risk | Fastest. May lose data. | Followers may not have it yet. Leader crashes before replication → data lost. | Even if leader crashes immediately after → data is safe. Zero data loss. |
| Use case | metrics, logs where occasional loss is acceptable | moderate risk tolerance | payments, orders, anything critical |
| Trade-off | **Fastest / Most risky** | **Balanced** | **Slowest / Safest** |

---

## 16. What if the ISR list becomes empty? — `min.insync.replicas`

Now, a question might come to your mind: **what if the ISR list becomes empty?**

It cannot happen: there is also 1 more piece of cluster metadata information:

```properties
min.insync.replicas=2
```

Which tells the minimum number of replicas that should be present in ISR.

If the count goes less than this, the Partition is **UNAVAILABLE**.

### 4. Why `min.insync.replicas` is CRITICAL

**Problem without `min.insync.replicas`**

- RF = 3, but B2 and B3 both crash.
- ISR = {B1} (only leader)
- ack = all → leader writes → only 1 ISR member wrote → ACK sent!
- Producer thinks it is safe.
- But if B1 crashes → data gone.
- ack = all became **MEANINGLESS!**

**Solution — set `min.insync.replicas = 2`**

- ISR = {B1} → 1 < min.insync.replicas (2)
- Partition becomes UNAVAILABLE.
- Producer gets `NotEnoughReplicasException`.
- Producer knows something is wrong.
- It can retry or alert.
- Better to fail **LOUDLY** than lose data silently.

> **Quick rule:** `min.insync.replicas = 2` with `RF = 3` → tolerate 1 broker failure safely.
> - If 1 broker fails → 2 ISR members still OK → cluster works.
> - If 2 brokers fail → only 1 ISR member → 1 < 2 → partition unavailable.

![min.insync.replicas Animated](min-insync-replicas-animated.svg)

### The Golden Production Config

Producer (`application.properties`):

```properties
spring.kafka.producer.acks = all
spring.kafka.producer.retries = 3
```

Broker (`server.properties`):

```properties
min.insync.replicas = 2
replication.factor = 3
replica.lag.time.max.ms = 10000   # 10 seconds
```

This combination gives you:

- ✓ Need at least 2 brokers alive and in-sync
- ✓ If only 1 broker left → partition unavailable → loud error
- ✓ Zero silent data loss
- ✓ Safe, reliable Kafka

**At a Glance**

- Leader monitors followers
- Out-of-sync → remove from ISR
- ISR defines who must confirm for ack = all
- ack = 0 → fastest, risky
- ack = 1 → balanced
- ack = all → safest
- `min.insync.replicas` prevents silent data loss
- Use RF = 3 + `min.insync.replicas = 2` in production

---

## 17. How ordering is maintained in Kafka?

Kafka provides ordering guarantees, but there are rules and limits.

### 1. The Golden Rule of Ordering

Ordering is guaranteed **ONLY** within a **single partition**.
There is **NO** ordering guarantee across **different partitions**.

> **Rule:** Same partition → ordered. Different partition → no order.

### 2. Why ordering holds inside a partition?

1. Each partition has exactly one Leader at a time.
2. All writes go to that Leader only.
3. The leader appends records to its log in the exact order it receives them.
4. Each record gets a monotonically increasing offset.
5. Followers (replicas) replicate in the same order from the leader.
6. Consumers read in order of offsets (0, 1, 2, 3, …).

Because offset order is **total order** → ordering is preserved.

All replicas have the same order. A consumer reading will see A, B, C, D, E, F in this exact order.

![Partition Ordering Replication Animated](partition-ordering-replication-animated.svg)

### 3. Producer side — how to keep order?

> **Important:** If multiple producers send to the same partition concurrently → order can break.

Kafka ensures order if:

- Use one producer per partition
  **OR**
- Use one Kafka producer instance and let it send sequentially.

Producer settings that help:

- `acks = all`
- `retries > 0`
- `max.in.flight.requests.per.connection ≤ 5` (very important for idempotence ordering)

**Example:** Two producers → same partition → order can break.

- Original send order: M1, M2, N1, N2
- But arrival order at leader (can be any interleaving): M1, N1, M2, N2 → **Order changed!**

![Producer Interleaving Animated](producer-interleaving-animated.svg)

### 4. Consumer side — how Kafka maintains order?

- Consumer reads from one partition at a time.
- It always fetches records in increasing offset order.
- Even if consumer crashes and restarts → it resumes from last committed offset → no reordering.

> **Key point:** Kafka never reorders records. It only appends. Consumers read in offset order. So order is natural.

### 5. What about multiple partitions?

Across partitions → no global ordering.
If you need global order, use only 1 partition (but you lose parallelism and scalability).

![Multi Partition No Global Order Animated](multi-partition-no-global-order-animated.svg)

> No order across A\*, B\*, C\*. Consumers may see: A0, B0, C0, A1, C1, B1, C2, A2, C3 … → **No global order!**

### 6. Exactly-Once & Ordering

- Enable Idempotence → prevents duplicates.
- Use transactions → keeps atomicity.
- Idempotence + in-order retries ensure ordering is not broken during retries.

**Recommended Producer Config (for ordering + safety):**

```properties
acks = all
enable.idempotence = true                        # default in recent Kafka
max.in.flight.requests.per.connection <= 5
retries = infinite (or large)
transactional.id = my-transaction-id             # if using transactions
# (the original diagram wrote this as "enable.transactional.id"; the real property is transactional.id)
```

### Summary

- Kafka guarantees order within a partition.
- Kafka does NOT guarantee order across partitions.
- Leader appends in order → offset gives total order.
- Consumers read in offset order → order preserved.
- Use single producer or idempotence settings to keep order during retries.

> **Remember:** Ordering = Partition + Offset.
> Same Partition → Ordered. Different Partition → No Order.
