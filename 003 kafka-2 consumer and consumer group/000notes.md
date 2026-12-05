One consumer of a consumer group can read from one partition as Consumer group has information that we have read till this offset ,This information is as per consumer group not as per consumer ,so if multiple consumers read from a consumer group then which offset will consumer group store.





`Within a single consumer group, partition assignments to consumers are mutually exclusive.`

or 

`intersection of  partitions assigned to  consumers of a consumer group is null`

![Why Consumer Group Partitions Are Mutually Exclusive](consumer-group-mutually-exclusive-animated.svg)

#### Why? (Why can't two consumers in the same group read the same partition?)

1. **Offsets are stored per Consumer Group, NOT per Consumer:**
   - Inside Kafka's internal `__consumer_offsets` topic, the committed offset key is **`(group_id, topic, partition)`** — there is **only one** offset value per partition for the entire group.
   - Example: `(group-A, orders, P0) → offset = 3`.
2. **Offset commit conflict (Ambiguity = Data Loss or Duplicates):**
   - Suppose `C1` (slow, at `offset 2`) and `C2` (fast, at `offset 5`) in `group-A` both read from `Partition 0`.
   - Which offset should `group-A` store?
     - If `group-A` saves `5` and `C1` crashes before finishing `2`, offsets `2, 3, 4` are **lost / skipped**.
     - If `C1` later overwrites the saved offset with `2` and a rebalance happens, offsets `2..5` are **re-read and duplicated**.
3. **Breaks per-partition ordering:**
   - If two consumers concurrently pull from `P0`, `C2` could finish message `5` before `C1` finishes message `2`, destroying Kafka's per-partition ordering guarantee.
4. **How it works cleanly instead:**
   - **Within one consumer group:** `Assigned(C1) ∩ Assigned(C2) = ∅` (disjoint / mutually exclusive). A single consumer *can* own multiple partitions (e.g., `C1 → {P0, P1}`), but a single partition is **never** shared by two consumers of the same group.
   - **Across different consumer groups:** `Group A` and `Group B` **can** read `Partition 0` at the same time because Kafka tracks `(group-A, orders, P0)` and `(group-B, orders, P0)` as completely separate offset entries.

### The 3 golden rules 

```
Rule 1 — consumers < partitions:
  2 consumers, 3 partitions → one consumer gets 2 partitions
  Works but unbalanced

Rule 2 — consumers = partitions:  ← IDEAL
  3 consumers, 3 partitions → each gets exactly 1
  Maximum parallelism, perfectly balanced

Rule 3 — consumers > partitions:  ← WASTEFUL
  4 consumers, 3 partitions → one consumer sits idle
  Never add more consumers than partitions
  Want more parallelism? Increase partitions instead
```



![Independent Consumer Group Offsets Animated](consumer-group-independent-offsets-animated.svg)

### Each Consumer Group Maintains Partition-Wise Offsets Independently

1. **Key Point:** A partition's offset is **NOT** stored globally for all consumers — it is stored **per Consumer Group, per Partition** inside Kafka's internal `__consumer_offsets` topic with key `(Consumer Group, Topic, Partition)`.
2. **Example (`Topic: Orders` with `P0, P1, P2`):**
   - **`Group-A` (`A1, A2`)** commits: `P0 → next offset 3` (read `0..2`), `P1 → next offset 5` (read `0..4`), `P2 → next offset 2` (read `0..1`).
   - **`Group-B` (`B1, B2, B3`)** reads the **same topic** independently and commits: `P0 → next offset 1`, `P1 → next offset 3`, `P2 → next offset 4`.
3. **Why this matters:**
   - Different applications (e.g., **Order Processing**, **Analytics**, **Reporting**) can read the exact same events at completely different speeds.
   - When `Group-A` commits `P0 = 3`, it has **zero effect** on `Group-B` (`P0 = 1`) — each group's progress and replay/rewind are completely isolated.








![alt text](image-4.png)

`consumer_offsets` is topic created by kafka internally!! `which has all the information of consumer group read from which partition and which offset.



This is also why Kafka consumers are **stateless** — they don't need to remember where they were. Kafka remembers for them, per group, per partition.


![alt text](image-21.png)

now our consumer crashed and
a new consumer comes up and reading from same partition as before ,now where did it start?

so it do 

val=hash(group_id)% (Consumer_offsets.num_of_partitons)

this val is partititon number of consumer_offset group where it will go and see where it need to read.

Broker maintains a map of topic ,paritition combined as key and offset as value. so consumer get that offset from map and start reading from there  


![alt text](image-22.png)









![alt text](image-7.png)

Consumer also public offset it comiited to `__consumer_offsets` group.

 When a consumer reads an event, Kafka doesn't automatically mark it as "done" — you have to **commit** the offset to tell Kafka "I have successfully processed up to here." The strategy you choose decides **when** that commit happens.  




Kafka cluster is a group of Brokers working together to provide: 
 

- Scalability : distribute load across multiple servers 

- Fault tolerance: continue operation even if Brokers fails 

- High availability: No single point of failure. 



![alt text](image-12.png)

![alt text](image-8.png)

See for each partition we have one leader and other are followers.Let us see Replication factor

![alt text](image-13.png)

We need to know which broker hosts the partition leader

![alt text](image-14.png)
Followers never serve writes, Only serve reads


## Kafka Rebalancing — Explained

### 1) What is Rebalancing & Why is it Needed?

- **Rebalancing** is the process of **re-assigning partitions** to consumers inside a consumer group whenever the group's membership or the topic's partition count changes.
- **Goal:** Keep partitions distributed fairly across active consumers and provide **fault tolerance** (no partition is left unconsumed if a consumer dies).

#### When does Rebalancing happen?
1. **A new consumer joins** the group.
2. **A consumer leaves** the group (clean shutdown).
3. **A consumer crashes** or becomes unreachable (`session.timeout.ms` expires).
4. **Number of partitions** in the topic changes (e.g., topic scaled up).
5. **Triggered manually** (rare).

---

### 2) Rebalancing Scenarios (`Topic: Orders`, `P0..P5`, Group `G1`)

Initial balanced setup: **`C1 → {P0, P1}`**, **`C2 → {P2, P3}`**, **`C3 → {P4, P5}`**

![Kafka Rebalancing Scenarios Animated](rebalancing-scenarios-animated.svg)

- **Scenario A — New consumer joins (`C4` joins):** `P5` is moved from `C3` to `C4` so all 4 consumers share the load (`C1:{P0,P1}`, `C2:{P2,P3}`, `C3:{P4}`, `C4:{P5}`).
- **Scenario B — Consumer leaves cleanly (`C2` leaves):** `C2`'s partitions (`P2, P3`) are redistributed to the remaining consumers (`C1:{P0,P1,P2}`, `C3:{P3,P4,P5}`).
- **Scenario C — Consumer crashes (`C3` dies):** Once `session.timeout.ms` expires, the Coordinator marks `C3` dead and reassigns `P4` and `P5` to `C1` and `C2` (`C1:{P0,P1,P4}`, `C2:{P2,P3,P5}`), resuming from the last committed offsets.

---

### 3) What Happens During a Rebalance? (5-Step Lifecycle)

![Kafka Rebalancing 5-Step Lifecycle Animated](rebalancing-lifecycle-steps-animated.svg)

1. **Detect Change:** The Group Coordinator notices a membership or partition change.
2. **Stop the World (Pause):** Consumers stop fetching new records and commit any in-flight offsets.
3. **Revoke Partitions:** The Coordinator tells consumers to release their current partitions.
4. **Re-assign Partitions:** A new partition assignment map is calculated and sent to active consumers.
5. **Resume:** Consumers fetch the latest committed offsets for their new partitions and resume reading.

> **Important Points:**
> - **Short pause:** During Steps 2–4, consumption pauses briefly — this is why frequent rebalances hurt latency.
> - **Don't over-provision consumers:** If `consumers > partitions`, extra consumers simply sit idle.
> - **Static membership (`group.instance.id`):** Prevents unnecessary rebalances during brief consumer restarts.
> - **Tune timeouts & commits:** Configure `session.timeout.ms` and `heartbeat.interval.ms` carefully, and commit offsets cleanly before rebalance to avoid duplicates.







