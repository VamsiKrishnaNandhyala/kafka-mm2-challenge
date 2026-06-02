# Design Rationale

## Goals

1. Detect, log, and **fail fast** when source data is lost to retention before
   MirrorMaker 2 can replicate it (Feature 1).
2. Detect a source topic that was **deleted and recreated**, automatically seek
   to the earliest offset, and **resume replication** without operator action
   (Feature 2).
3. Keep the change to the upstream Apache Kafka tree minimal (< 500 LOC) and
   easily reversible.

## Why the logic lives in a separate module

Putting the feature logic in `mm2-enhancements`
(`org.apache.kafka.connect.mirror.ReplicationGuard` and helpers) instead of
inlining it into Kafka's source gives three benefits:

* **Tiny Kafka diff.** The patch to `MirrorSourceTask.java` is ~12 added lines —
  one field, one constructor call, one method call. Easy to review and to rebase
  onto a new Kafka release.
* **Unit-testable in isolation.** The classifier is pure offset arithmetic over a
  mockable `Consumer`, so the feature is covered by fast unit tests
  (`ReplicationGuardTest`) without spinning up brokers.
* **Same package, no reflection.** The helpers share the
  `org.apache.kafka.connect.mirror` package, so `MirrorSourceTask` calls them
  directly with no visibility hacks.

## Why `MirrorSourceTask.initializeConsumer`

`MirrorSourceTask` owns the source consumer and performs the `loadOffsets()` →
`seek()` sequence at startup. That seek loop is the exact moment MM2 decides
where to resume on the source, which is precisely where a stale/invalid offset
must be validated. Validating there means:

* truncation is caught **before** any divergent record is produced to the target;
* topic-reset recovery happens **before** the first poll, so no poll ever fails
  with `OffsetOutOfRangeException`.

## Classification by offset arithmetic

Let `earliest` and `logEnd` be the source partition's begin/end offsets and
`resumeOffset` the committed position MM2 wants to resume from:

* `resumeOffset > logEnd` → the source log is **shorter** than what we already
  consumed. The only way that happens is recreation of the topic ⇒ **TOPIC_RESET**.
* `resumeOffset < earliest` → the records between `resumeOffset` and `earliest`
  have been **deleted by retention** before replication ⇒ **TRUNCATED** (data loss).
* otherwise → **HEALTHY**.

This is O(1) per partition and uses only `beginningOffsets`/`endOffsets`, which
MM2's consumer can already call cheaply.

## Fail-fast vs. auto-recover

The two anomalies are treated differently on purpose:

* **Truncation is unrecoverable.** Silently skipping the gap would produce a
  replica that is missing committed records — a correctness violation worse than
  an outage. So we log a detailed SLF4J `error` and throw
  `TruncationDetectedException`, which the Connect runtime turns into a failed
  task. An operator must intervene (e.g. reseed the target, fix retention).
* **Topic reset is recoverable.** A recreated topic is a legitimate new lineage.
  Seeking to earliest and resuming is the correct, safe behaviour; we log it at
  `info` for the audit trail.

## Producer design choices

* `event_id` is a `UUID` and is also used as the **record key** so all events for
  an id are colocated on one partition, keeping ordering deterministic for
  verification.
* Idempotent producer (`enable.idempotence=true`, `acks=all`) guarantees no
  duplicates and no silent loss on the source side, so any gap observed at the
  target is attributable to the replication path, not the producer.
* Synchronous send (await each ack) makes offsets deterministic for the
  verification scripts.

## Trade-offs / limitations

* The single-node KRaft clusters use replication factor 1 (demo sizing); the
  feature logic is RF-independent.
* The truncation test forces retention deletion via topic configs; in production,
  the same code path triggers naturally when consumers lag past retention.
* Detection runs at consumer initialization (startup / rebalance). A continuous
  in-poll check could be added but is unnecessary for the challenge scenarios and
  would add per-poll overhead.
