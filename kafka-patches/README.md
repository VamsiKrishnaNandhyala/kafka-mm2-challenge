# Apache Kafka 4.0.0 — MirrorMaker 2 Patch

This directory contains the exact source modifications applied to Apache Kafka
`v4.0.0` to integrate the two replication-safety features into MirrorMaker 2.

* **Feature 1 — Log Truncation Detection** (fail fast on data loss)
* **Feature 2 — Topic Reset Recovery** (auto-seek to earliest and resume)

The logic lives in the standalone `mm2-enhancements` module
(`org.apache.kafka.connect.mirror.ReplicationGuard` and friends) so that the
footprint inside the Kafka tree is tiny. The Kafka-side change is limited to
**one file** and **well under 500 LOC** (the net diff is ~70 lines).

---

## File requiring modification

```
connect/mirror/src/main/java/org/apache/kafka/connect/mirror/MirrorSourceTask.java
```

### Why this file

`MirrorSourceTask` is the Connect `SourceTask` that actually polls records from
the **source** cluster and hands them to the Connect runtime to be produced to
the **target** cluster. It owns the source `KafkaConsumer` and the
`loadOffsets()` / `poll()` lifecycle, so it is the single correct place to:

1. read the committed resume offsets (`loadOffsets`),
2. compare them against the live begin/end offsets of the source partitions,
3. either fail fast (truncation) or seek-to-earliest (topic reset)

before the first `poll()` returns records.

---

## Modification strategy

1. Add one field: a `ReplicationGuard` instance built from the task's existing
   source `consumer`.
2. In `initializeConsumer()` (right after `consumer.assign(...)` and the existing
   `loadOffsets()` seek loop), iterate the assigned partitions and call
   `guard.guard(tp, position)`.
   * `HEALTHY`  → nothing changes.
   * `TOPIC_RESET` → guard already called `consumer.seek(tp, earliest)`; we adopt
     the returned offset.
   * `TRUNCATED` → guard throws `TruncationDetectedException`, which propagates
     out of the task and the Connect runtime fails the task (fail fast).

This keeps the change additive and reversible, and reuses the consumer that
`MirrorSourceTask` already manages.

---

## Before / After

### BEFORE — `MirrorSourceTask.java` (abridged, upstream 4.0.0)

```java
    private void initializeConsumer(Set<TopicPartition> taskTopicPartitions) {
        Map<TopicPartition, Long> topicPartitionOffsets = loadOffsets(taskTopicPartitions);
        consumer.assign(topicPartitionOffsets.keySet());
        log.info("Starting with {} previously uncommitted partitions.",
                topicPartitionOffsets.entrySet().stream()
                        .filter(x -> x.getValue() == 0L).count());

        topicPartitionOffsets.forEach((topicPartition, offset) -> {
            log.trace("Seeking to offset {} for topic partition {}", offset, topicPartition);
            consumer.seek(topicPartition, offset);
        });
    }
```

### AFTER — `MirrorSourceTask.java` (patched)

```java
    // NEW: replication-safety guard (Feature 1 + Feature 2)
    private ReplicationGuard replicationGuard;

    private void initializeConsumer(Set<TopicPartition> taskTopicPartitions) {
        Map<TopicPartition, Long> topicPartitionOffsets = loadOffsets(taskTopicPartitions);
        consumer.assign(topicPartitionOffsets.keySet());
        log.info("Starting with {} previously uncommitted partitions.",
                topicPartitionOffsets.entrySet().stream()
                        .filter(x -> x.getValue() == 0L).count());

        // NEW: build the guard from the source consumer this task already owns.
        replicationGuard = new ReplicationGuard(consumer);

        topicPartitionOffsets.forEach((topicPartition, offset) -> {
            // NEW: validate the resume offset before seeking.
            //  - throws TruncationDetectedException on irrecoverable data loss
            //    (fail fast),
            //  - seeks to earliest and returns the new offset on topic reset,
            //  - returns the original offset when healthy.
            long safeOffset = replicationGuard.guard(topicPartition, offset);
            log.trace("Seeking to offset {} for topic partition {}", safeOffset, topicPartition);
            consumer.seek(topicPartition, safeOffset);
        });
    }
```

### Import added near the top of the file

```java
import org.apache.kafka.connect.mirror.ReplicationGuard;
```

(`ReplicationGuard` lives in the same `org.apache.kafka.connect.mirror` package,
so the import is only required if the helper classes are packaged in a separate
jar, as they are in this repository.)

---

## Applying the patch

```bash
# from the root of an apache/kafka v4.0.0 checkout
git apply /path/to/kafka-patches/mirror-source-task.patch

# add the enhancement sources to the connect-mirror module, or place
# mm2-enhancements-1.0.0.jar on the MirrorMaker 2 classpath (this repo's
# Docker image does the latter).
```

The unified diff is provided as `mirror-source-task.patch` in this directory.
