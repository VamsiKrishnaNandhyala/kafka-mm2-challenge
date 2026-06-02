# Kafka Data Replication Challenge — Project Overview

**Enhanced MirrorMaker 2 on Apache Kafka 4.0.0**

This document is a self-contained walkthrough of the project: what it does, how
it is built, how to run it, and what each test proves. Hand this to a reviewer
along with the source folder and they will be able to understand and run
everything in a few minutes.

---

## 1. What this project is

A cross-cluster Kafka data-replication system. Records produced to a **Primary**
Kafka cluster are continuously copied to a **Standby** Kafka cluster by a
customized **MirrorMaker 2** (MM2). On top of stock MM2, two safety features
were added:

- **Feature 1 — Log Truncation Detection.** If data on the source is deleted by
  retention *before* MM2 manages to copy it, MM2 detects the gap, logs a clear
  error, and **fails fast** instead of silently producing an incomplete copy.
- **Feature 2 — Topic Reset Recovery.** If the source topic is deleted and
  recreated, MM2 detects this, logs a recovery event, **automatically rewinds to
  the start** of the new topic, and resumes replication with no manual action.

Everything runs in Docker, so a reviewer needs only Docker Desktop — no Java or
Kafka install required.

---

## 2. The four running services

| Service | Role |
|---------|------|
| **primary-kafka** | Source cluster. Receives all produced events. |
| **standby-kafka** | Target cluster. Receives the replicated copy. |
| **mirrormaker2** | The enhanced replicator (the heart of the project). |
| **producer** | A small Java CLI that generates realistic JSON events. |

Both Kafka clusters run in **KRaft mode** (no ZooKeeper), matching Kafka 4.0.0.

---

## 3. How the data flows

```
  producer  ──▶  PRIMARY Kafka  ──▶  MirrorMaker 2  ──▶  STANDBY Kafka
   (JSON)        (commit-log)        (+ 2 features)       (commit-log)
```

Each event the producer creates is valid JSON, for example:

```json
{
  "event_id": "455b1b20-53e5-4e48-9d39-277f82e773f4",
  "event_type": "ACCOUNT_CREATED",
  "timestamp": 1780383000553,
  "sequence": 0,
  "source": "primary",
  "payload": { "account_id": "ACC-962893", "amount": 2201.28, "currency": "USD", "region": "primary" }
}
```

- `event_id` is a unique UUID and is also used as the Kafka record key.
- `timestamp` is the current time in epoch milliseconds.
- `sequence` increments per run; `payload` carries example business fields.

When replication is working, **the exact same records appear on both clusters** —
this is the core thing the demo proves.

---

## 4. How the two features work (in plain terms)

Before MM2 starts copying a partition, it looks at three numbers on the source:
where it wants to resume (`resumeOffset`), the earliest record still kept
(`earliest`), and the latest record (`logEnd`).

- If `resumeOffset` is **below `earliest`** → the records in between were deleted
  by retention and are gone forever → **TRUNCATION** → log an error and stop
  (fail fast). Letting it continue would create a silently incomplete copy.
- If `resumeOffset` is **above `logEnd`** → the log is shorter than what was
  already read, which only happens when the topic was recreated → **TOPIC RESET**
  → rewind to the earliest offset and keep going.
- Otherwise → **HEALTHY** → resume normally.

This logic lives in a tiny add-on module (`ReplicationGuard` and helpers) and is
wired into Kafka with a ~12-line change to one file (`MirrorSourceTask.java`),
well under the 500-line limit set by the challenge.

---

## 5. How it is built

Two Docker images are built from source during `up`:

- **producer image** — builds the Java producer (`producer --count N`).
- **mirrormaker2 image** — builds the enhancement module, drops it onto the
  official `apache/kafka:4.0.0` image, and launches MM2 with it on the classpath.

No local toolchain is needed; the build happens inside Docker.

---

## 6. How to run it (reviewer steps)

**Prerequisite:** Docker Desktop installed and running.

```bash
# 1. Enter the project folder
cd kafka-mm2-challenge

# 2. Start everything (first run builds images; takes a few minutes)
docker compose -f docker/docker-compose.yml up -d

# 3. Confirm all four services are up
docker compose -f docker/docker-compose.yml ps

# 4. Produce 500 events into the primary cluster
docker compose -f docker/docker-compose.yml exec producer producer --count 500

# 5. Read 5 records from PRIMARY
docker compose -f docker/docker-compose.yml exec primary-kafka \
  /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server primary-kafka:19092 --topic commit-log \
  --from-beginning --max-messages 5 --timeout-ms 5000

# 6. Read 5 records from STANDBY — they should be identical
docker compose -f docker/docker-compose.yml exec standby-kafka \
  /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server standby-kafka:19094 --topic commit-log \
  --from-beginning --max-messages 5 --timeout-ms 5000
```

If steps 5 and 6 show the **same JSON records**, replication is verified.

**Stop everything:**

```bash
docker compose -f docker/docker-compose.yml down
```

---

## 7. One-command full demo (all three scenarios)

```bash
bash scripts/run_challenge.sh
```

This automatically runs and reports PASS/FAIL for:

1. **Normal replication** — produces events and confirms the standby catches up.
2. **Log truncation** — forces retention to delete source data and confirms MM2
   logs a data-loss error and fails fast.
3. **Topic reset** — deletes and recreates the source topic and confirms MM2
   logs a recovery event and resumes automatically.

---

## 8. What was demonstrated

| Capability | Evidence |
|------------|----------|
| Two independent Kafka 4.0.0 clusters | `docker compose ps` shows both healthy |
| Valid JSON event generation | Producer log: "Produced 500 / 500 events" |
| Cross-cluster replication | Same records on primary and standby |
| Truncation detection (fail fast) | MM2 logs a data-loss error and stops |
| Topic-reset recovery (auto-resume) | MM2 logs recovery and continues |

---

## 9. Where to look in the source

| Folder | Contents |
|--------|----------|
| `producer/` | Java CLI that creates the JSON events |
| `mm2-enhancements/` | The two features (`ReplicationGuard` + helpers) and unit tests |
| `kafka-patches/` | The exact change applied to Kafka's `MirrorSourceTask.java`, with before/after |
| `docker/` | `docker-compose.yml`, both Dockerfiles, MM2 config |
| `scripts/` | `run_challenge.sh` (full demo) and `verify.sh` (manual checks) |
| `docs/` | Architecture diagram, design rationale, AI-usage notes |
| `README.md` | Full build/run/Docker Hub/GitHub instructions |

---

## 10. Notes

- First `up` is slower because it downloads `apache/kafka:4.0.0` and builds the
  two images; later runs are fast.
- On Apple Silicon Macs the official Kafka image runs fine under emulation; a
  platform note may appear and can be ignored.
- The unit tests can be run locally (if Java 17 + Maven are installed) with
  `cd producer && mvn test` and `cd mm2-enhancements && mvn test`; otherwise the
  Docker build and the demo script are sufficient to validate everything.
