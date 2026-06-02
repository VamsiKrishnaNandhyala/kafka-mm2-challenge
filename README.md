# Kafka Data Replication Challenge — Enhanced MirrorMaker 2

Production-ready solution for a cross-cluster Kafka replication challenge built on
**Apache Kafka 4.0.0** (KRaft mode). It adds two safety features to
**MirrorMaker 2** and ships a JSON commit-log producer, a fully Dockerized
two-cluster environment, and one-command automation for all three test scenarios.

| Deliverable | Location |
|-------------|----------|
| Kafka fork patch (MM2) | [`kafka-patches/`](kafka-patches/) |
| Commit-log producer (Java CLI) | [`producer/`](producer/) |
| MM2 enhancements (Features 1 & 2) | [`mm2-enhancements/`](mm2-enhancements/) |
| Docker environment | [`docker/`](docker/) |
| Automation & verification | [`scripts/`](scripts/) |
| Architecture / design / AI usage | [`docs/`](docs/) |

## Features

- **Feature 1 — Log Truncation Detection.** Detects source offset gaps / data lost
  to retention, logs a detailed SLF4J error, throws `TruncationDetectedException`,
  and fails the task fast (no divergent replica).
- **Feature 2 — Topic Reset Recovery.** Detects a deleted-and-recreated source
  topic, logs a recovery event, automatically seeks to the earliest offset, and
  resumes replication.

Both features are implemented in a small standalone module and wired into Kafka
via a **~12-line additive patch** to `MirrorSourceTask.java` (well under the
500-LOC limit). See [`kafka-patches/README.md`](kafka-patches/README.md).

## Architecture

See [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) for full diagrams. In short:

```
producer --count N  ──▶  Primary Kafka (commit-log)
                              │  poll
                              ▼
                     Enhanced MirrorMaker 2
                     (ReplicationGuard:
                      TruncationDetector + TopicResetRecovery)
                              │  replicate
                              ▼
                     Standby Kafka (commit-log)
```

## Repository layout

```
kafka-mm2-challenge/
├── README.md
├── LICENSE
├── .gitignore
├── kafka-patches/
│   ├── README.md                     # files modified + strategy + before/after
│   └── mirror-source-task.patch      # unified diff against apache/kafka 4.0.0
├── producer/
│   ├── pom.xml
│   └── src/
│       ├── main/java/com/challenge/producer/
│       │   ├── ProducerCli.java
│       │   ├── CommitLogProducer.java
│       │   ├── EventFactory.java
│       │   └── CommitLogEvent.java
│       ├── main/resources/simplelogger.properties
│       └── test/java/com/challenge/producer/CommitLogProducerTest.java
├── mm2-enhancements/
│   ├── pom.xml
│   └── src/
│       ├── main/java/org/apache/kafka/connect/mirror/
│       │   ├── ReplicationGuard.java
│       │   ├── TruncationDetector.java
│       │   ├── TopicResetRecovery.java
│       │   └── TruncationDetectedException.java
│       ├── main/resources/simplelogger.properties
│       └── test/java/org/apache/kafka/connect/mirror/ReplicationGuardTest.java
├── docker/
│   ├── docker-compose.yml
│   ├── Dockerfile.mm2
│   ├── Dockerfile.producer
│   ├── mm2.properties
│   └── mm2-entrypoint.sh
├── scripts/
│   ├── run_challenge.sh              # full automation: 3 tests + summary
│   ├── verify.sh                     # manual verification helpers
│   ├── build.sh
│   └── lib.sh
└── docs/
    ├── ARCHITECTURE.md
    ├── DESIGN.md
    └── AI_USAGE.md
```

## Prerequisites

- Docker Engine 24+ and Docker Compose v2
- (Optional, for local builds/tests) JDK 17 and Maven 3.9+

## Build

```bash
# Build both jars and both Docker images.
./scripts/build.sh

# Or build images only:
docker compose -f docker/docker-compose.yml build
```

Run unit tests locally:

```bash
( cd producer && mvn test )
( cd mm2-enhancements && mvn test )
```

## Run — one command

```bash
./scripts/run_challenge.sh
```

This brings up the stack and runs all three scenarios in order:

1. **Normal replication** — produces 200 events and verifies the standby catches up.
2. **Log truncation** — forces retention deletion and verifies MM2 logs a
   data-loss error and fails fast.
3. **Topic reset** — deletes/recreates the source topic and verifies MM2 logs a
   recovery event and resumes.

A PASS/FAIL summary is printed at the end. Useful flags:

```bash
./scripts/run_challenge.sh --no-build   # skip image build
./scripts/run_challenge.sh --keep-up    # leave the stack up for inspection
```

## Run — manual

```bash
# 1. Start the environment.
docker compose -f docker/docker-compose.yml up -d --wait primary-kafka standby-kafka
docker compose -f docker/docker-compose.yml up -d mirrormaker2 producer

# 2. Produce events.
docker compose -f docker/docker-compose.yml exec producer \
    producer --count 500 --bootstrap-server primary-kafka:19092 --topic commit-log

# 3. Verify.
./scripts/verify.sh counts    # primary vs standby message counts
./scripts/verify.sh sample    # read a few replicated records
./scripts/verify.sh logs      # show feature log lines
```

### Producer CLI

```
producer --count N
         [--bootstrap-server host:port]   # default $KAFKA_BOOTSTRAP_SERVERS or localhost:9092
         [--topic NAME]                    # default $KAFKA_TOPIC or commit-log
         [--source TAG]                    # region/source tag embedded in events
```

Each event is valid JSON, e.g.:

```json
{
  "event_id": "f0e1d2c3-4b5a-6789-0abc-def012345678",
  "event_type": "TRANSACTION_POSTED",
  "timestamp": 1733097600123,
  "sequence": 42,
  "source": "primary",
  "payload": { "account_id": "ACC-481234", "amount": 1234.56, "currency": "USD", "region": "primary" }
}
```

## Docker Hub push instructions

```bash
# Log in.
docker login

# Tag (replace <dockerhub-username>).
docker tag kafka-mm2-challenge/mirrormaker2:1.0.0 <dockerhub-username>/mm2-enhanced:1.0.0
docker tag kafka-mm2-challenge/producer:1.0.0     <dockerhub-username>/commit-log-producer:1.0.0

# Push.
docker push <dockerhub-username>/mm2-enhanced:1.0.0
docker push <dockerhub-username>/commit-log-producer:1.0.0
```

## GitHub PR instructions

This repo is a standalone deliverable. To upstream the MM2 change against
`apache/kafka`:

```bash
# 1. Fork apache/kafka on GitHub, then clone your fork.
git clone https://github.com/<you>/kafka.git && cd kafka
git checkout 4.0.0 -b mm2-truncation-and-reset-recovery

# 2. Apply the patch and add the enhancement sources to connect-mirror.
git apply /path/to/this-repo/kafka-patches/mirror-source-task.patch
cp /path/to/this-repo/mm2-enhancements/src/main/java/org/apache/kafka/connect/mirror/*.java \
   connect/mirror/src/main/java/org/apache/kafka/connect/mirror/

# 3. Build & test.
./gradlew :connect:mirror:compileJava :connect:mirror:test

# 4. Commit and open a PR.
git add -A
git commit -m "MINOR: MM2 truncation detection (fail fast) and topic-reset recovery"
git push origin mm2-truncation-and-reset-recovery
# Open a pull request from your fork branch to apache/kafka.
```

To publish *this* solution repo:

```bash
git init
git add -A
git commit -m "Kafka Data Replication Challenge: Enhanced MirrorMaker 2"
git branch -M main
git remote add origin https://github.com/<you>/kafka-mm2-challenge.git
git push -u origin main
```

## AI usage

See [`docs/AI_USAGE.md`](docs/AI_USAGE.md).

## License

Apache License 2.0 — see [`LICENSE`](LICENSE).
