# AI Usage Documentation

This project was developed with assistance from an AI coding assistant (Claude
by Anthropic). This document records how AI was used, in the interest of
transparency.

## How AI was used

- **Scaffolding & boilerplate.** Generating the Maven `pom.xml` files, the
  Dockerfiles, the `docker-compose.yml`, and the shell-script skeletons.
- **Feature implementation.** Drafting the `TruncationDetector`,
  `TopicResetRecovery`, `ReplicationGuard`, and `TruncationDetectedException`
  classes from the natural-language feature specification.
- **Kafka patch authoring.** Identifying `MirrorSourceTask.java` as the
  integration point and producing the unified diff / before-after.
- **Tests.** Generating the JUnit 5 unit tests for the producer and the
  enhancement logic (using `MockProducer` and Mockito).
- **Documentation.** Drafting this README, the architecture and design docs.

## Human review and responsibility

All AI-generated content was reviewed for correctness:

- Offset-classification logic was checked against Kafka's `beginningOffsets` /
  `endOffsets` semantics (begin = earliest retained, end = high-water mark).
- The Kafka patch targets the real `MirrorSourceTask#initializeConsumer` seek
  loop present in Apache Kafka 4.0.0's `connect-mirror` module.
- Docker images pin `apache/kafka:4.0.0` and use KRaft (no ZooKeeper), matching
  the required Kafka version.

## Verification

The repository is self-verifying: `scripts/run_challenge.sh` executes the three
scenarios and prints PASS/FAIL, and the Maven unit tests can be run with
`mvn test` in each module.
