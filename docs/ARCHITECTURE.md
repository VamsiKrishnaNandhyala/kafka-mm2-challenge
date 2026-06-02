# Architecture

## System Diagram

```mermaid
flowchart LR
    subgraph PRIMARY["Primary Kafka (source)<br/>KRaft single-node :9092 / :19092"]
        PT["topic: commit-log"]
    end

    subgraph STANDBY["Standby Kafka (target)<br/>KRaft single-node :9094 / :19094"]
        ST["topic: commit-log<br/>(IdentityReplicationPolicy)"]
    end

    subgraph PROD["Commit Log Producer (CLI)"]
        P["producer --count N<br/>JSON events:<br/>event_id (UUID), timestamp,<br/>sequence, payload"]
    end

    subgraph MM2["Enhanced MirrorMaker 2"]
        MST["MirrorSourceTask<br/>(patched)"]
        RG["ReplicationGuard"]
        TD["TruncationDetector<br/>(Feature 1)"]
        TR["TopicResetRecovery<br/>(Feature 2)"]
        MST --> RG
        RG --> TD
        RG --> TR
    end

    P -->|produce JSON| PT
    PT -->|poll| MST
    MST -->|produce replicated records| ST

    TD -. "offset < earliest<br/>=> DATA LOSS, throw, fail fast" .-> X((Fail Fast))
    TR -. "offset > logEnd<br/>=> seek earliest, resume" .-> PT
```

## Offset-classification logic

For each assigned source partition, before the first `poll()`:

```mermaid
flowchart TD
    A["resumeOffset (committed)"] --> B{"resumeOffset > logEnd?"}
    B -- yes --> C["TOPIC_RESET<br/>seek to earliest, resume"]
    B -- no --> D{"resumeOffset < earliest?"}
    D -- yes --> E["TRUNCATED<br/>log SLF4J error + throw<br/>TruncationDetectedException"]
    D -- no --> F["HEALTHY<br/>seek to resumeOffset"]
```

## Component responsibilities

| Component | Responsibility |
|-----------|----------------|
| `primary-kafka` | Source cluster receiving producer traffic. |
| `standby-kafka` | Target cluster receiving replicated records. |
| `producer` | Generates valid JSON commit-log events (`producer --count N`). |
| `mirrormaker2` | Patched MM2 with truncation detection + topic-reset recovery. |
| `ReplicationGuard` | Single integration point invoked from `MirrorSourceTask`. |
| `TruncationDetector` | Classifies HEALTHY / TOPIC_RESET / TRUNCATED via offset math. |
| `TopicResetRecovery` | Seeks to earliest and logs the recovery event. |
