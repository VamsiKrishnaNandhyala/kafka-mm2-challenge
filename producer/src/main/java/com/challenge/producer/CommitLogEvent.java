/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 */
package com.challenge.producer;

import com.fasterxml.jackson.annotation.JsonProperty;

import java.util.Map;

/**
 * Immutable representation of a single commit-log event.
 *
 * <p>The event is serialized to JSON before being published to Kafka. Each event
 * carries a globally unique {@code event_id}, an epoch-millis {@code timestamp},
 * a monotonically increasing {@code sequence} number (per producer run) and an
 * arbitrary {@code payload} map.</p>
 */
public final class CommitLogEvent {

    @JsonProperty("event_id")
    private final String eventId;

    @JsonProperty("event_type")
    private final String eventType;

    @JsonProperty("timestamp")
    private final long timestamp;

    @JsonProperty("sequence")
    private final long sequence;

    @JsonProperty("source")
    private final String source;

    @JsonProperty("payload")
    private final Map<String, Object> payload;

    public CommitLogEvent(String eventId,
                          String eventType,
                          long timestamp,
                          long sequence,
                          String source,
                          Map<String, Object> payload) {
        this.eventId = eventId;
        this.eventType = eventType;
        this.timestamp = timestamp;
        this.sequence = sequence;
        this.source = source;
        this.payload = payload;
    }

    public String getEventId() {
        return eventId;
    }

    public String getEventType() {
        return eventType;
    }

    public long getTimestamp() {
        return timestamp;
    }

    public long getSequence() {
        return sequence;
    }

    public String getSource() {
        return source;
    }

    public Map<String, Object> getPayload() {
        return payload;
    }

    @Override
    public String toString() {
        return "CommitLogEvent{"
                + "eventId='" + eventId + '\''
                + ", eventType='" + eventType + '\''
                + ", timestamp=" + timestamp
                + ", sequence=" + sequence
                + ", source='" + source + '\''
                + ", payload=" + payload
                + '}';
    }
}
