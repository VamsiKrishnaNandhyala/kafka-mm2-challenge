/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 */
package com.challenge.producer;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Factory responsible for constructing {@link CommitLogEvent} instances with a
 * fresh {@link UUID} {@code event_id} and the current wall-clock timestamp.
 */
public final class EventFactory {

    private static final String[] EVENT_TYPES = {
        "ACCOUNT_CREATED",
        "ACCOUNT_UPDATED",
        "TRANSACTION_POSTED",
        "BALANCE_ADJUSTED",
        "ACCOUNT_CLOSED"
    };

    private final String source;

    public EventFactory(String source) {
        this.source = source;
    }

    /**
     * Build a new commit-log event.
     *
     * @param sequence monotonically increasing sequence for the current run
     * @return a fully populated {@link CommitLogEvent}
     */
    public CommitLogEvent create(long sequence) {
        String eventId = UUID.randomUUID().toString();
        long timestamp = System.currentTimeMillis();
        String eventType = EVENT_TYPES[(int) (sequence % EVENT_TYPES.length)];

        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("account_id", "ACC-" + (100000 + ThreadLocalRandom.current().nextInt(900000)));
        payload.put("amount", Math.round(ThreadLocalRandom.current().nextDouble(1.0, 10000.0) * 100.0) / 100.0);
        payload.put("currency", "USD");
        payload.put("region", source);

        return new CommitLogEvent(eventId, eventType, timestamp, sequence, source, payload);
    }
}
