/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 */
package com.challenge.producer;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;
import java.util.concurrent.Future;

/**
 * Core producer that emits {@code count} commit-log events to a Kafka topic.
 *
 * <p>Events are serialized as JSON. The {@code event_id} is used as the record
 * key to guarantee that all events for the same id land on the same partition,
 * which keeps ordering deterministic for replication verification.</p>
 */
public final class CommitLogProducer implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(CommitLogProducer.class);

    private final Producer<String, String> producer;
    private final ObjectMapper objectMapper;
    private final EventFactory eventFactory;
    private final String topic;

    public CommitLogProducer(String bootstrapServers, String topic, String source) {
        this(buildProducer(bootstrapServers), topic, source);
    }

    CommitLogProducer(Producer<String, String> producer, String topic, String source) {
        this.producer = producer;
        this.topic = topic;
        this.objectMapper = new ObjectMapper();
        this.eventFactory = new EventFactory(source);
    }

    private static Producer<String, String> buildProducer(String bootstrapServers) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        props.put(ProducerConfig.RETRIES_CONFIG, Integer.MAX_VALUE);
        props.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5);
        props.put(ProducerConfig.LINGER_MS_CONFIG, 5);
        props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "lz4");
        props.put(ProducerConfig.CLIENT_ID_CONFIG, "commit-log-producer");
        return new KafkaProducer<>(props);
    }

    /**
     * Produce {@code count} events synchronously (waiting for each ack so the
     * verification scripts observe deterministic offsets).
     *
     * @param count number of events to produce
     * @return number of successfully acknowledged events
     */
    public long produce(long count) {
        long acked = 0;
        for (long i = 0; i < count; i++) {
            CommitLogEvent event = eventFactory.create(i);
            final String value;
            try {
                value = objectMapper.writeValueAsString(event);
            } catch (Exception e) {
                LOG.error("Failed to serialize event sequence={}", i, e);
                throw new IllegalStateException("Event serialization failed", e);
            }

            ProducerRecord<String, String> record =
                    new ProducerRecord<>(topic, event.getEventId(), value);
            try {
                Future<RecordMetadata> future = producer.send(record);
                RecordMetadata md = future.get();
                acked++;
                if (LOG.isDebugEnabled()) {
                    LOG.debug("Produced event_id={} -> {}-{}@{}",
                            event.getEventId(), md.topic(), md.partition(), md.offset());
                }
            } catch (Exception e) {
                LOG.error("Failed to produce event_id={} sequence={}", event.getEventId(), i, e);
                throw new IllegalStateException("Event production failed", e);
            }
        }
        producer.flush();
        LOG.info("Produced {} / {} events to topic '{}'", acked, count, topic);
        return acked;
    }

    @Override
    public void close() {
        producer.close();
    }
}
