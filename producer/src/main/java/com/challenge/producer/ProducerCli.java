/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 */
package com.challenge.producer;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import picocli.CommandLine;
import picocli.CommandLine.Command;
import picocli.CommandLine.Option;

import java.util.concurrent.Callable;

/**
 * Command-line entry point for the commit-log producer.
 *
 * <p>Usage:</p>
 * <pre>
 *   producer --count 1000
 *   producer --count 1000 --bootstrap-server kafka:9092 --topic commit-log
 * </pre>
 */
@Command(
        name = "producer",
        mixinStandardHelpOptions = true,
        version = "commit-log-producer 1.0.0",
        description = "Generates valid JSON commit-log events and publishes them to Kafka."
)
public final class ProducerCli implements Callable<Integer> {

    private static final Logger LOG = LoggerFactory.getLogger(ProducerCli.class);

    @Option(
            names = {"-n", "--count"},
            required = true,
            description = "Number of events to produce."
    )
    private long count;

    @Option(
            names = {"-b", "--bootstrap-server", "--bootstrap-servers"},
            defaultValue = "${env:KAFKA_BOOTSTRAP_SERVERS:-localhost:9092}",
            description = "Kafka bootstrap server(s). Default: ${DEFAULT-VALUE}"
    )
    private String bootstrapServers;

    @Option(
            names = {"-t", "--topic"},
            defaultValue = "${env:KAFKA_TOPIC:-commit-log}",
            description = "Destination topic. Default: ${DEFAULT-VALUE}"
    )
    private String topic;

    @Option(
            names = {"-s", "--source"},
            defaultValue = "${env:PRODUCER_SOURCE:-primary}",
            description = "Logical source/region tag embedded in each event. Default: ${DEFAULT-VALUE}"
    )
    private String source;

    @Override
    public Integer call() {
        if (count <= 0) {
            LOG.error("--count must be a positive integer (got {})", count);
            return CommandLine.ExitCode.USAGE;
        }

        LOG.info("Starting commit-log producer: count={} bootstrap='{}' topic='{}' source='{}'",
                count, bootstrapServers, topic, source);

        try (CommitLogProducer producer =
                     new CommitLogProducer(bootstrapServers, topic, source)) {
            long acked = producer.produce(count);
            if (acked != count) {
                LOG.error("Only {} of {} events were acknowledged", acked, count);
                return CommandLine.ExitCode.SOFTWARE;
            }
            LOG.info("Successfully produced {} events.", acked);
            return CommandLine.ExitCode.OK;
        } catch (Exception e) {
            LOG.error("Producer run failed", e);
            return CommandLine.ExitCode.SOFTWARE;
        }
    }

    public static void main(String[] args) {
        int exitCode = new CommandLine(new ProducerCli()).execute(args);
        System.exit(exitCode);
    }
}
