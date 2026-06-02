/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.kafka.connect.mirror;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collections;
import java.util.Map;

/**
 * Detects two distinct anomalies on a source partition before MirrorMaker 2
 * resumes consuming from a previously committed offset:
 *
 * <ol>
 *   <li><b>Log truncation / data loss (Feature 1)</b> — the offset MM2 wants to
 *       resume from is <em>below</em> the earliest offset still retained on the
 *       source. The intervening records are gone (retention deleted them faster
 *       than MM2 replicated them). This is fatal: we log a detailed SLF4J error
 *       and throw {@link TruncationDetectedException} to fail fast.</li>
 *   <li><b>Topic reset / recreation (Feature 2)</b> — the offset MM2 wants to
 *       resume from is <em>far above</em> the source log-end offset, which means
 *       the topic was deleted and recreated (the high-water mark "reset" to a
 *       small value). This is recoverable: we report it so the task can seek to
 *       earliest and resume.</li>
 * </ol>
 *
 * <p>The distinction is purely offset arithmetic and therefore cheap to evaluate
 * on every {@code poll} cycle.</p>
 */
public final class TruncationDetector {

    private static final Logger LOG = LoggerFactory.getLogger(TruncationDetector.class);

    private final Consumer<byte[], byte[]> consumer;

    public TruncationDetector(Consumer<byte[], byte[]> consumer) {
        this.consumer = consumer;
    }

    /**
     * Classification returned by {@link #classify(TopicPartition, long)}.
     */
    public enum Outcome {
        /** Resume offset is valid and within the retained range. */
        HEALTHY,
        /** Topic was deleted and recreated; caller should seek to earliest. */
        TOPIC_RESET,
        /** Records were lost to retention; caller must fail fast. */
        TRUNCATED
    }

    /**
     * Classify the state of {@code partition} relative to the {@code resumeOffset}
     * MM2 intends to consume from.
     *
     * @param partition    the source partition
     * @param resumeOffset the offset MM2 last committed and wants to resume at
     * @return the {@link Outcome} of the classification
     */
    public Outcome classify(TopicPartition partition, long resumeOffset) {
        Map<TopicPartition, Long> beginning =
                consumer.beginningOffsets(Collections.singleton(partition));
        Map<TopicPartition, Long> end =
                consumer.endOffsets(Collections.singleton(partition));

        long earliest = beginning.getOrDefault(partition, 0L);
        long logEnd = end.getOrDefault(partition, 0L);

        // Feature 2: topic reset / recreation.
        // The committed resume offset is beyond the current end of the log, so the
        // underlying log is strictly shorter than what we have already consumed.
        if (resumeOffset > logEnd) {
            LOG.warn("Topic reset detected on {}: committed resume offset {} exceeds source "
                            + "log-end offset {}. The topic was most likely deleted and recreated.",
                    partition, resumeOffset, logEnd);
            return Outcome.TOPIC_RESET;
        }

        // Feature 1: log truncation / data loss.
        // The committed resume offset points into a region that retention has
        // already deleted; the records between resumeOffset and earliest are lost.
        if (resumeOffset < earliest) {
            LOG.error("DATA LOSS on {}: resume offset {} is below the earliest retained source "
                            + "offset {} ({} record(s) lost to retention before replication). "
                            + "Failing fast to prevent a divergent replica.",
                    partition, resumeOffset, earliest, earliest - resumeOffset);
            return Outcome.TRUNCATED;
        }

        LOG.debug("Partition {} healthy: resume offset {} within retained range [{}, {}).",
                partition, resumeOffset, earliest, logEnd);
        return Outcome.HEALTHY;
    }

    /**
     * Convenience method that throws on a {@link Outcome#TRUNCATED} classification.
     *
     * @param partition    source partition
     * @param resumeOffset committed resume offset
     * @return the (non-truncated) {@link Outcome}
     * @throws TruncationDetectedException if data loss was detected
     */
    public Outcome classifyOrThrow(TopicPartition partition, long resumeOffset) {
        Outcome outcome = classify(partition, resumeOffset);
        if (outcome == Outcome.TRUNCATED) {
            long earliest = consumer.beginningOffsets(Collections.singleton(partition))
                    .getOrDefault(partition, 0L);
            throw new TruncationDetectedException(partition, resumeOffset, earliest);
        }
        return outcome;
    }
}
