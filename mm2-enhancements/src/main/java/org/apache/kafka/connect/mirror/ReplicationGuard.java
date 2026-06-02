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

/**
 * Single entry point that {@code MirrorSourceTask} calls once per partition at
 * the start of each {@code poll()} cycle. It combines Feature 1 (log truncation
 * detection / fail-fast) and Feature 2 (topic reset recovery / auto-seek) behind
 * one method so the patch applied to the upstream Kafka source is minimal.
 *
 * <p>Behaviour:</p>
 * <ul>
 *   <li>{@code HEALTHY}  → returns {@code resumeOffset} unchanged.</li>
 *   <li>{@code TOPIC_RESET} → seeks to earliest and returns the new offset.</li>
 *   <li>{@code TRUNCATED} → throws {@link TruncationDetectedException}.</li>
 * </ul>
 */
public final class ReplicationGuard {

    private static final Logger LOG = LoggerFactory.getLogger(ReplicationGuard.class);

    private final TruncationDetector truncationDetector;
    private final TopicResetRecovery topicResetRecovery;

    public ReplicationGuard(Consumer<byte[], byte[]> consumer) {
        this.truncationDetector = new TruncationDetector(consumer);
        this.topicResetRecovery = new TopicResetRecovery(consumer);
    }

    // Visible for testing.
    ReplicationGuard(TruncationDetector truncationDetector,
                     TopicResetRecovery topicResetRecovery) {
        this.truncationDetector = truncationDetector;
        this.topicResetRecovery = topicResetRecovery;
    }

    /**
     * Validate and, if necessary, repair the consumer position for {@code partition}.
     *
     * @param partition    the source partition being replicated
     * @param resumeOffset the offset MM2 intends to resume from
     * @return the offset the task should actually consume from
     * @throws TruncationDetectedException when irrecoverable data loss is detected
     */
    public long guard(TopicPartition partition, long resumeOffset) {
        TruncationDetector.Outcome outcome =
                truncationDetector.classifyOrThrow(partition, resumeOffset);

        switch (outcome) {
            case TOPIC_RESET:
                return topicResetRecovery.recover(partition, resumeOffset);
            case HEALTHY:
            default:
                LOG.debug("Replication healthy on {} at offset {}.", partition, resumeOffset);
                return resumeOffset;
        }
    }
}
