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

/**
 * Implements Feature 2: automatic recovery from a source topic that was deleted
 * and recreated ("topic reset").
 *
 * <p>When {@link TruncationDetector} classifies a partition as
 * {@link TruncationDetector.Outcome#TOPIC_RESET}, this helper seeks the consumer
 * back to the earliest available offset on the (new) source log and emits a
 * recovery event so the operator has an audit trail. Replication then resumes
 * automatically from the start of the recreated topic.</p>
 */
public final class TopicResetRecovery {

    private static final Logger LOG = LoggerFactory.getLogger(TopicResetRecovery.class);

    private final Consumer<byte[], byte[]> consumer;

    public TopicResetRecovery(Consumer<byte[], byte[]> consumer) {
        this.consumer = consumer;
    }

    /**
     * Seek {@code partition} to its earliest available offset and log a structured
     * recovery event.
     *
     * @param partition       partition that was reset
     * @param previousOffset  the now-invalid committed offset
     * @return the new offset the consumer has been positioned at
     */
    public long recover(TopicPartition partition, long previousOffset) {
        long earliest = consumer.beginningOffsets(Collections.singleton(partition))
                .getOrDefault(partition, 0L);

        consumer.seek(partition, earliest);

        LOG.info("RECOVERY: topic reset handled on {}. Previous committed offset {} was invalid "
                        + "after recreation; consumer reset to earliest offset {}. "
                        + "Replication resuming automatically.",
                partition, previousOffset, earliest);

        return earliest;
    }
}
