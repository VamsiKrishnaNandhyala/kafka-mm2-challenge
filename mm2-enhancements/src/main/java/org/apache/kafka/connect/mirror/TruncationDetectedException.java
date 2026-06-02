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

import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.common.TopicPartition;

/**
 * Thrown when {@link TruncationDetector} concludes that records which should
 * still be present on the source partition have been irreversibly lost — for
 * example because log retention deleted segments faster than MirrorMaker 2
 * could replicate them.
 *
 * <p>This is a fatal, non-retriable condition for the affected partition. The
 * {@code MirrorSourceTask} surfaces it so the connect runtime fails the task
 * fast rather than silently skipping a gap and producing a divergent replica.</p>
 */
public class TruncationDetectedException extends ConnectException {

    private static final long serialVersionUID = 1L;

    private final transient TopicPartition topicPartition;
    private final long expectedOffset;
    private final long actualEarliestOffset;

    public TruncationDetectedException(TopicPartition topicPartition,
                                       long expectedOffset,
                                       long actualEarliestOffset) {
        super(String.format(
                "Log truncation / data loss detected on %s: replication was due to resume at offset %d "
                        + "but the earliest available offset on the source is %d. "
                        + "%d record(s) were lost (most likely deleted by retention before replication). "
                        + "Failing fast to avoid producing a divergent replica.",
                topicPartition, expectedOffset, actualEarliestOffset,
                Math.max(0, actualEarliestOffset - expectedOffset)));
        this.topicPartition = topicPartition;
        this.expectedOffset = expectedOffset;
        this.actualEarliestOffset = actualEarliestOffset;
    }

    public TopicPartition topicPartition() {
        return topicPartition;
    }

    public long expectedOffset() {
        return expectedOffset;
    }

    public long actualEarliestOffset() {
        return actualEarliestOffset;
    }
}
