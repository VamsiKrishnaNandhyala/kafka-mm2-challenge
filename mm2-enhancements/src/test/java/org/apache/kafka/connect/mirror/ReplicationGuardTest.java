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
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.Collections;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class ReplicationGuardTest {

    private static final TopicPartition TP = new TopicPartition("commit-log", 0);

    @SuppressWarnings("unchecked")
    private final Consumer<byte[], byte[]> consumer = Mockito.mock(Consumer.class);

    private ReplicationGuard guard;

    @BeforeEach
    void setUp() {
        guard = new ReplicationGuard(consumer);
    }

    private void stubOffsets(long earliest, long logEnd) {
        when(consumer.beginningOffsets(any())).thenReturn(Map.of(TP, earliest));
        when(consumer.endOffsets(any())).thenReturn(Map.of(TP, logEnd));
    }

    @Test
    void healthyPartitionReturnsResumeOffsetUnchanged() {
        stubOffsets(0L, 1000L);
        long result = guard.guard(TP, 500L);
        assertEquals(500L, result);
        verify(consumer, Mockito.never()).seek(any(), Mockito.anyLong());
    }

    @Test
    void truncationThrowsAndFailsFast() {
        // resume offset 100 is below earliest retained offset 400 => data loss
        stubOffsets(400L, 1000L);
        TruncationDetectedException ex =
                assertThrows(TruncationDetectedException.class, () -> guard.guard(TP, 100L));
        assertEquals(TP, ex.topicPartition());
        assertEquals(100L, ex.expectedOffset());
        assertEquals(400L, ex.actualEarliestOffset());
    }

    @Test
    void topicResetSeeksToEarliestAndResumes() {
        // resume offset 5000 is above current logEnd 50 => topic was recreated
        stubOffsets(0L, 50L);
        long result = guard.guard(TP, 5000L);
        assertEquals(0L, result);
        verify(consumer).seek(TP, 0L);
    }

    @Test
    void detectorClassifiesEachStateCorrectly() {
        TruncationDetector detector = new TruncationDetector(consumer);

        stubOffsets(0L, 1000L);
        assertEquals(TruncationDetector.Outcome.HEALTHY, detector.classify(TP, 200L));

        stubOffsets(300L, 1000L);
        assertEquals(TruncationDetector.Outcome.TRUNCATED, detector.classify(TP, 100L));

        stubOffsets(0L, 10L);
        assertEquals(TruncationDetector.Outcome.TOPIC_RESET, detector.classify(TP, 999L));
    }

    @Test
    void recoveryReturnsEarliestOffset() {
        when(consumer.beginningOffsets(Collections.singleton(TP))).thenReturn(Map.of(TP, 0L));
        TopicResetRecovery recovery = new TopicResetRecovery(consumer);
        long newOffset = recovery.recover(TP, 9999L);
        assertEquals(0L, newOffset);
        verify(consumer).seek(TP, 0L);
    }
}
