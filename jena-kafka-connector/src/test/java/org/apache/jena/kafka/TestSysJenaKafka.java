/*
 *  Copyright (c) Telicent Ltd.
 *
 *  Licensed under the Apache License, Version 2.0 (the "License");
 *  you may not use this file except in compliance with the License.
 *  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 */

package org.apache.jena.kafka;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

class TestSysJenaKafka {

    private static final long MB = 1024L * 1024;

    @Test
    void givenLargeHeap_whenGettingDefaultBatchByteThreshold_thenUsualDefault() {
        // Given, When and Then
        Assertions.assertEquals(SysJenaKafka.DEFAULT_HIGH_LAG_BATCH_BYTE_THRESHOLD,
                                SysJenaKafka.defaultHighLagBatchByteThreshold(1600 * MB));
        Assertions.assertEquals(SysJenaKafka.DEFAULT_HIGH_LAG_BATCH_BYTE_THRESHOLD,
                                SysJenaKafka.defaultHighLagBatchByteThreshold(16_384 * MB));
    }

    @Test
    void givenNoHeapLimit_whenGettingDefaultBatchByteThreshold_thenUsualDefault() {
        // Given, When and Then
        Assertions.assertEquals(SysJenaKafka.DEFAULT_HIGH_LAG_BATCH_BYTE_THRESHOLD,
                                SysJenaKafka.defaultHighLagBatchByteThreshold(Long.MAX_VALUE));
    }

    @Test
    void givenSmallHeap_whenGettingDefaultBatchByteThreshold_thenShareOfHeap() {
        // Given, When and Then
        Assertions.assertEquals(400 * MB / SysJenaKafka.HIGH_LAG_BATCH_BYTE_HEAP_DIVISOR,
                                SysJenaKafka.defaultHighLagBatchByteThreshold(400 * MB));
    }

    @Test
    void givenTinyHeap_whenGettingDefaultBatchByteThreshold_thenAtLeastOneEvent() {
        // Given, When and Then
        Assertions.assertEquals(SysJenaKafka.MIN_EVENT_BATCH_BYTES, SysJenaKafka.defaultHighLagBatchByteThreshold(1));
    }

    @Test
    void givenThisJvm_whenGettingDefaultBatchByteThreshold_thenNeverAboveUsualDefault() {
        // Given, When and Then
        long threshold = SysJenaKafka.defaultHighLagBatchByteThreshold();
        Assertions.assertTrue(threshold >= SysJenaKafka.MIN_EVENT_BATCH_BYTES);
        Assertions.assertTrue(threshold <= SysJenaKafka.DEFAULT_HIGH_LAG_BATCH_BYTE_THRESHOLD);
    }
}
