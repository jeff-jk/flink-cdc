/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package io.debezium.connector.mysql.gtid;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.function.Predicate;
import java.util.stream.Stream;

import static io.debezium.connector.mysql.gtid.GtidUtils.computeLatestModeGtidSet;
import static io.debezium.connector.mysql.gtid.GtidUtils.fixRestoredGtidSet;
import static io.debezium.connector.mysql.gtid.GtidUtils.mergeGtidSetInto;
import static org.assertj.core.api.Assertions.assertThat;

/** Unit test for {@link GtidUtils}. */
class GtidUtilsTest {

    @ParameterizedTest(name = "{0}")
    @MethodSource("gtidSetsProvider")
    void testFixingRestoredGtidSet(
            String description, String serverStr, String restoredStr, String expectedStr) {
        MySqlGtidSet serverGtidSet = new MySqlGtidSet(serverStr);
        MySqlGtidSet restoredGtidSet = new MySqlGtidSet(restoredStr);

        MySqlGtidSet result = fixRestoredGtidSet(serverGtidSet, restoredGtidSet);

        assertThat(result).hasToString(expectedStr);
    }

    private static Stream<Arguments> gtidSetsProvider() {
        return Stream.of(
                Arguments.of(
                        "Basic example with a straightforward subset",
                        "aaaaaaaa-0000-0000-0000-00000000000a:1-100",
                        "aaaaaaaa-0000-0000-0000-00000000000a:1-50:63-100",
                        "aaaaaaaa-0000-0000-0000-00000000000a:1-50:63-100"),
                Arguments.of(
                        "Multiple intervals with gaps in restored",
                        "aaaaaaaa-0000-0000-0000-00000000000a:1-100",
                        "aaaaaaaa-0000-0000-0000-00000000000a:45-80:83-90:92-98",
                        "aaaaaaaa-0000-0000-0000-00000000000a:1-80:83-90:92-98"),
                Arguments.of(
                        "Server has disjoint intervals, restored partially overlaps",
                        "aaaaaaaa-0000-0000-0000-00000000000a:1-50:60-90:95-200",
                        "aaaaaaaa-0000-0000-0000-00000000000a:45-50:65-70:96-100",
                        "aaaaaaaa-0000-0000-0000-00000000000a:1-50:65-70:96-100"),
                Arguments.of(
                        "Restored partially covers server range",
                        "aaaaaaaa-0000-0000-0000-00000000000a:1-100:102-200",
                        "aaaaaaaa-0000-0000-0000-00000000000a:106-150:152-200",
                        "aaaaaaaa-0000-0000-0000-00000000000a:1-100:102-150:152-200"),
                Arguments.of(
                        "Restored end exceeds server range",
                        "aaaaaaaa-0000-0000-0000-00000000000a:1-100,bbbbbbbb-0000-0000-0000-00000000000b:1-200:205-300",
                        "aaaaaaaa-0000-0000-0000-00000000000a:1-110,bbbbbbbb-0000-0000-0000-00000000000b:1-201:210-230:245-305",
                        "aaaaaaaa-0000-0000-0000-00000000000a:1-100,bbbbbbbb-0000-0000-0000-00000000000b:1-200:210-230:245-300"),
                Arguments.of(
                        "Multiple UUIDs with different overlaps",
                        "aaaaaaaa-0000-0000-0000-00000000000a:1-100,bbbbbbbb-0000-0000-0000-00000000000b:1-50",
                        "aaaaaaaa-0000-0000-0000-00000000000a:45-80,bbbbbbbb-0000-0000-0000-00000000000b:30-60,cccccccc-0000-0000-0000-00000000000c:1-20",
                        "aaaaaaaa-0000-0000-0000-00000000000a:1-80,bbbbbbbb-0000-0000-0000-00000000000b:1-50,cccccccc-0000-0000-0000-00000000000c:1-20"),
                Arguments.of(
                        "Restored starts after server ends",
                        "aaaaaaaa-0000-0000-0000-00000000000a:1-100",
                        "aaaaaaaa-0000-0000-0000-00000000000a:80-150",
                        "aaaaaaaa-0000-0000-0000-00000000000a:1-100"),
                Arguments.of(
                        "Complex overlapping intervals",
                        "aaaaaaaa-0000-0000-0000-00000000000a:1-20:30-50:60-80",
                        "aaaaaaaa-0000-0000-0000-00000000000a:15-35:45-65:75-85",
                        "aaaaaaaa-0000-0000-0000-00000000000a:1-20:30-35:45-50:60-65:75-80"));
    }

    /** Tests {@link GtidUtils#computeLatestModeGtidSet} for FLINK-39149. */
    @ParameterizedTest(name = "{0}")
    @MethodSource("latestModeGtidSetsProvider")
    void testLatestModeGtidMerge(
            String description,
            String serverGtidStr,
            String checkpointGtidStr,
            String expectedMergedStr) {
        MySqlGtidSet serverGtidSet = new MySqlGtidSet(serverGtidStr);
        MySqlGtidSet checkpointGtidSet = new MySqlGtidSet(checkpointGtidStr);

        MySqlGtidSet mergedGtidSet =
                computeLatestModeGtidSet(
                        serverGtidSet, new MySqlGtidSet(""), checkpointGtidSet, null);

        assertThat(mergedGtidSet).hasToString(expectedMergedStr);

        // Verify MySQL would not replay pre-checkpoint transactions
        MySqlGtidSet transactionsToSend = serverGtidSet.subtract(mergedGtidSet);
        for (MySqlGtidSet.UUIDSet uuidSet : checkpointGtidSet.getUUIDSets()) {
            String uuid = uuidSet.getUUID();
            long earliestCheckpointTx =
                    uuidSet.getIntervals().stream()
                            .mapToLong(MySqlGtidSet.Interval::getStart)
                            .min()
                            .orElse(1);
            if (earliestCheckpointTx > 1) {
                MySqlGtidSet.UUIDSet toSendUuidSet = transactionsToSend.forServerWithId(uuid);
                if (toSendUuidSet != null) {
                    for (MySqlGtidSet.Interval interval : toSendUuidSet.getIntervals()) {
                        assertThat(interval.getStart())
                                .as(
                                        "Should not replay pre-checkpoint transactions for UUID %s",
                                        uuid)
                                .isGreaterThan(earliestCheckpointTx);
                    }
                }
            }
        }
    }

    private static Stream<Arguments> latestModeGtidSetsProvider() {
        return Stream.of(
                Arguments.of(
                        "Old channel with non-contiguous GTID, new channel present",
                        "aaaaaaaa-1111-1111-1111-111111111111:1-10000,bbbbbbbb-2222-2222-2222-222222222222:1-3000",
                        "aaaaaaaa-1111-1111-1111-111111111111:5000-8000",
                        "aaaaaaaa-1111-1111-1111-111111111111:1-8000,bbbbbbbb-2222-2222-2222-222222222222:1-3000"),
                Arguments.of(
                        "Mixed old channels (contiguous and non-contiguous) with new channel",
                        "aaaaaaaa-1111-1111-1111-111111111111:1-10000,bbbbbbbb-2222-2222-2222-222222222222:1-3000,cccccccc-3333-3333-3333-333333333333:1-5000",
                        "aaaaaaaa-1111-1111-1111-111111111111:5000-8000,bbbbbbbb-2222-2222-2222-222222222222:1-2000",
                        "aaaaaaaa-1111-1111-1111-111111111111:1-8000,bbbbbbbb-2222-2222-2222-222222222222:1-2000,cccccccc-3333-3333-3333-333333333333:1-5000"),
                Arguments.of(
                        "All old channels, no new channels",
                        "aaaaaaaa-1111-1111-1111-111111111111:1-10000,bbbbbbbb-2222-2222-2222-222222222222:1-3000",
                        "aaaaaaaa-1111-1111-1111-111111111111:1-8000,bbbbbbbb-2222-2222-2222-222222222222:1-2000",
                        "aaaaaaaa-1111-1111-1111-111111111111:1-8000,bbbbbbbb-2222-2222-2222-222222222222:1-2000"),
                Arguments.of(
                        "Contiguous checkpoint GTID, no regression",
                        "aaaaaaaa-1111-1111-1111-111111111111:1-10000,bbbbbbbb-2222-2222-2222-222222222222:1-3000",
                        "aaaaaaaa-1111-1111-1111-111111111111:1-8000",
                        "aaaaaaaa-1111-1111-1111-111111111111:1-8000,bbbbbbbb-2222-2222-2222-222222222222:1-3000"),
                Arguments.of(
                        "Only new channels, checkpoint has unknown UUID",
                        "aaaaaaaa-1111-1111-1111-111111111111:1-10000,bbbbbbbb-2222-2222-2222-222222222222:1-3000",
                        "ffffffff-9999-9999-9999-999999999999:1-500",
                        "aaaaaaaa-1111-1111-1111-111111111111:1-10000,bbbbbbbb-2222-2222-2222-222222222222:1-3000,ffffffff-9999-9999-9999-999999999999:1-500"));
    }

    @Test
    void testMergingGtidSets() {
        MySqlGtidSet base = new MySqlGtidSet("aaaaaaaa-0000-0000-0000-00000000000a:1-100");
        MySqlGtidSet toMerge = new MySqlGtidSet("aaaaaaaa-0000-0000-0000-00000000000a:1-10");
        assertThat(mergeGtidSetInto(base, toMerge))
                .hasToString("aaaaaaaa-0000-0000-0000-00000000000a:1-100");

        base = new MySqlGtidSet("aaaaaaaa-0000-0000-0000-00000000000a:1-100");
        toMerge = new MySqlGtidSet("cccccccc-0000-0000-0000-00000000000c:1-10");
        assertThat(mergeGtidSetInto(base, toMerge))
                .hasToString(
                        "aaaaaaaa-0000-0000-0000-00000000000a:1-100,cccccccc-0000-0000-0000-00000000000c:1-10");
        base =
                new MySqlGtidSet(
                        "aaaaaaaa-0000-0000-0000-00000000000a:1-100,bbbbbbbb-0000-0000-0000-00000000000b:1-100");
        toMerge =
                new MySqlGtidSet(
                        "aaaaaaaa-0000-0000-0000-00000000000a:1-10,cccccccc-0000-0000-0000-00000000000c:1-10");
        assertThat(mergeGtidSetInto(base, toMerge))
                .hasToString(
                        "aaaaaaaa-0000-0000-0000-00000000000a:1-100,bbbbbbbb-0000-0000-0000-00000000000b:1-100,cccccccc-0000-0000-0000-00000000000c:1-10");
    }

    /** Tests {@link GtidUtils#computeLatestModeGtidSet} with {@code gtidSourceFilter}. */
    @Test
    void testLatestModeGtidMergeWithSourceFilter() {
        MySqlGtidSet availableServerGtidSet =
                new MySqlGtidSet(
                        "aaaaaaaa-1111-1111-1111-111111111111:1-10000,bbbbbbbb-2222-2222-2222-222222222222:1-3000,cccccccc-3333-3333-3333-333333333333:1-5000");
        MySqlGtidSet checkpointGtidSet =
                new MySqlGtidSet(
                        "aaaaaaaa-1111-1111-1111-111111111111:5000-8000,bbbbbbbb-2222-2222-2222-222222222222:1-2000");
        Predicate<String> gtidSourceFilter =
                uuid -> !uuid.equals("cccccccc-3333-3333-3333-333333333333");

        MySqlGtidSet mergedGtidSet =
                computeLatestModeGtidSet(
                        availableServerGtidSet,
                        new MySqlGtidSet(""),
                        checkpointGtidSet,
                        gtidSourceFilter);

        assertThat(mergedGtidSet.toString())
                .contains("aaaaaaaa-1111-1111-1111-111111111111:1-8000");
        assertThat(mergedGtidSet.toString())
                .contains("bbbbbbbb-2222-2222-2222-222222222222:1-2000");
        assertThat(mergedGtidSet.toString()).doesNotContain("cccccccc-3333-3333-3333-333333333333");
    }

    /** Tests {@link GtidUtils#computeLatestModeGtidSet} with purged GTID. */
    @Test
    void testLatestModeGtidMergeWithPurgedGtid() {
        MySqlGtidSet availableServerGtidSet =
                new MySqlGtidSet(
                        "aaaaaaaa-1111-1111-1111-111111111111:50-10000,bbbbbbbb-2222-2222-2222-222222222222:1-3000");
        MySqlGtidSet purgedServerGtid =
                new MySqlGtidSet("aaaaaaaa-1111-1111-1111-111111111111:1-49");
        MySqlGtidSet checkpointGtidSet =
                new MySqlGtidSet("aaaaaaaa-1111-1111-1111-111111111111:5000-8000");

        MySqlGtidSet mergedGtidSet =
                computeLatestModeGtidSet(
                        availableServerGtidSet, purgedServerGtid, checkpointGtidSet, null);

        assertThat(mergedGtidSet.toString())
                .contains("aaaaaaaa-1111-1111-1111-111111111111:50-8000");
        assertThat(mergedGtidSet.toString())
                .contains("bbbbbbbb-2222-2222-2222-222222222222:1-3000");

        // Verify no pre-checkpoint replay
        MySqlGtidSet transactionsToSend = availableServerGtidSet.subtract(mergedGtidSet);
        MySqlGtidSet.UUIDSet aaaToSend =
                transactionsToSend.forServerWithId("aaaaaaaa-1111-1111-1111-111111111111");
        if (aaaToSend != null) {
            for (MySqlGtidSet.Interval interval : aaaToSend.getIntervals()) {
                assertThat(interval.getStart())
                        .as("Should not request pre-checkpoint transactions")
                        .isGreaterThanOrEqualTo(8001);
            }
        }
    }

    /** Tests {@link GtidUtils#computeLatestModeGtidSet} with a completely purged UUID. */
    @Test
    void testLatestModeGtidMergeWithFullyPurgedChannel() {
        MySqlGtidSet availableServerGtidSet =
                new MySqlGtidSet("bbbbbbbb-2222-2222-2222-222222222222:1-3000");
        MySqlGtidSet purgedServerGtid =
                new MySqlGtidSet("aaaaaaaa-1111-1111-1111-111111111111:1-500");
        MySqlGtidSet checkpointGtidSet =
                new MySqlGtidSet("aaaaaaaa-1111-1111-1111-111111111111:200-400");

        MySqlGtidSet mergedGtidSet =
                computeLatestModeGtidSet(
                        availableServerGtidSet, purgedServerGtid, checkpointGtidSet, null);

        assertThat(mergedGtidSet.toString()).contains("aaaaaaaa-1111-1111-1111-111111111111:1-400");
        assertThat(mergedGtidSet.toString())
                .contains("bbbbbbbb-2222-2222-2222-222222222222:1-3000");
    }
}
