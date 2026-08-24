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

package io.debezium.connector.mysql.jdbc;

import io.debezium.connector.mysql.gtid.MySqlGtidSet;
import org.junit.jupiter.api.Test;

import java.util.function.Predicate;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Test for {@link MySqlConnection#filterGtidSet} to ensure the LATEST mode fix (FLINK-39149) cannot
 * regress.
 *
 * <p>By Debezium 2.7 GTID filtering had moved out of {@code MySqlStreamingChangeEventSource} and
 * into {@code MySqlConnection}, and dropped the {@code gtid.new.channel.position} enum; the
 * previous {@code GtidNewChannelPosition.LATEST/EARLIEST} arguments therefore map onto the boolean
 * {@code newChannelPositionLatest} flag of the static entry point. The assertions are unchanged.
 */
class FilterGtidSetTest {

    private static final boolean LATEST = true;
    private static final boolean EARLIEST = false;

    @Test
    void testFilterGtidSetLatestModeFixesNonContiguousGtid() {
        MySqlGtidSet availableServerGtidSet =
                new MySqlGtidSet(
                        "aaaaaaaa-1111-1111-1111-111111111111:1-10000,bbbbbbbb-2222-2222-2222-222222222222:1-3000");
        MySqlGtidSet purgedServerGtid = new MySqlGtidSet("");

        MySqlGtidSet result =
                MySqlConnection.filterGtidSet(
                        null,
                        "aaaaaaaa-1111-1111-1111-111111111111:5000-8000",
                        availableServerGtidSet,
                        purgedServerGtid,
                        LATEST);

        assertThat(result.toString()).contains("aaaaaaaa-1111-1111-1111-111111111111:1-8000");
        assertThat(result.toString()).contains("bbbbbbbb-2222-2222-2222-222222222222:1-3000");
    }

    @Test
    void testFilterGtidSetLatestModeWithSourceFilter() {
        Predicate<String> excludeCcc = uuid -> !uuid.equals("cccccccc-3333-3333-3333-333333333333");
        MySqlGtidSet availableServerGtidSet =
                new MySqlGtidSet(
                        "aaaaaaaa-1111-1111-1111-111111111111:1-10000,bbbbbbbb-2222-2222-2222-222222222222:1-3000,cccccccc-3333-3333-3333-333333333333:1-5000");
        MySqlGtidSet purgedServerGtid = new MySqlGtidSet("");

        MySqlGtidSet result =
                MySqlConnection.filterGtidSet(
                        excludeCcc,
                        "aaaaaaaa-1111-1111-1111-111111111111:5000-8000,bbbbbbbb-2222-2222-2222-222222222222:1-2000",
                        availableServerGtidSet,
                        purgedServerGtid,
                        LATEST);

        assertThat(result.toString()).contains("aaaaaaaa-1111-1111-1111-111111111111:1-8000");
        assertThat(result.toString()).contains("bbbbbbbb-2222-2222-2222-222222222222:1-2000");
        assertThat(result.toString()).doesNotContain("cccccccc-3333-3333-3333-333333333333");
    }

    @Test
    void testFilterGtidSetEarliestModeNotAffected() {
        MySqlGtidSet availableServerGtidSet =
                new MySqlGtidSet(
                        "aaaaaaaa-1111-1111-1111-111111111111:1-10000,bbbbbbbb-2222-2222-2222-222222222222:1-3000");
        MySqlGtidSet purgedServerGtid = new MySqlGtidSet("");

        MySqlGtidSet result =
                MySqlConnection.filterGtidSet(
                        null,
                        "aaaaaaaa-1111-1111-1111-111111111111:5000-8000",
                        availableServerGtidSet,
                        purgedServerGtid,
                        EARLIEST);

        assertThat(result.toString()).contains("aaaaaaaa-1111-1111-1111-111111111111:1-8000");
        assertThat(result.forServerWithId("bbbbbbbb-2222-2222-2222-222222222222")).isNull();
    }

    @Test
    void testFilterGtidSetReturnsNullWhenNoGtid() {
        MySqlGtidSet availableServerGtidSet =
                new MySqlGtidSet("aaaaaaaa-1111-1111-1111-111111111111:1-10000");
        MySqlGtidSet purgedServerGtid = new MySqlGtidSet("");

        MySqlGtidSet result =
                MySqlConnection.filterGtidSet(
                        null, null, availableServerGtidSet, purgedServerGtid, LATEST);

        assertThat(result).isNull();
    }
}
