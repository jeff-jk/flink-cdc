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

package org.apache.flink.cdc.debezium.utils;

import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Properties;

/** Tests for {@link DebeziumPropertiesValidator}. */
class DebeziumPropertiesValidatorTest {

    @Test
    void testRemovedKeyIsRejectedWithItsReplacement() {
        Assertions.assertThatThrownBy(
                        () -> DebeziumPropertiesValidator.validate("database.server.name", "my_db"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("debezium.database.server.name")
                .hasMessageContaining("debezium.topic.prefix");
    }

    @Test
    void testRemovedKeyWithoutReplacementIsRejected() {
        Assertions.assertThatThrownBy(
                        () ->
                                DebeziumPropertiesValidator.validate(
                                        "database.tablename.case.insensitive", "false"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("no replacement");
    }

    /**
     * Debezium removed {@code gtid.new.channel.position} in 3.x, but this repository's MySQL fork
     * still honours it (see {@code MySqlConnection#isNewChannelPositionLatest}), so rejecting it
     * would disable a feature the fork advertises.
     */
    @Test
    void testKeyStillHonouredByTheMySqlForkIsAccepted() {
        Assertions.assertThatCode(
                        () ->
                                DebeziumPropertiesValidator.validate(
                                        "gtid.new.channel.position", "latest"))
                .doesNotThrowAnyException();
    }

    /**
     * The Vitess connector's {@code SnapshotMode} enum in Debezium 3.6.1 is still exactly <code>
     * {INITIAL, NEVER}</code>, so {@code never} is the value Vitess users must keep writing and
     * {@code no_data} is the one Vitess would silently discard. The global rejection of {@code
     * never} must not reach it.
     */
    @Test
    void testSnapshotModeExemptionForVitess() {
        Properties vitess = new Properties();
        vitess.setProperty("connector.class", "io.debezium.connector.vitess.VitessConnector");
        vitess.setProperty("snapshot.mode", "never");
        Assertions.assertThatCode(() -> DebeziumPropertiesValidator.validate(vitess))
                .doesNotThrowAnyException();

        Properties postgres = new Properties();
        postgres.setProperty(
                "connector.class", "io.debezium.connector.postgresql.PostgresConnector");
        postgres.setProperty("snapshot.mode", "never");
        Assertions.assertThatThrownBy(() -> DebeziumPropertiesValidator.validate(postgres))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("'no_data'");
    }

    @Test
    void testRenamedFilterKeysAreRejected() {
        Assertions.assertThatThrownBy(
                        () -> DebeziumPropertiesValidator.validate("table.whitelist", "db.t"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("debezium.table.include.list");
        Assertions.assertThatThrownBy(
                        () -> DebeziumPropertiesValidator.validate("column.blacklist", "db.t.c"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("debezium.column.exclude.list");
    }

    @Test
    void testRemovedSnapshotModesAreRejected() {
        Assertions.assertThatThrownBy(
                        () -> DebeziumPropertiesValidator.validate("snapshot.mode", "never"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("'no_data'");
        Assertions.assertThatThrownBy(
                        () -> DebeziumPropertiesValidator.validate("snapshot.mode", "schema_only"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("'no_data'");
        Assertions.assertThatThrownBy(
                        () ->
                                DebeziumPropertiesValidator.validate(
                                        "snapshot.mode", "schema_only_recovery"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("'recovery'");
        // case and padding must not be a way around the check
        Assertions.assertThatThrownBy(
                        () -> DebeziumPropertiesValidator.validate("snapshot.mode", " NEVER "))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void testSupportedPropertiesAreAccepted() {
        Properties properties = new Properties();
        properties.setProperty("snapshot.mode", "no_data");
        properties.setProperty("topic.prefix", "postgres_cdc_source");
        properties.setProperty("schema.history.internal.skip.unparseable.ddl", "true");
        properties.setProperty("table.include.list", "inventory.products");
        properties.setProperty("decimal.handling.mode", "string");

        Assertions.assertThatCode(() -> DebeziumPropertiesValidator.validate(properties))
                .doesNotThrowAnyException();
    }

    @Test
    void testNullPropertiesIsANoOp() {
        Assertions.assertThatCode(() -> DebeziumPropertiesValidator.validate((Properties) null))
                .doesNotThrowAnyException();
    }
}
