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
     * Debezium removed {@code gtid.new.channel.position} in 2.x (0 occurrences in any 2.7.4.Final
     * jar), but this repository's MySQL fork still honours it (see {@code
     * MySqlConnection#isNewChannelPositionLatest}), so rejecting it would disable a feature the
     * fork advertises.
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
     * {@code never}, {@code schema_only} and {@code schema_only_recovery} are all still live {@code
     * snapshot.mode} values at Debezium 2.7 and must not be rejected. Enumerated from the {@code
     * SnapshotMode} constants of every connector jar this repository bundles at 2.7.4.Final: {@code
     * never} is valid on MySQL/MariaDB, Postgres and Vitess, {@code schema_only} on MySQL, Oracle,
     * SQL Server and Db2, {@code schema_only_recovery} on MySQL and Oracle. All three are gone at
     * 3.6.1, which is why the 3.6 target rejected them.
     */
    @Test
    void testSnapshotModesStillValidAtDebezium27AreAccepted() {
        for (String mode : new String[] {"never", "schema_only", "schema_only_recovery"}) {
            Assertions.assertThatCode(
                            () -> DebeziumPropertiesValidator.validate("snapshot.mode", mode))
                    .as("snapshot.mode=%s is still accepted by at least one 2.7 connector", mode)
                    .doesNotThrowAnyException();
        }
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

    /**
     * Exactly one {@code snapshot.mode} value disappears between 1.9.8.Final and 2.7.4.Final:
     * Postgres's {@code exported}. Its export-snapshot mechanism became how {@code initial} works,
     * so there is no longer a value to select.
     */
    @Test
    void testRemovedSnapshotModesAreRejected() {
        Assertions.assertThatThrownBy(
                        () -> DebeziumPropertiesValidator.validate("snapshot.mode", "exported"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("'initial'");
        // case and padding must not be a way around the check
        Assertions.assertThatThrownBy(
                        () -> DebeziumPropertiesValidator.validate("snapshot.mode", " EXPORTED "))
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
