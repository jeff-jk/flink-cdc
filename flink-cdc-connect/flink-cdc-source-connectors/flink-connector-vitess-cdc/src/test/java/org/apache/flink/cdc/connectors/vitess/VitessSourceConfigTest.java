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

package org.apache.flink.cdc.connectors.vitess;

import org.apache.flink.cdc.connectors.vitess.config.TabletType;
import org.apache.flink.cdc.debezium.DebeziumDeserializationSchema;
import org.apache.flink.util.Collector;

import io.debezium.config.Configuration;
import io.debezium.connector.vitess.VitessConnector;
import io.debezium.connector.vitess.VitessConnectorConfig;
import org.apache.kafka.connect.source.SourceRecord;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Properties;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Container-free checks that the Debezium properties {@link VitessSource} builds are the ones
 * Debezium 3.x actually reads.
 *
 * <p>Every property here is a plain string, so a config-key rename on the Debezium side is
 * invisible to the compiler. That is exactly how the {@code database.server.name} -> {@code
 * topic.prefix} rename survived the 1.9.8 -> 3.6.1 upgrade unnoticed: the connector kept building,
 * and only failed at runtime with "The 'topic.prefix' value is invalid: A value is required". These
 * tests validate the assembled properties against the real {@link VitessConnectorConfig}, which
 * needs no Vitess cluster.
 */
class VitessSourceConfigTest {

    @Test
    void testTopicPrefixIsSetAndTheRemovedServerNameKeyIsGone() {
        Properties props = builder().buildDebeziumProperties();

        assertThat(props).containsEntry("topic.prefix", "vitess_cdc_source");
        // "database.server.name" was removed in Debezium 2.0; setting it has no effect.
        assertThat(props).doesNotContainKey("database.server.name");
    }

    @Test
    void testAssembledPropertiesPassDebeziumValidation() {
        Properties props = builder().buildDebeziumProperties();

        VitessConnectorConfig config = new VitessConnectorConfig(Configuration.from(props));
        List<String> problems = new ArrayList<>();
        config.validateAndRecord(VitessConnectorConfig.ALL_FIELDS, problems::add);

        assertThat(problems).isEmpty();
        // getLogicalName() reads topic.prefix; it returns null when the key is missing, which then
        // NPEs or produces "null."-prefixed topics further down the dispatcher.
        assertThat(config.getLogicalName()).isEqualTo("vitess_cdc_source");
    }

    @Test
    void testSnapshotModeNeverIsStillAValidVitessValue() {
        // Debezium 3.x removed snapshot.mode=never for the connectors that share
        // RelationalSnapshotChangeEventSource (replaced by "no_data"), but the Vitess connector
        // declares its own SnapshotMode enum which still has NEVER. Pin that, so the migration
        // sweep does not "fix" a key that does not need fixing.
        Properties props = builder().buildDebeziumProperties();
        props.setProperty("snapshot.mode", "never");

        VitessConnectorConfig config = new VitessConnectorConfig(Configuration.from(props));
        List<String> problems = new ArrayList<>();
        config.validateAndRecord(VitessConnectorConfig.ALL_FIELDS, problems::add);

        assertThat(problems).isEmpty();
        assertThat(config.getSnapshotMode()).isEqualTo(VitessConnectorConfig.SnapshotMode.NEVER);
    }

    @Test
    void testCredentialsUseTheKeysVitessConnectorConfigActuallyReads() {
        Properties props =
                builder().username("vitess").password("vitess-pw").buildDebeziumProperties();

        // VTGATE_USER / VTGATE_PASSWORD are "database.user" / "database.password" in both 1.9.8 and
        // 3.6.1. The "vitess."-prefixed spellings used before are in neither ConfigDef, so the
        // credentials never reached VitessReplicationConnection.
        assertThat(props).containsEntry("database.user", "vitess");
        assertThat(props).containsEntry("database.password", "vitess-pw");
        assertThat(props).doesNotContainKey("vitess.database.user");
        assertThat(props).doesNotContainKey("vitess.database.password");

        VitessConnectorConfig config = new VitessConnectorConfig(Configuration.from(props));
        assertThat(config.getVtgateUsername()).isEqualTo("vitess");
        assertThat(config.getVtgatePassword()).isEqualTo("vitess-pw");
    }

    @Test
    void testEveryAssembledKeyIsOneTheConnectorDeclares() {
        // The sweep that found database.server.name and the credential keys, kept runnable. Any
        // property this builder sets that Debezium does not declare is either dead or a rename that
        // was missed -- the two Kafka Connect worker-level keys and the one known-inert Postgres
        // leftover are listed explicitly so a new one cannot slip in unnoticed.
        Set<String> declared = new VitessConnector().config().names();
        Set<String> knownNotInConfigDef =
                new HashSet<>(
                        Arrays.asList(
                                // Kafka Connect worker properties, not connector config
                                "connector.class",
                                "name",
                                "tasks.max",
                                // Postgres logical-decoding option; inert for Vitess, pre-existing
                                "plugin.name"));

        Properties props = builder().username("u").password("p").buildDebeziumProperties();
        assertThat(props.stringPropertyNames())
                .allSatisfy(
                        key ->
                                assertThat(
                                                declared.contains(key)
                                                        || knownNotInConfigDef.contains(key))
                                        .withFailMessage(
                                                "VitessSource sets '%s', which VitessConnectorConfig"
                                                        + " does not declare and which is not a known"
                                                        + " exception. Debezium ignores unknown keys"
                                                        + " silently, so either fix the name or add it"
                                                        + " to knownNotInConfigDef with a reason.",
                                                key)
                                        .isTrue());
    }

    private static VitessSource.Builder<SourceRecord> builder() {
        return VitessSource.<SourceRecord>builder()
                .hostname("localhost")
                .port(15991)
                .keyspace("test")
                .tabletType(TabletType.MASTER)
                .tableIncludeList("test.products")
                .deserializer(new ForwardDeserializeSchema());
    }

    private static class ForwardDeserializeSchema
            implements DebeziumDeserializationSchema<SourceRecord> {

        private static final long serialVersionUID = 1L;

        @Override
        public void deserialize(SourceRecord record, Collector<SourceRecord> out) {
            out.collect(record);
        }

        @Override
        public org.apache.flink.api.common.typeinfo.TypeInformation<SourceRecord>
                getProducedType() {
            return org.apache.flink.api.common.typeinfo.TypeInformation.of(SourceRecord.class);
        }
    }
}
