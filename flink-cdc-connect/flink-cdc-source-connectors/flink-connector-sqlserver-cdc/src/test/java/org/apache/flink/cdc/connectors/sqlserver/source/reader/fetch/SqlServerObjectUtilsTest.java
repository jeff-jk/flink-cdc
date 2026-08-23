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

package org.apache.flink.cdc.connectors.sqlserver.source.reader.fetch;

import io.debezium.DebeziumException;
import io.debezium.bean.StandardBeanNames;
import io.debezium.config.Configuration;
import io.debezium.connector.common.CdcSourceTaskContext;
import io.debezium.connector.sqlserver.SqlServerConnector;
import io.debezium.connector.sqlserver.SqlServerConnectorConfig;
import io.debezium.connector.sqlserver.SqlServerTaskContext;
import io.debezium.snapshot.SnapshotterService;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Container-free tests for {@link SqlServerObjectUtils}, the hand-rolled stand-in for {@code
 * BaseSourceTask#registerServiceProviders}.
 *
 * <p>Debezium 3.x hangs its {@code ServiceRegistry} and {@code BeanRegistry} off the connector
 * config object, and populates them in {@code BaseSourceTask}, which Flink CDC never runs. Every
 * separately constructed {@code SqlServerConnectorConfig} therefore starts with empty registries,
 * and a missing entry does not fail at construction -- it fails deep inside service resolution, per
 * record. {@code SqlServerScanFetchTask#createBackFillLsnSplitReadTask} builds exactly such a
 * separate config for the backfill stream task, so these tests pin that the helper it now calls
 * really does make services resolvable.
 */
class SqlServerObjectUtilsTest {

    @Test
    void testServicesAreUnresolvableUntilTheProvidersAreRegistered() {
        SqlServerConnectorConfig config = connectorConfig();

        assertThat(config.getServiceRegistry().tryGetService(SnapshotterService.class)).isNull();
    }

    @Test
    void testRegisterServiceProvidersMakesTheSnapshotterResolvable() {
        SqlServerConnectorConfig config = connectorConfig();

        SqlServerObjectUtils.registerServiceProviders(config);

        // The provider reads the connector config back out of the bean registry, so this also
        // covers the CONFIGURATION / CONNECTOR_CONFIG beans.
        assertThat(config.getServiceRegistry().tryGetService(SnapshotterService.class)).isNotNull();
    }

    @Test
    void testRegisterTaskContextBeanAddsTheHeaderProducersInput() {
        SqlServerConnectorConfig config = connectorConfig();
        SqlServerObjectUtils.registerServiceProviders(config);

        SqlServerObjectUtils.registerTaskContextBean(
                config, new SqlServerTaskContext(config.getConfig(), config));

        // DebeziumHeaderProducerProvider resolves CDC_SOURCE_TASK_CONTEXT; without it the header
        // producer NPEs on every emitted row.
        assertThat(
                        config.getBeanRegistry()
                                .lookupByName(
                                        StandardBeanNames.CDC_SOURCE_TASK_CONTEXT,
                                        CdcSourceTaskContext.class))
                .isNotNull();
    }

    @Test
    void testTheSnapshotterCannotBeResolvedWithoutConnectorClass() {
        // Not obvious and worth pinning: SnapshotQueryProvider filters candidate services through
        // io.debezium.discriminator.ConnectorDiscriminator, which does
        // Class.forName(config.getString("connector.class")). Nothing in Flink CDC's own
        // configuration needs that key, so it exists only to satisfy this lookup --
        // SqlServerSourceConfigFactory sets it, and the backfill config inherits it by editing the
        // registered config rather than building a new one from scratch. Drop it and every service
        // resolution dies on Class.forName(null).
        Configuration withoutConnectorClass =
                connectorConfig().getConfig().edit().without("connector.class").build();
        SqlServerConnectorConfig config = new SqlServerConnectorConfig(withoutConnectorClass);
        SqlServerObjectUtils.registerServiceProviders(config);

        assertThatThrownBy(
                        () -> config.getServiceRegistry().tryGetService(SnapshotterService.class))
                .isInstanceOf(DebeziumException.class)
                .rootCause()
                .isInstanceOf(NullPointerException.class);
    }

    private static SqlServerConnectorConfig connectorConfig() {
        return new SqlServerConnectorConfig(
                Configuration.create()
                        .with("topic.prefix", "sqlserver_transaction_log")
                        .with("database.hostname", "localhost")
                        .with("database.port", 1433)
                        .with("database.user", "sa")
                        .with("database.password", "Password!")
                        .with("database.names", "testDB")
                        .with("connector.class", SqlServerConnector.class.getCanonicalName())
                        .build());
    }
}
