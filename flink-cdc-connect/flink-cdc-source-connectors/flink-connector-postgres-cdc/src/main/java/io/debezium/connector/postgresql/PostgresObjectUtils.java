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

package io.debezium.connector.postgresql;

import org.apache.flink.cdc.connectors.postgres.source.schema.RelationAwarePostgresSchema;
import org.apache.flink.util.FlinkRuntimeException;

import io.debezium.bean.StandardBeanNames;
import io.debezium.connector.base.QueueProviderServiceProvider;
import io.debezium.connector.common.DebeziumHeaderProducerProvider;
import io.debezium.connector.postgresql.connection.PostgresConnection;
import io.debezium.connector.postgresql.connection.ReplicationConnection;
import io.debezium.connector.postgresql.spi.SlotState;
import io.debezium.converters.custom.CustomConverterServiceProvider;
import io.debezium.pipeline.spi.ChangeRecordEmitter;
import io.debezium.pipeline.spi.Partition;
import io.debezium.processors.PostProcessorRegistryServiceProvider;
import io.debezium.relational.CustomConverterRegistry;
import io.debezium.relational.TableId;
import io.debezium.relational.history.TableChanges;
import io.debezium.schema.DataCollectionSchema;
import io.debezium.service.spi.ServiceRegistry;
import io.debezium.snapshot.SnapshotLockProvider;
import io.debezium.snapshot.SnapshotQueryProvider;
import io.debezium.snapshot.SnapshotterServiceProvider;
import io.debezium.spi.schema.DataCollectionId;
import io.debezium.spi.topic.TopicNamingStrategy;
import io.debezium.util.Clock;
import io.debezium.util.Metronome;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Collection;
import java.util.Optional;

/**
 * A factory for creating various Debezium objects
 *
 * <p>It is a hack to access package-private constructor in debezium.
 */
public class PostgresObjectUtils {
    private static final Logger LOGGER = LoggerFactory.getLogger(PostgresObjectUtils.class);

    /** Create a new PostgresSchema and initialize the content of the schema. */
    public static RelationAwarePostgresSchema newSchema(
            PostgresConnection connection,
            PostgresConnectorConfig config,
            PostgresTaskContext taskContext,
            TopicNamingStrategy<TableId> topicNamingStrategy,
            PostgresValueConverter valueConverter)
            throws SQLException {
        RelationAwarePostgresSchema schema =
                new RelationAwarePostgresSchema(
                        taskContext,
                        connection.getDefaultValueConverter(),
                        topicNamingStrategy,
                        valueConverter,
                        config.getServiceRegistry().tryGetService(CustomConverterRegistry.class));
        schema.refresh(connection, false);
        return schema;
    }

    public static RelationAwarePostgresSchema newSchema(
            PostgresConnection connection,
            PostgresConnectorConfig config,
            PostgresTaskContext taskContext,
            TopicNamingStrategy<TableId> topicNamingStrategy,
            PostgresValueConverter valueConverter,
            Collection<TableChanges.TableChange> tableChanges)
            throws SQLException {
        RelationAwarePostgresSchema schema =
                new RelationAwarePostgresSchema(
                        taskContext,
                        connection.getDefaultValueConverter(),
                        topicNamingStrategy,
                        valueConverter,
                        config.getServiceRegistry().tryGetService(CustomConverterRegistry.class));
        tableChanges.forEach(tableChange -> schema.buildAndRegisterSchema(tableChange.getTable()));
        return schema;
    }

    public static PostgresTaskContext newTaskContext(PostgresConnectorConfig connectorConfig) {
        PostgresTaskContext taskContext =
                new PostgresTaskContext(connectorConfig.getConfig(), connectorConfig);
        // The DebeziumHeaderProducer service resolves the task context through the bean registry.
        connectorConfig
                .getBeanRegistry()
                .add(StandardBeanNames.CDC_SOURCE_TASK_CONTEXT, taskContext);
        return taskContext;
    }

    /**
     * Registers the Debezium service providers on the config's {@link ServiceRegistry}, mirroring
     * what {@code BaseSourceTask#registerServiceProviders} does for the Kafka Connect runtime.
     * Debezium 3.x resolves the Snapshotter, CustomConverterRegistry, DebeziumHeaderProducer, etc.
     * through this registry.
     */
    public static void registerServiceProviders(PostgresConnectorConfig config) {
        // The SnapshotterServiceProvider (and custom snapshotters) resolve the connector config
        // through the bean registry; BaseSourceTask registers these beans in the Kafka Connect
        // runtime, so mirror the minimum set here.
        config.getBeanRegistry().add(StandardBeanNames.CONFIGURATION, config.getConfig());
        config.getBeanRegistry().add(StandardBeanNames.CONNECTOR_CONFIG, config);
        ServiceRegistry registry = config.getServiceRegistry();
        registry.registerServiceProvider(new PostProcessorRegistryServiceProvider());
        registry.registerServiceProvider(new SnapshotLockProvider());
        registry.registerServiceProvider(new SnapshotQueryProvider());
        registry.registerServiceProvider(new SnapshotterServiceProvider());
        registry.registerServiceProvider(new DebeziumHeaderProducerProvider());
        registry.registerServiceProvider(new CustomConverterServiceProvider());
        registry.registerServiceProvider(new QueueProviderServiceProvider());
    }

    public static PostgresEventMetadataProvider newEventMetadataProvider() {
        return new PostgresEventMetadataProvider();
    }

    /**
     * Public bridge to the package-private {@code PostgresChangeRecordEmitter#updateSchema}, used
     * as the {@code InconsistentSchemaHandler} by Flink's dispatcher.
     */
    public static Optional<DataCollectionSchema> updateSchema(
            Partition partition,
            DataCollectionId tableId,
            ChangeRecordEmitter<PostgresPartition> changeRecordEmitter) {
        return PostgresChangeRecordEmitter.updateSchema(partition, tableId, changeRecordEmitter);
    }

    /**
     * Create a new PostgresVauleConverterBuilder instance and offer type registry for JDBC
     * connection.
     *
     * <p>It is created in this package because some methods (e.g., includeUnknownDatatypes) of
     * PostgresConnectorConfig is protected.
     */
    public static PostgresConnection.PostgresValueConverterBuilder newPostgresValueConverterBuilder(
            PostgresConnectorConfig config) {
        return typeRegistry ->
                PostgresValueConverter.of(config, StandardCharsets.UTF_8, typeRegistry);
    }

    // modified from
    // io.debezium.connector.postgresql.PostgresConnectorTask.createReplicationConnection.
    // pass connectorConfig instead of maxRetries and retryDelay as parameters.
    // - old: ReplicationConnection createReplicationConnection(PostgresTaskContext taskContext,
    // boolean doSnapshot, int maxRetries, Duration retryDelay)
    // - new: ReplicationConnection createReplicationConnection(PostgresTaskContext taskContext,
    // PostgresConnection postgresConnection, boolean doSnapshot, PostgresConnectorConfig
    // connectorConfig)
    public static ReplicationConnection createReplicationConnection(
            PostgresSchema schema,
            PostgresConnection postgresConnection,
            boolean doSnapshot,
            PostgresConnectorConfig connectorConfig) {
        int maxRetries = connectorConfig.maxRetries();
        Duration retryDelay = connectorConfig.retryDelay();

        final Metronome metronome = Metronome.parker(retryDelay, Clock.SYSTEM);
        short retryCount = 0;
        while (retryCount <= maxRetries) {
            try {
                LOGGER.info(
                        "Creating a new replication connection for {}",
                        connectorConfig.getLogicalName());
                return buildReplicationConnection(postgresConnection, schema, connectorConfig);
            } catch (SQLException ex) {
                retryCount++;
                if (retryCount > maxRetries) {
                    LOGGER.error(
                            "Too many errors connecting to server. All {} retries failed.",
                            maxRetries);
                    throw new FlinkRuntimeException(ex);
                }

                LOGGER.warn(
                        "Error connecting to server; will attempt retry {} of {} after {} "
                                + "seconds. Exception message: {}",
                        retryCount,
                        maxRetries,
                        retryDelay.getSeconds(),
                        ex.getMessage());
                try {
                    metronome.pause();
                } catch (InterruptedException e) {
                    LOGGER.warn("Connection retry sleep interrupted by exception: " + e);
                    Thread.currentThread().interrupt();
                }
            }
        }
        LOGGER.error("Failed to create replication connection after {} retries", maxRetries);
        throw new FlinkRuntimeException(
                "Failed to create replication connection for " + connectorConfig.getLogicalName());
    }

    // Modeled on Debezium 3.6's PostgresConnectorTask#buildReplicationConnection (the
    // replication-connection wiring moved off PostgresTaskContext in Debezium 2.x).
    private static ReplicationConnection buildReplicationConnection(
            PostgresConnection jdbcConnection,
            PostgresSchema schema,
            PostgresConnectorConfig connectorConfig)
            throws SQLException {
        return ReplicationConnection.builder(connectorConfig)
                .withSlot(connectorConfig.slotName())
                .withPublication(connectorConfig.publicationName())
                .withTableFilter(connectorConfig.getTableFilters())
                .withPublicationAutocreateMode(connectorConfig.publicationAutocreateMode())
                .withPlugin(connectorConfig.plugin())
                .dropSlotOnClose(connectorConfig.dropSlotOnStop())
                .createFailOverSlot(connectorConfig.createFailOverSlot())
                .streamParams(connectorConfig.streamParams())
                .statusUpdateInterval(connectorConfig.statusUpdateInterval())
                .withTypeRegistry(jdbcConnection.getTypeRegistry())
                .withSchema(schema)
                .jdbcMetadataConnection(jdbcConnection)
                .build();
    }

    public static void waitForReplicationSlotReady(
            int retryTimes, PostgresConnection jdbcConnection, String slotName, String pluginName)
            throws SQLException {
        int count = 0;
        SlotState slotState = jdbcConnection.getReplicationSlotState(slotName, pluginName);

        while (slotState == null && count < retryTimes) {
            LOGGER.info("Waiting until the replication slot is ready ...");
            try {
                Thread.sleep(2000L);
            } catch (InterruptedException e) {
                // do nothing
            }
            count++;
            slotState = jdbcConnection.getReplicationSlotState(slotName, pluginName);
        }
        if (slotState == null) {
            throw new IllegalStateException(
                    String.format(
                            "The replication slot is not ready after %d seconds.", 2 * retryTimes));
        }
    }
}
