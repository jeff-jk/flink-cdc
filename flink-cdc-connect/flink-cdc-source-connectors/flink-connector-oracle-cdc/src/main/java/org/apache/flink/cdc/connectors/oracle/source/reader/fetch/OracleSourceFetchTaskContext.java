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

package org.apache.flink.cdc.connectors.oracle.source.reader.fetch;

import org.apache.flink.cdc.common.annotation.VisibleForTesting;
import org.apache.flink.cdc.connectors.base.WatermarkDispatcher;
import org.apache.flink.cdc.connectors.base.config.JdbcSourceConfig;
import org.apache.flink.cdc.connectors.base.dialect.JdbcDataSourceDialect;
import org.apache.flink.cdc.connectors.base.relational.JdbcSourceEventDispatcher;
import org.apache.flink.cdc.connectors.base.source.EmbeddedFlinkDatabaseHistory;
import org.apache.flink.cdc.connectors.base.source.meta.offset.Offset;
import org.apache.flink.cdc.connectors.base.source.meta.split.SourceSplitBase;
import org.apache.flink.cdc.connectors.base.source.reader.external.JdbcSourceFetchTaskContext;
import org.apache.flink.cdc.connectors.base.utils.SourceRecordUtils;
import org.apache.flink.cdc.connectors.base.utils.SplitKeyUtils;
import org.apache.flink.cdc.connectors.oracle.connection.OracleSourceConnection;
import org.apache.flink.cdc.connectors.oracle.connection.OracleSourceConnectionFactory;
import org.apache.flink.cdc.connectors.oracle.source.config.OracleSourceConfig;
import org.apache.flink.cdc.connectors.oracle.source.handler.OracleSchemaChangeEventHandler;
import org.apache.flink.cdc.connectors.oracle.source.meta.offset.RedoLogOffset;
import org.apache.flink.cdc.connectors.oracle.source.utils.OracleConnectionUtils;
import org.apache.flink.cdc.connectors.oracle.source.utils.OracleUtils;
import org.apache.flink.cdc.connectors.oracle.util.ChunkUtils;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.util.FlinkRuntimeException;

import io.debezium.bean.StandardBeanNames;
import io.debezium.config.CommonConnectorConfig;
import io.debezium.connector.base.ChangeEventQueue;
import io.debezium.connector.base.QueueProviderServiceProvider;
import io.debezium.connector.common.DebeziumHeaderProducerProvider;
import io.debezium.connector.oracle.OracleChangeEventSourceMetricsFactory;
import io.debezium.connector.oracle.OracleConnectorConfig;
import io.debezium.connector.oracle.OracleDatabaseSchema;
import io.debezium.connector.oracle.OracleErrorHandler;
import io.debezium.connector.oracle.OracleOffsetContext;
import io.debezium.connector.oracle.OraclePartition;
import io.debezium.connector.oracle.OracleTaskContext;
import io.debezium.connector.oracle.SourceInfo;
import io.debezium.connector.oracle.jdbc.OracleConnectionFactory;
import io.debezium.connector.oracle.logminer.LogMinerChangeRecordEmitter;
import io.debezium.connector.oracle.logminer.LogMinerStreamingChangeEventSourceMetrics;
import io.debezium.connector.oracle.logminer.buffered.BufferedLogMinerOracleOffsetContextLoader;
import io.debezium.converters.custom.CustomConverterServiceProvider;
import io.debezium.data.Envelope;
import io.debezium.pipeline.DataChangeEvent;
import io.debezium.pipeline.ErrorHandler;
import io.debezium.pipeline.metrics.SnapshotChangeEventSourceMetrics;
import io.debezium.pipeline.source.spi.EventMetadataProvider;
import io.debezium.pipeline.spi.OffsetContext;
import io.debezium.pipeline.spi.Offsets;
import io.debezium.processors.PostProcessorRegistryServiceProvider;
import io.debezium.relational.Table;
import io.debezium.relational.TableId;
import io.debezium.relational.Tables;
import io.debezium.service.spi.ServiceRegistry;
import io.debezium.snapshot.SnapshotLockProvider;
import io.debezium.snapshot.SnapshotQueryProvider;
import io.debezium.snapshot.SnapshotterService;
import io.debezium.snapshot.SnapshotterServiceProvider;
import io.debezium.spi.schema.DataCollectionId;
import io.debezium.spi.topic.TopicNamingStrategy;
import io.debezium.util.Collect;
import io.debezium.util.Strings;
import oracle.sql.ROWID;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.header.Header;
import org.apache.kafka.connect.source.SourceRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.SQLException;
import java.time.Instant;
import java.util.Map;

import static org.apache.flink.cdc.connectors.oracle.source.utils.OracleConnectionUtils.createOracleConnection;
import static org.apache.flink.cdc.connectors.oracle.util.ChunkUtils.getChunkKeyColumn;

/** The context for fetch task that fetching data of snapshot split from Oracle data source. */
public class OracleSourceFetchTaskContext extends JdbcSourceFetchTaskContext {

    private static final Logger LOG = LoggerFactory.getLogger(OracleSourceFetchTaskContext.class);

    private final OracleSourceConnection connection;
    private final OracleEventMetadataProvider metadataProvider;

    private OracleDatabaseSchema databaseSchema;
    private OracleTaskContext taskContext;
    private OracleOffsetContext offsetContext;
    private OraclePartition partition;

    private SnapshotChangeEventSourceMetrics<OraclePartition> snapshotChangeEventSourceMetrics;
    private LogMinerStreamingChangeEventSourceMetrics streamingChangeEventSourceMetrics;
    private TopicNamingStrategy<TableId> topicNamingStrategy;
    private OracleConnectionFactory connectionFactory;
    private SnapshotterService snapshotterService;
    private JdbcSourceEventDispatcher<OraclePartition> dispatcher;
    private ChangeEventQueue<DataChangeEvent> queue;
    private OracleErrorHandler errorHandler;

    public OracleSourceFetchTaskContext(
            JdbcSourceConfig sourceConfig, JdbcDataSourceDialect dataSourceDialect) {
        super(sourceConfig, dataSourceDialect);
        this.connection = createOracleConnection(sourceConfig.getDbzConfiguration());
        this.metadataProvider = new OracleEventMetadataProvider();
    }

    @Override
    public void configure(SourceSplitBase sourceSplitBase) {
        // initial stateful objects
        final OracleConnectorConfig connectorConfig = getDbzConnectorConfig();
        // Debezium 3.x resolves the snapshotter, custom converters and the header producer via the
        // service registry instead of the old static SPI lookups. Flink bypasses BaseSourceTask, so
        // the beans/providers BaseSourceTask#registerServiceProviders would install have to be
        // registered here.
        registerServiceProviders(connectorConfig);
        this.snapshotterService =
                connectorConfig.getServiceRegistry().tryGetService(SnapshotterService.class);
        this.topicNamingStrategy =
                connectorConfig.getTopicNamingStrategy(CommonConnectorConfig.TOPIC_NAMING_STRATEGY);
        this.connectionFactory =
                new OracleSourceConnectionFactory(
                        OracleConnectionUtils.toJdbcConfiguration(connectorConfig.getJdbcConfig()),
                        connection);
        EmbeddedFlinkDatabaseHistory.registerHistory(
                sourceConfig
                        .getDbzConfiguration()
                        .getString(EmbeddedFlinkDatabaseHistory.DATABASE_HISTORY_INSTANCE_NAME),
                sourceSplitBase.getTableSchemas().values());
        this.taskContext = new OracleTaskContext(connectorConfig.getConfig(), connectorConfig);
        // The DebeziumHeaderProducer service resolves the task context through the bean registry.
        connectorConfig
                .getBeanRegistry()
                .add(StandardBeanNames.CDC_SOURCE_TASK_CONTEXT, taskContext);
        this.databaseSchema =
                OracleUtils.createOracleDatabaseSchema(connectorConfig, connection, taskContext);
        // todo logMiner or xStream
        this.offsetContext =
                loadStartingOffsetState(
                        new BufferedLogMinerOracleOffsetContextLoader(connectorConfig),
                        sourceSplitBase);
        // Mirrors OraclePartition.Provider#getPartitions in Debezium 3.6.
        this.partition =
                new OraclePartition(
                        connectorConfig.getLogicalName(),
                        Strings.isNullOrBlank(connectorConfig.getPdbName())
                                ? connectorConfig.getDatabaseName()
                                : connectorConfig.getPdbName());
        validateAndLoadDatabaseHistory(offsetContext, databaseSchema);
        final int queueSize =
                sourceSplitBase.isSnapshotSplit()
                        ? getSourceConfig().getSplitSize()
                        : getSourceConfig().getDbzConnectorConfig().getMaxQueueSize();
        this.queue =
                new ChangeEventQueue.Builder<DataChangeEvent>()
                        .pollInterval(connectorConfig.getPollInterval())
                        .maxBatchSize(connectorConfig.getMaxBatchSize())
                        .maxQueueSize(queueSize)
                        .maxQueueSizeInBytes(connectorConfig.getMaxQueueSizeInBytes())
                        .loggingContextSupplier(
                                () ->
                                        taskContext.configureLoggingContext(
                                                "oracle-cdc-connector-task"))
                        // do not buffer any element, we use signal event
                        // .buffering()
                        .build();
        this.dispatcher =
                new JdbcSourceEventDispatcher<>(
                        connectorConfig,
                        topicNamingStrategy,
                        databaseSchema,
                        queue,
                        connectorConfig.getTableFilters().dataCollectionFilter(),
                        DataChangeEvent::new,
                        metadataProvider,
                        schemaNameAdjuster,
                        new OracleSchemaChangeEventHandler());

        this.streamingChangeEventSourceMetrics =
                new LogMinerStreamingChangeEventSourceMetrics(
                        taskContext,
                        queue,
                        metadataProvider,
                        connectorConfig,
                        databaseSchema::tableIds);
        final OracleChangeEventSourceMetricsFactory changeEventSourceMetricsFactory =
                new OracleChangeEventSourceMetricsFactory(streamingChangeEventSourceMetrics);
        this.snapshotChangeEventSourceMetrics =
                changeEventSourceMetricsFactory.getSnapshotMetrics(
                        taskContext, queue, metadataProvider);
        this.errorHandler = new OracleErrorHandler(connectorConfig, queue, null);
    }

    @Override
    public OracleSourceConfig getSourceConfig() {
        return (OracleSourceConfig) sourceConfig;
    }

    public OracleSourceConnection getConnection() {
        return connection;
    }

    public OracleConnectionFactory getConnectionFactory() {
        return connectionFactory;
    }

    public SnapshotterService getSnapshotterService() {
        return snapshotterService;
    }

    @Override
    public OracleConnectorConfig getDbzConnectorConfig() {
        return (OracleConnectorConfig) super.getDbzConnectorConfig();
    }

    @Override
    public OracleOffsetContext getOffsetContext() {
        return offsetContext;
    }

    public SnapshotChangeEventSourceMetrics<OraclePartition> getSnapshotChangeEventSourceMetrics() {
        return snapshotChangeEventSourceMetrics;
    }

    public LogMinerStreamingChangeEventSourceMetrics getStreamingChangeEventSourceMetrics() {
        return streamingChangeEventSourceMetrics;
    }

    @Override
    public ErrorHandler getErrorHandler() {
        return errorHandler;
    }

    @Override
    public OracleDatabaseSchema getDatabaseSchema() {
        return databaseSchema;
    }

    @Override
    public RowType getSplitType(Table table) {
        OracleSourceConfig oracleSourceConfig = getSourceConfig();
        return ChunkUtils.getSplitType(
                getChunkKeyColumn(table, oracleSourceConfig.getChunkKeyColumn()));
    }

    @Override
    public boolean isRecordBetween(SourceRecord record, Object[] splitStart, Object[] splitEnd) {
        RowType splitKeyType =
                getSplitType(getDatabaseSchema().tableFor(SourceRecordUtils.getTableId(record)));

        // RowId is chunk key column by default, compare RowId
        if (splitKeyType.getFieldNames().contains(ROWID.class.getSimpleName())) {
            ROWID rowId = null;
            try {
                rowId = new ROWID(extractRowId(record));
            } catch (SQLException e) {
                LOG.error("{} can not convert to RowId", record);
            }
            Object[] rowIds = new ROWID[] {rowId};
            return SplitKeyUtils.splitKeyRangeContains(rowIds, splitStart, splitEnd);
        } else {
            // config chunk key column compare
            Object[] key = SplitKeyUtils.getSplitKey(splitKeyType, record, getSchemaNameAdjuster());
            return SplitKeyUtils.splitKeyRangeContains(key, splitStart, splitEnd);
        }
    }

    /**
     * Reads the Oracle ROWID that {@link LogMinerChangeRecordEmitter} attaches to every streamed
     * change record.
     *
     * <p>Looked up <em>by name</em>. This used to be {@code ((ConnectHeaders)
     * record.headers()).iterator().next().value()}, which relies on the ROWID being the only
     * header, or at least the first one. That is not a contract Debezium offers: {@code
     * RelationalChangeRecordEmitter#emitUpdateAsPrimaryKeyChangeRecord} adds {@code
     * __debezium.newkey}/{@code __debezium.oldkey} to the same header set, and with {@code
     * extended.headers.enabled} {@code EventDispatcher#getExtendedHeaders} merges in whatever
     * {@code DebeziumHeaderProducer} contributes. Position happens to still work in 3.6.1; naming
     * makes it not matter.
     *
     * @throws FlinkRuntimeException if the header is absent. That means {@link
     *     LogMinerChangeRecordEmitter#getEmitConnectHeaders()} could not read a ROWID off the
     *     offset context — the one condition under which a ROWID-keyed split cannot be evaluated.
     *     Previously the same situation surfaced as a bare {@link java.util.NoSuchElementException}
     *     from the iterator, which named neither the record nor the missing header.
     */
    @VisibleForTesting
    static String extractRowId(SourceRecord record) {
        for (Header header : record.headers()) {
            if (LogMinerChangeRecordEmitter.ROWID_HEADER.equals(header.key())
                    && header.value() != null) {
                return header.value().toString();
            }
        }
        throw new FlinkRuntimeException(
                String.format(
                        "Change record carries no '%s' header, so it cannot be matched against the"
                                + " snapshot split's ROWID range. Record: %s",
                        LogMinerChangeRecordEmitter.ROWID_HEADER, record));
    }

    @Override
    public boolean supportsSplitKeyOptimization() {
        return false;
    }

    @Override
    public JdbcSourceEventDispatcher<OraclePartition> getEventDispatcher() {
        return dispatcher;
    }

    @Override
    public WatermarkDispatcher getWaterMarkDispatcher() {
        return dispatcher;
    }

    @Override
    public ChangeEventQueue<DataChangeEvent> getQueue() {
        return queue;
    }

    public OraclePartition getPartition() {
        return partition;
    }

    @Override
    public Tables.TableFilter getTableFilter() {
        return getDbzConnectorConfig().getTableFilters().dataCollectionFilter();
    }

    @Override
    public Offset getStreamOffset(SourceRecord sourceRecord) {
        return OracleUtils.getRedoLogPosition(sourceRecord);
    }

    @Override
    public void close() throws Exception {
        connection.close();
    }

    /** Loads the connector's persistent offset (if present) via the given loader. */
    private OracleOffsetContext loadStartingOffsetState(
            OffsetContext.Loader<OracleOffsetContext> loader, SourceSplitBase oracleSplit) {
        Offset offset =
                oracleSplit.isSnapshotSplit()
                        ? RedoLogOffset.INITIAL_OFFSET
                        : oracleSplit.asStreamSplit().getStartingOffset();

        return loader.load(offset.getOffset());
    }

    private void validateAndLoadDatabaseHistory(
            OracleOffsetContext offset, OracleDatabaseSchema schema) {
        schema.initializeStorage();
        try {
            // Debezium 3.x: HistorizedRelationalDatabaseSchema#recover now declares
            // InterruptedException (schema history recovery can block).
            schema.recover(Offsets.of(partition, offset));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new FlinkRuntimeException("Interrupted while recovering database history", e);
        }
    }

    /**
     * Registers the Debezium service providers on the config's {@link ServiceRegistry}, mirroring
     * what {@code BaseSourceTask#registerServiceProviders} does for the Kafka Connect runtime.
     * Debezium 3.x resolves the Snapshotter, CustomConverterRegistry, DebeziumHeaderProducer, etc.
     * through this registry.
     */
    private static void registerServiceProviders(OracleConnectorConfig config) {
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

    /** Copied from debezium for accessing here. */
    public static class OracleEventMetadataProvider implements EventMetadataProvider {
        @Override
        public Instant getEventTimestamp(
                DataCollectionId source, OffsetContext offset, Object key, Struct value) {
            if (value == null) {
                return null;
            }
            final Struct sourceInfo = value.getStruct(Envelope.FieldName.SOURCE);
            if (source == null) {
                return null;
            }
            final Long timestamp = sourceInfo.getInt64(SourceInfo.TIMESTAMP_KEY);
            return timestamp == null ? null : Instant.ofEpochMilli(timestamp);
        }

        @Override
        public Map<String, String> getEventSourcePosition(
                DataCollectionId source, OffsetContext offset, Object key, Struct value) {
            if (value == null) {
                return null;
            }
            final Struct sourceInfo = value.getStruct(Envelope.FieldName.SOURCE);
            if (source == null) {
                return null;
            }
            final String scn = sourceInfo.getString(SourceInfo.SCN_KEY);
            return Collect.hashMapOf(SourceInfo.SCN_KEY, scn == null ? "null" : scn);
        }

        @Override
        public String getTransactionId(
                DataCollectionId source, OffsetContext offset, Object key, Struct value) {
            if (value == null) {
                return null;
            }
            final Struct sourceInfo = value.getStruct(Envelope.FieldName.SOURCE);
            if (source == null) {
                return null;
            }
            return sourceInfo.getString(SourceInfo.TXID_KEY);
        }
    }
}
