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

package org.apache.flink.cdc.connectors.mysql.debezium.task.context;

import org.apache.flink.cdc.connectors.mysql.debezium.DebeziumUtils;
import org.apache.flink.cdc.connectors.mysql.debezium.EmbeddedFlinkDatabaseHistory;
import org.apache.flink.cdc.connectors.mysql.debezium.dispatcher.EventDispatcherImpl;
import org.apache.flink.cdc.connectors.mysql.debezium.dispatcher.SignalEventDispatcher;
import org.apache.flink.cdc.connectors.mysql.source.config.MySqlSourceConfig;
import org.apache.flink.cdc.connectors.mysql.source.offset.BinlogOffset;
import org.apache.flink.cdc.connectors.mysql.source.split.MySqlSplit;
import org.apache.flink.util.FlinkRuntimeException;

import com.github.shyiko.mysql.binlog.BinaryLogClient;
import io.debezium.bean.StandardBeanNames;
import io.debezium.connector.AbstractSourceInfo;
import io.debezium.connector.base.ChangeEventQueue;
import io.debezium.connector.mysql.MySqlChangeEventSourceMetricsFactory;
import io.debezium.connector.mysql.MySqlConnectorConfig;
import io.debezium.connector.mysql.MySqlDatabaseSchema;
import io.debezium.connector.mysql.MySqlOffsetContext;
import io.debezium.connector.mysql.MySqlPartition;
import io.debezium.connector.mysql.MySqlStreamingChangeEventSourceMetrics;
import io.debezium.connector.mysql.gtid.GtidUtils;
import io.debezium.connector.mysql.gtid.MySqlGtidSet;
import io.debezium.connector.mysql.jdbc.MySqlConnection;
import io.debezium.data.Envelope;
import io.debezium.pipeline.DataChangeEvent;
import io.debezium.pipeline.ErrorHandler;
import io.debezium.pipeline.EventDispatcher;
import io.debezium.pipeline.metrics.SnapshotChangeEventSourceMetrics;
import io.debezium.pipeline.metrics.StreamingChangeEventSourceMetrics;
import io.debezium.pipeline.source.spi.EventMetadataProvider;
import io.debezium.pipeline.spi.OffsetContext;
import io.debezium.pipeline.spi.Offsets;
import io.debezium.relational.TableId;
import io.debezium.schema.SchemaNameAdjuster;
import io.debezium.snapshot.SnapshotterService;
import io.debezium.spi.schema.DataCollectionId;
import io.debezium.spi.topic.TopicNamingStrategy;
import io.debezium.util.Clock;
import io.debezium.util.Collect;
import org.apache.kafka.connect.data.Struct;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.apache.flink.cdc.connectors.mysql.source.offset.BinlogOffset.BINLOG_FILENAME_OFFSET_KEY;
import static org.apache.flink.cdc.connectors.mysql.source.offset.BinlogOffsetUtils.initializeEffectiveOffset;

/**
 * A stateful task context that contains entries the debezium mysql connector task required.
 *
 * <p>The offset change and schema change should record to MySqlSplitState when emit the record,
 * thus the Flink's state mechanism can help to store/restore when failover happens.
 */
public class StatefulTaskContext implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(StatefulTaskContext.class);
    private static final int DEFAULT_BINLOG_QUEUE_SIZE_IN_SNAPSHOT_SCAN = 1024;
    private static final Clock clock = Clock.SYSTEM;

    private final MySqlSourceConfig sourceConfig;
    private final MySqlConnectorConfig connectorConfig;
    private final MySqlEventMetadataProvider metadataProvider;
    private final SchemaNameAdjuster schemaNameAdjuster;
    private final MySqlConnection connection;

    /**
     * One binlog client is reused for every split this context is configured with. It is not final:
     * a client whose GTID mode has been switched on cannot be switched back (see {@link
     * #replaceBinaryLogClientIfGtidModeLatched(MySqlOffsetContext)}), so it is replaced rather than
     * mutated when a split has to be streamed by binlog file and position.
     */
    private BinaryLogClient binaryLogClient;

    private MySqlDatabaseSchema databaseSchema;
    private MySqlTaskContextImpl taskContext;
    private MySqlOffsetContext offsetContext;
    private MySqlPartition mySqlPartition;
    private TopicNamingStrategy<TableId> topicNamingStrategy;
    private SnapshotChangeEventSourceMetrics<MySqlPartition> snapshotChangeEventSourceMetrics;
    private StreamingChangeEventSourceMetrics<MySqlPartition> streamingChangeEventSourceMetrics;
    private EventDispatcherImpl<TableId> dispatcher;
    private EventDispatcher.SnapshotReceiver<MySqlPartition> snapshotReceiver;
    private SignalEventDispatcher signalEventDispatcher;
    private ChangeEventQueue<DataChangeEvent> queue;
    private ErrorHandler errorHandler;
    private SnapshotterService snapshotterService;

    public StatefulTaskContext(
            MySqlSourceConfig sourceConfig,
            BinaryLogClient binaryLogClient,
            MySqlConnection connection) {
        this.sourceConfig = sourceConfig;
        this.connectorConfig = sourceConfig.getMySqlConnectorConfig();
        this.schemaNameAdjuster = SchemaNameAdjuster.create();
        this.metadataProvider = new MySqlEventMetadataProvider();
        this.binaryLogClient = binaryLogClient;
        this.connection = connection;
    }

    public void configure(MySqlSplit mySqlSplit) {
        // initial stateful objects
        final boolean tableIdCaseInsensitive = connection.isTableIdCaseSensitive();
        // Debezium 3.x resolves the Snapshotter / CustomConverterRegistry / DebeziumHeaderProducer
        // through the connector's service registry, which BaseSourceTask normally populates.
        DebeziumUtils.registerServiceProviders(connectorConfig);
        this.topicNamingStrategy =
                connectorConfig.getTopicNamingStrategy(MySqlConnectorConfig.TOPIC_NAMING_STRATEGY);
        EmbeddedFlinkDatabaseHistory.registerHistory(
                sourceConfig
                        .getDbzConfiguration()
                        .getString(EmbeddedFlinkDatabaseHistory.DATABASE_HISTORY_INSTANCE_NAME),
                mySqlSplit.getTableSchemas().values());

        // The offset context is resolved before anything that captures the binlog client, because
        // it decides whether this split can be streamed with the client that the previous split
        // left behind.
        this.offsetContext =
                loadStartingOffsetState(new MySqlOffsetContext.Loader(connectorConfig), mySqlSplit);
        replaceBinaryLogClientIfGtidModeLatched(offsetContext);

        Optional.ofNullable(databaseSchema).ifPresent(MySqlDatabaseSchema::close);
        // The task context has to exist before the schema in Debezium 3.x.
        this.taskContext = new MySqlTaskContextImpl(connectorConfig, binaryLogClient);
        // The DebeziumHeaderProducer service resolves the task context through the bean registry.
        connectorConfig
                .getBeanRegistry()
                .add(StandardBeanNames.CDC_SOURCE_TASK_CONTEXT, taskContext);
        this.snapshotterService =
                connectorConfig.getServiceRegistry().tryGetService(SnapshotterService.class);
        this.databaseSchema =
                DebeziumUtils.createMySqlDatabaseSchema(
                        connectorConfig, tableIdCaseInsensitive, taskContext);
        this.taskContext.setSchema(databaseSchema);

        this.mySqlPartition = DebeziumUtils.createMySqlPartition(sourceConfig);

        validateAndLoadDatabaseHistory(offsetContext, databaseSchema);

        final int queueSize =
                mySqlSplit.isSnapshotSplit()
                        ? sourceConfig.getSplitSize() + DEFAULT_BINLOG_QUEUE_SIZE_IN_SNAPSHOT_SCAN
                        : connectorConfig.getMaxQueueSize();
        this.queue =
                new ChangeEventQueue.Builder<DataChangeEvent>()
                        .pollInterval(connectorConfig.getPollInterval())
                        .maxBatchSize(connectorConfig.getMaxBatchSize())
                        .maxQueueSize(queueSize)
                        .maxQueueSizeInBytes(connectorConfig.getMaxQueueSizeInBytes())
                        .loggingContextSupplier(
                                () ->
                                        taskContext.configureLoggingContext(
                                                "mysql-cdc-connector-task"))
                        // do not buffer any element, we use signal event
                        // .buffering()
                        .build();
        this.dispatcher =
                new EventDispatcherImpl<>(
                        connectorConfig,
                        topicNamingStrategy,
                        databaseSchema,
                        queue,
                        connectorConfig.getTableFilters().dataCollectionFilter(),
                        DataChangeEvent::new,
                        metadataProvider,
                        schemaNameAdjuster);

        this.snapshotReceiver = dispatcher.getSnapshotChangeEventReceiver();

        this.signalEventDispatcher =
                new SignalEventDispatcher(
                        offsetContext.getOffset(), topicNamingStrategy.schemaChangeTopic(), queue);

        final MySqlChangeEventSourceMetricsFactory changeEventSourceMetricsFactory =
                new MySqlChangeEventSourceMetricsFactory(
                        new MySqlStreamingChangeEventSourceMetrics(
                                taskContext,
                                queue,
                                metadataProvider,
                                databaseSchema::tableIds,
                                binaryLogClient));
        this.snapshotChangeEventSourceMetrics =
                changeEventSourceMetricsFactory.getSnapshotMetrics(
                        taskContext, queue, metadataProvider);
        this.streamingChangeEventSourceMetrics =
                changeEventSourceMetricsFactory.getStreamingMetrics(
                        taskContext, queue, metadataProvider, databaseSchema::tableIds);
        this.errorHandler =
                new MySqlErrorHandler(connectorConfig, queue, taskContext, sourceConfig);
    }

    /**
     * Makes sure the reused {@link BinaryLogClient} does not carry the previous split's GTID state
     * into a split that has to be streamed by binlog file and position.
     *
     * <p>{@code BinaryLogClient#setGtidSet(String)} in {@code mysql-binlog-connector-java 0.41.0}
     * turns GTID mode on (and defaults an unset {@code binlogFilename} to {@code ""}) and there is
     * no way to turn it off again: {@code gtidEnabled} is a private field that is only ever
     * assigned {@code false} in the constructor, and {@code setGtidSet(null)} returns without doing
     * anything. Once any split has installed a GTID set, every later split on the same client is
     * streamed with {@code COM_BINLOG_DUMP_GTID} regardless of the file and position Debezium sets
     * — the server then answers with e.g. {@code Cannot replicate because the source purged
     * required binary logs ... the GTID set sent by the replica is ...}.
     *
     * <p>Flink reuses one client for every split of a subtask (that is the whole point of {@link
     * MySqlTaskContextImpl}), and Debezium picks the streaming mode per split from the restored
     * offset, so the two can disagree — for example when a split restored from a GTID-bearing
     * offset is followed by one that starts from a timestamp or a binlog file and position, or when
     * the server's {@code gtid_mode} changes (or the job fails over to a server without GTIDs)
     * between two splits. Replacing the client is the only way to get back to a clean state.
     *
     * <p>Note this is deliberately conservative: the common orderings (snapshot backfills, then the
     * binlog split; a suspended binlog split being resumed) all keep GTIDs, so the client is
     * normally kept.
     */
    private void replaceBinaryLogClientIfGtidModeLatched(MySqlOffsetContext offsetContext) {
        if (binaryLogClient == null || binaryLogClient.getGtidSet() == null) {
            // GTID mode has not been switched on for this client yet. With
            // MySqlBinlogSplitReadTask#shouldRecoverUsingGtid() in place, Flink only ever calls
            // setGtidSet() with a non-empty set, so "no GTID set" means "GTID mode is still off".
            return;
        }
        final String splitGtidSet = offsetContext.gtidSet();
        final boolean splitStreamsByGtid =
                splitGtidSet != null
                        && !splitGtidSet.trim().isEmpty()
                        && connection.isGtidModeEnabled();
        if (splitStreamsByGtid) {
            return;
        }
        LOG.info(
                "The reused binlog client is in GTID mode (GTID set {}) but this split has to be "
                        + "streamed from a binlog file and position; replacing the client to clear "
                        + "its GTID state.",
                binaryLogClient.getGtidSet());
        final BinaryLogClient staleClient = binaryLogClient;
        this.binaryLogClient = DebeziumUtils.createBinaryClient(sourceConfig.getDbzConfiguration());
        try {
            staleClient.disconnect();
        } catch (Exception e) {
            LOG.warn("Failed to disconnect the replaced binlog client.", e);
        }
    }

    private void validateAndLoadDatabaseHistory(
            MySqlOffsetContext offset, MySqlDatabaseSchema schema) {
        schema.initializeStorage();
        try {
            // Debezium 3.x declares InterruptedException on schema recovery.
            schema.recover(Offsets.of(mySqlPartition, offset));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new FlinkRuntimeException("Interrupted while recovering database history", e);
        }
    }

    /** Loads the connector's persistent offset (if present) via the given loader. */
    protected MySqlOffsetContext loadStartingOffsetState(
            OffsetContext.Loader<MySqlOffsetContext> loader, MySqlSplit mySqlSplit) {
        BinlogOffset offset =
                mySqlSplit.isSnapshotSplit()
                        ? BinlogOffset.ofEarliest()
                        : initializeEffectiveOffset(
                                mySqlSplit.asBinlogSplit().getStartingOffset(),
                                connection,
                                sourceConfig);

        LOG.info("Starting offset is initialized to {}", offset);

        MySqlOffsetContext mySqlOffsetContext = loader.load(offset.getOffset());

        if (!isBinlogAvailable(mySqlOffsetContext)) {
            throw new IllegalStateException(
                    "The connector is trying to read binlog starting at "
                            + mySqlOffsetContext.getSourceInfo()
                            + ", but this is no longer "
                            + "available on the server. Reconfigure the connector to use a snapshot when needed.");
        }
        return mySqlOffsetContext;
    }

    private boolean isBinlogAvailable(MySqlOffsetContext offset) {
        String gtidStr = offset.gtidSet();
        if (gtidStr != null) {
            return checkGtidSet(offset);
        }

        return checkBinlogFilename(offset);
    }

    private boolean checkGtidSet(MySqlOffsetContext offset) {
        String gtidStr = offset.gtidSet();

        if (gtidStr.trim().isEmpty()) {
            return true; // start at beginning ...
        }

        MySqlGtidSet availableGtidSet = connection.knownGtidSet();
        String availableGtidStr = availableGtidSet == null ? null : availableGtidSet.toString();
        if (availableGtidStr == null || availableGtidStr.trim().isEmpty()) {
            // Last offsets had GTIDs but the server does not use them ...
            LOG.warn(
                    "Connector used GTIDs previously, but MySQL does not know of any GTIDs or they are not enabled");
            return false;
        }

        // GTIDs are enabled
        LOG.info("Merging server GTID set {} with restored GTID set {}", availableGtidSet, gtidStr);

        // Based on the current server's GTID, the GTID in MySqlOffsetContext is adjusted to ensure
        // the completeness of
        // the GTID. This is done to address the issue of being unable to recover from a checkpoint
        // in certain startup
        // modes.
        MySqlGtidSet gtidSet =
                GtidUtils.fixRestoredGtidSet(availableGtidSet, new MySqlGtidSet(gtidStr));
        LOG.info("Merged GTID set is {}", gtidSet);

        if (gtidSet.isContainedWithin(availableGtidSet)) {
            LOG.info(
                    "MySQL current GTID set {} does contain the GTID set {} required by the connector.",
                    availableGtidSet,
                    gtidSet);
            // The replication is concept of mysql master-slave replication protocol ...
            final MySqlGtidSet gtidSetToReplicate =
                    connection.subtractGtidSet(availableGtidSet, gtidSet);
            final MySqlGtidSet purgedGtidSet = connection.purgedGtidSet();
            LOG.info("Server has already purged {} GTIDs", purgedGtidSet);
            final MySqlGtidSet nonPurgedGtidSetToReplicate =
                    connection.subtractGtidSet(gtidSetToReplicate, purgedGtidSet);
            LOG.info(
                    "GTID set {} known by the server but not processed yet, for replication are available only GTID set {}",
                    gtidSetToReplicate,
                    nonPurgedGtidSetToReplicate);
            if (!gtidSetToReplicate.equals(nonPurgedGtidSetToReplicate)) {
                LOG.warn("Some of the GTIDs needed to replicate have been already purged");
                return false;
            }
            return true;
        }
        LOG.info("Connector last known GTIDs are {}, but MySQL has {}", gtidSet, availableGtidSet);
        return false;
    }

    private boolean checkBinlogFilename(MySqlOffsetContext offset) {
        String binlogFilename = offset.getSourceInfo().getString(BINLOG_FILENAME_OFFSET_KEY);
        if (binlogFilename == null) {
            return true; // start at current position
        }
        if (binlogFilename.equals("")) {
            return true; // start at beginning
        }

        // Accumulate the available binlog filenames ...
        List<String> logNames = connection.availableBinlogFiles();

        // And compare with the one we're supposed to use ...
        boolean found = logNames.stream().anyMatch(binlogFilename::equals);
        if (!found) {
            LOG.info(
                    "Connector requires binlog file '{}', but MySQL only has {}",
                    binlogFilename,
                    String.join(", ", logNames));
        } else {
            LOG.info("MySQL has the binlog file '{}' required by the connector", binlogFilename);
        }
        return found;
    }

    @Override
    public void close() throws Exception {
        // BinaryLogClient still tries to enqueue records, if this queue is full, it will
        // lead to deadlock. Drain the queue once to unblock the producer thread.
        //
        // This drain must not be allowed to abort the shutdown: since Debezium 3.x a fatal producer
        // failure is recorded on the queue and rethrown by *every* subsequent
        // ChangeEventQueue#poll() call. Letting it propagate from here (as it did) skipped every
        // step below, so a reader that died on a binlog error leaked its binlog client and its
        // keep-alive thread, its JDBC connection, its database schema and its dispatcher for the
        // rest of the JVM's lifetime.
        if (queue != null) {
            try {
                queue.poll();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } catch (RuntimeException e) {
                LOG.debug(
                        "Ignoring the producer failure recorded on the change event queue while closing the task context.",
                        e);
            }
        }
        // Close everything else on a best-effort basis, so that one failing resource cannot leak
        // the others, and report the first failure (with the rest suppressed) to the caller.
        Exception firstError = null;
        firstError = closeSafely(firstError, "MySQL connection", connection);
        firstError =
                closeSafely(
                        firstError,
                        "binary log client",
                        binaryLogClient == null ? null : binaryLogClient::disconnect);
        firstError = closeSafely(firstError, "MySQL database schema", databaseSchema);
        firstError = closeSafely(firstError, "event dispatcher", dispatcher);
        if (firstError != null) {
            throw firstError;
        }
    }

    private static Exception closeSafely(
            Exception firstError, String description, AutoCloseable closeable) {
        if (closeable == null) {
            return firstError;
        }
        try {
            closeable.close();
        } catch (Exception e) {
            LOG.warn("Failed to close the {} of the MySQL task context.", description, e);
            if (firstError == null) {
                return e;
            }
            firstError.addSuppressed(e);
        }
        return firstError;
    }

    /** Copied from debezium for accessing here. */
    public static class MySqlEventMetadataProvider implements EventMetadataProvider {
        public static final String SERVER_ID_KEY = "server_id";

        public static final String GTID_KEY = "gtid";
        public static final String BINLOG_FILENAME_OFFSET_KEY = "file";
        public static final String BINLOG_POSITION_OFFSET_KEY = "pos";
        public static final String BINLOG_ROW_IN_EVENT_OFFSET_KEY = "row";
        public static final String THREAD_KEY = "thread";
        public static final String QUERY_KEY = "query";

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
            final Long timestamp = sourceInfo.getInt64(AbstractSourceInfo.TIMESTAMP_KEY);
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
            return Collect.hashMapOf(
                    BINLOG_FILENAME_OFFSET_KEY,
                    sourceInfo.getString(BINLOG_FILENAME_OFFSET_KEY),
                    BINLOG_POSITION_OFFSET_KEY,
                    Long.toString(sourceInfo.getInt64(BINLOG_POSITION_OFFSET_KEY)),
                    BINLOG_ROW_IN_EVENT_OFFSET_KEY,
                    Integer.toString(sourceInfo.getInt32(BINLOG_ROW_IN_EVENT_OFFSET_KEY)));
        }

        @Override
        public String getTransactionId(
                DataCollectionId source, OffsetContext offset, Object key, Struct value) {
            return ((MySqlOffsetContext) offset).getTransactionId();
        }
    }

    public static Clock getClock() {
        return clock;
    }

    public MySqlSourceConfig getSourceConfig() {
        return sourceConfig;
    }

    public MySqlConnectorConfig getConnectorConfig() {
        return connectorConfig;
    }

    public MySqlConnection getConnection() {
        return connection;
    }

    public BinaryLogClient getBinaryLogClient() {
        return binaryLogClient;
    }

    public MySqlDatabaseSchema getDatabaseSchema() {
        return databaseSchema;
    }

    public MySqlTaskContextImpl getTaskContext() {
        return taskContext;
    }

    public EventDispatcherImpl<TableId> getDispatcher() {
        return dispatcher;
    }

    public EventDispatcher.SnapshotReceiver<MySqlPartition> getSnapshotReceiver() {
        return snapshotReceiver;
    }

    public SignalEventDispatcher getSignalEventDispatcher() {
        return signalEventDispatcher;
    }

    public ChangeEventQueue<DataChangeEvent> getQueue() {
        return queue;
    }

    public ErrorHandler getErrorHandler() {
        return errorHandler;
    }

    public MySqlOffsetContext getOffsetContext() {
        return offsetContext;
    }

    public MySqlPartition getMySqlPartition() {
        return mySqlPartition;
    }

    public TopicNamingStrategy<TableId> getTopicNamingStrategy() {
        return topicNamingStrategy;
    }

    public SnapshotterService getSnapshotterService() {
        return snapshotterService;
    }

    public SnapshotChangeEventSourceMetrics<MySqlPartition> getSnapshotChangeEventSourceMetrics() {
        return snapshotChangeEventSourceMetrics;
    }

    public StreamingChangeEventSourceMetrics<MySqlPartition>
            getStreamingChangeEventSourceMetrics() {
        return streamingChangeEventSourceMetrics;
    }

    public SchemaNameAdjuster getSchemaNameAdjuster() {
        return schemaNameAdjuster;
    }
}
