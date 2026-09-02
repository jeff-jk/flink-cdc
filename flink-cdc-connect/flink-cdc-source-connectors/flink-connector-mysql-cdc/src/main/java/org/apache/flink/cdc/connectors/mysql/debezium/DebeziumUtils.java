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

package org.apache.flink.cdc.connectors.mysql.debezium;

import org.apache.flink.cdc.connectors.mysql.source.config.MySqlSourceConfig;
import org.apache.flink.cdc.connectors.mysql.source.connection.JdbcConnectionFactory;
import org.apache.flink.cdc.connectors.mysql.source.offset.BinlogOffset;
import org.apache.flink.cdc.connectors.mysql.source.utils.TableDiscoveryUtils;
import org.apache.flink.util.FlinkRuntimeException;

import com.github.shyiko.mysql.binlog.BinaryLogClient;
import com.github.shyiko.mysql.binlog.event.EventData;
import com.github.shyiko.mysql.binlog.event.EventHeaderV4;
import com.github.shyiko.mysql.binlog.event.RotateEventData;
import io.debezium.bean.StandardBeanNames;
import io.debezium.config.Configuration;
import io.debezium.connector.base.QueueProviderServiceProvider;
import io.debezium.connector.binlog.jdbc.BinlogSystemVariables;
import io.debezium.connector.common.DebeziumHeaderProducerProvider;
import io.debezium.connector.mysql.MySqlConnectorConfig;
import io.debezium.connector.mysql.MySqlDatabaseSchema;
import io.debezium.connector.mysql.MySqlPartition;
import io.debezium.connector.mysql.MySqlTaskContext;
import io.debezium.connector.mysql.jdbc.MySqlConnection;
import io.debezium.connector.mysql.jdbc.MySqlConnectionConfiguration;
import io.debezium.connector.mysql.jdbc.MySqlValueConverters;
import io.debezium.converters.custom.CustomConverterServiceProvider;
import io.debezium.jdbc.JdbcConfiguration;
import io.debezium.jdbc.JdbcConnection;
import io.debezium.processors.PostProcessorRegistryServiceProvider;
import io.debezium.relational.CustomConverterRegistry;
import io.debezium.relational.RelationalDatabaseConnectorConfig;
import io.debezium.relational.Selectors;
import io.debezium.relational.TableId;
import io.debezium.relational.Tables;
import io.debezium.schema.SchemaNameAdjuster;
import io.debezium.service.spi.ServiceRegistry;
import io.debezium.snapshot.SnapshotLockProvider;
import io.debezium.snapshot.SnapshotQueryProvider;
import io.debezium.snapshot.SnapshotterServiceProvider;
import io.debezium.spi.topic.TopicNamingStrategy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.function.Predicate;

/** Utilities related to Debezium. */
public class DebeziumUtils {
    private static final String QUOTED_CHARACTER = "`";

    private static final Logger LOG = LoggerFactory.getLogger(DebeziumUtils.class);

    /** Creates and opens a new {@link JdbcConnection} backing connection pool. */
    public static JdbcConnection openJdbcConnection(MySqlSourceConfig sourceConfig) {
        JdbcConnection jdbc =
                new JdbcConnection(
                        JdbcConfiguration.adapt(sourceConfig.getDbzConfiguration()),
                        new JdbcConnectionFactory(sourceConfig),
                        QUOTED_CHARACTER,
                        QUOTED_CHARACTER);
        try {
            jdbc.connect();
        } catch (Exception e) {
            LOG.error("Failed to open MySQL connection", e);
            throw new FlinkRuntimeException(e);
        }
        return jdbc;
    }

    /** Creates a new {@link MySqlConnection}, but not open the connection. */
    public static MySqlConnection createMySqlConnection(MySqlSourceConfig sourceConfig) {
        return createMySqlConnection(
                sourceConfig.getDbzConfiguration(), sourceConfig.getJdbcProperties());
    }

    /** Creates a new {@link MySqlConnection}, but not open the connection. */
    public static MySqlConnection createMySqlConnection(
            Configuration dbzConfiguration, Properties jdbcProperties) {
        return new MySqlConnection(
                new MySqlConnectionConfiguration(dbzConfiguration, jdbcProperties));
    }

    /**
     * Creates the single {@link MySqlPartition} that Flink's MySQL source works with.
     *
     * <p>This mirrors Debezium's own {@code MySqlPartition.Provider}, which builds the partition
     * from {@code topic.prefix} plus {@link RelationalDatabaseConnectorConfig#DATABASE_NAME
     * database.dbname}. The MySQL connector never sets {@code database.dbname} — not in Debezium
     * either, as a MySQL task captures a <em>set</em> of databases selected by {@code
     * database.include.list} — so the database name is normally {@code null}. It is not part of the
     * source-partition key ({@link
     * io.debezium.connector.binlog.BinlogPartition#getSourcePartition()} uses the server name
     * alone); its only consumer is the {@code dbz.databaseName} MDC key set by {@link
     * io.debezium.relational.AbstractPartition#getLoggingContext()}. Keeping the lookup means a
     * user who explicitly passes {@code debezium.database.dbname} still gets it in the logging
     * context, exactly as with the Debezium connector.
     */
    public static MySqlPartition createMySqlPartition(MySqlSourceConfig sourceConfig) {
        return new MySqlPartition(
                sourceConfig.getMySqlConnectorConfig().getLogicalName(),
                sourceConfig
                        .getDbzConfiguration()
                        .getString(RelationalDatabaseConnectorConfig.DATABASE_NAME.name()));
    }

    /** Creates a new {@link BinaryLogClient} for consuming mysql binlog. */
    public static BinaryLogClient createBinaryClient(Configuration dbzConfiguration) {
        final MySqlConnectorConfig connectorConfig = new MySqlConnectorConfig(dbzConfiguration);
        return new BinaryLogClient(
                connectorConfig.getHostName(),
                connectorConfig.getPort(),
                connectorConfig.getUserName(),
                connectorConfig.getPassword());
    }

    /**
     * Registers the Debezium service providers on the config's {@link ServiceRegistry}, mirroring
     * what {@code BaseSourceTask#registerServiceProviders} does for the Kafka Connect runtime.
     * Debezium 3.x resolves the Snapshotter, CustomConverterRegistry, DebeziumHeaderProducer, etc.
     * through this registry, and Flink does not go through {@code BaseSourceTask}.
     */
    public static void registerServiceProviders(MySqlConnectorConfig config) {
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

    /** Creates a new {@link MySqlDatabaseSchema} to monitor the latest MySql database schemas. */
    public static MySqlDatabaseSchema createMySqlDatabaseSchema(
            MySqlConnectorConfig dbzMySqlConfig, boolean isTableIdCaseSensitive) {
        return createMySqlDatabaseSchema(
                dbzMySqlConfig,
                isTableIdCaseSensitive,
                new MySqlTaskContext(dbzMySqlConfig.getConfig(), dbzMySqlConfig));
    }

    /**
     * Creates a new {@link MySqlDatabaseSchema}. Since Debezium 3.x the schema needs the {@code
     * CdcSourceTaskContext} (for metric tags / logging context) and the {@code
     * CustomConverterRegistry} resolved from the connector's service registry.
     */
    public static MySqlDatabaseSchema createMySqlDatabaseSchema(
            MySqlConnectorConfig dbzMySqlConfig,
            boolean isTableIdCaseSensitive,
            MySqlTaskContext taskContext) {
        TopicNamingStrategy<TableId> topicNamingStrategy =
                dbzMySqlConfig.getTopicNamingStrategy(MySqlConnectorConfig.TOPIC_NAMING_STRATEGY);
        SchemaNameAdjuster schemaNameAdjuster = dbzMySqlConfig.schemaNameAdjuster();
        MySqlValueConverters valueConverters = getValueConverters(dbzMySqlConfig);
        CustomConverterRegistry converterRegistry =
                dbzMySqlConfig.getServiceRegistry().tryGetService(CustomConverterRegistry.class);
        return new MySqlDatabaseSchema(
                dbzMySqlConfig,
                valueConverters,
                topicNamingStrategy,
                schemaNameAdjuster,
                isTableIdCaseSensitive,
                converterRegistry,
                taskContext);
    }

    /** Fetch current binlog offsets in MySql Server. */
    public static BinlogOffset currentBinlogOffset(MySqlConnection jdbc) {
        String showBinaryLogStatement = jdbc.getShowBinaryLogStatement();
        try {
            return jdbc.queryAndMap(
                    showBinaryLogStatement,
                    rs -> {
                        if (rs.next()) {
                            final String binlogFilename = rs.getString(1);
                            final long binlogPosition = rs.getLong(2);
                            final String gtidSet =
                                    rs.getMetaData().getColumnCount() > 4 ? rs.getString(5) : null;
                            return BinlogOffset.builder()
                                    .setBinlogFilePosition(binlogFilename, binlogPosition)
                                    .setGtidSet(gtidSet)
                                    .build();
                        } else {
                            throw new FlinkRuntimeException(
                                    "Cannot read the binlog filename and position via '"
                                            + showBinaryLogStatement
                                            + "'. Make sure your server is correctly configured");
                        }
                    });
        } catch (SQLException e) {
            throw new FlinkRuntimeException(
                    "Cannot read the binlog filename and position via '"
                            + showBinaryLogStatement
                            + "'. Make sure your server is correctly configured",
                    e);
        }
    }

    /** Create a TableFilter by database name and table name. */
    public static Tables.TableFilter createTableFilter(String database, String table) {
        final Selectors.TableSelectionPredicateBuilder eligibleTables =
                Selectors.tableSelector().includeDatabases(database);

        Predicate<TableId> tablePredicate = eligibleTables.includeTables(table).build();

        Predicate<TableId> finalTablePredicate =
                tablePredicate.and(
                        Tables.TableFilter.fromPredicate(MySqlConnectorConfig::isNotBuiltInTable)
                                ::isIncluded);
        return finalTablePredicate::test;
    }

    // --------------------------------------------------------------------------------------------

    /** Mirrors {@code MySqlConnectorTask#getValueConverters} of Debezium 3.6. */
    public static MySqlValueConverters getValueConverters(MySqlConnectorConfig dbzMySqlConfig) {
        return new MySqlValueConverters(
                dbzMySqlConfig.getDecimalMode(),
                dbzMySqlConfig.getTemporalPrecisionMode(),
                dbzMySqlConfig.getBigIntUnsignedHandlingMode().asBigIntUnsignedMode(),
                dbzMySqlConfig.binaryHandlingMode(),
                dbzMySqlConfig.isTimeAdjustedEnabled()
                        ? MySqlValueConverters::adjustTemporal
                        : x -> x,
                dbzMySqlConfig.getEventConvertingFailureHandlingMode(),
                dbzMySqlConfig.getServiceRegistry());
    }

    public static List<TableId> discoverCapturedTables(
            JdbcConnection jdbc, MySqlSourceConfig sourceConfig) {

        final List<TableId> capturedTableIds;
        try {
            capturedTableIds =
                    TableDiscoveryUtils.listTables(
                            jdbc, sourceConfig.getDatabaseFilter(), sourceConfig.getTableFilter());
        } catch (SQLException e) {
            throw new FlinkRuntimeException("Failed to discover captured tables", e);
        }
        if (capturedTableIds.isEmpty()) {
            throw new IllegalArgumentException(
                    String.format(
                            "No matched tables found. Please verify:\n1) The configured database(s) [%s] and table(s) [%s] exist;\n2) The MySQL user has sufficient permissions to access them.",
                            sourceConfig.getDatabaseList(), sourceConfig.getTableList()));
        }
        return capturedTableIds;
    }

    public static boolean isTableIdCaseSensitive(JdbcConnection connection) {
        return !"0"
                .equals(
                        readMySqlSystemVariables(connection)
                                .get(BinlogSystemVariables.LOWER_CASE_TABLE_NAMES));
    }

    public static Map<String, String> readMySqlSystemVariables(JdbcConnection connection) {
        // Read the system variables from the MySQL instance and get the current database name ...
        return querySystemVariables(connection, "SHOW VARIABLES");
    }

    private static Map<String, String> querySystemVariables(
            JdbcConnection connection, String statement) {
        final Map<String, String> variables = new HashMap<>();
        try {
            connection.query(
                    statement,
                    rs -> {
                        while (rs.next()) {
                            String varName = rs.getString(1);
                            String value = rs.getString(2);
                            if (varName != null && value != null) {
                                variables.put(varName, value);
                            }
                        }
                    });
        } catch (SQLException e) {
            throw new FlinkRuntimeException("Error reading MySQL variables: " + e.getMessage(), e);
        }

        return variables;
    }

    public static BinlogOffset findBinlogOffset(
            long targetMs, MySqlConnection connection, MySqlSourceConfig mySqlSourceConfig) {
        MySqlConnectionConfiguration config = connection.connectionConfig();
        BinaryLogClient client =
                new BinaryLogClient(
                        config.hostname(), config.port(), config.username(), config.password());
        if (mySqlSourceConfig.getServerIdRange() != null) {
            client.setServerId(mySqlSourceConfig.getServerIdRange().getStartServerId());
        }
        List<String> binlogFiles = new ArrayList<>();
        JdbcConnection.ResultSetConsumer rsc =
                rs -> {
                    while (rs.next()) {
                        String fileName = rs.getString(1);
                        long fileSize = rs.getLong(2);
                        if (fileSize > 0) {
                            binlogFiles.add(fileName);
                        }
                    }
                };

        try {
            connection.query("SHOW BINARY LOGS", rsc);
            LOG.info("Total search binlog: {}", binlogFiles);

            if (binlogFiles.isEmpty()) {
                return BinlogOffset.ofBinlogFilePosition("", 0);
            }

            String binlogName = searchBinlogName(client, targetMs, binlogFiles);
            return BinlogOffset.ofBinlogFilePosition(binlogName, 0);
        } catch (Exception e) {
            throw new FlinkRuntimeException(e);
        }
    }

    private static String searchBinlogName(
            BinaryLogClient client, long targetMs, List<String> binlogFiles)
            throws IOException, InterruptedException {
        int startIdx = 0;
        int endIdx = binlogFiles.size() - 1;

        while (startIdx <= endIdx) {
            int mid = startIdx + (endIdx - startIdx) / 2;
            long midTs = getBinlogTimestamp(client, binlogFiles.get(mid));
            if (midTs < targetMs) {
                startIdx = mid + 1;
            } else if (targetMs < midTs) {
                endIdx = mid - 1;
            } else {
                return binlogFiles.get(mid);
            }
        }

        return endIdx < 0 ? binlogFiles.get(0) : binlogFiles.get(endIdx);
    }

    private static long getBinlogTimestamp(BinaryLogClient client, String binlogFile)
            throws IOException, InterruptedException {

        ArrayBlockingQueue<Long> binlogTimestamps = new ArrayBlockingQueue<>(1);
        BinaryLogClient.EventListener eventListener =
                event -> {
                    EventData data = event.getData();
                    if (data instanceof RotateEventData) {
                        // We skip RotateEventData because it does not contain the timestamp we are
                        // interested in.
                        return;
                    }

                    EventHeaderV4 header = event.getHeader();
                    long timestamp = header.getTimestamp();
                    if (timestamp > 0) {
                        binlogTimestamps.offer(timestamp);
                        try {
                            client.disconnect();
                        } catch (IOException e) {
                            throw new RuntimeException(e);
                        }
                    }
                };

        try {
            client.registerEventListener(eventListener);
            client.setBinlogFilename(binlogFile);
            client.setBinlogPosition(0);

            LOG.info("begin parse binlog: {}", binlogFile);
            client.connect();
        } finally {
            client.unregisterEventListener(eventListener);
        }
        return binlogTimestamps.take();
    }
}
