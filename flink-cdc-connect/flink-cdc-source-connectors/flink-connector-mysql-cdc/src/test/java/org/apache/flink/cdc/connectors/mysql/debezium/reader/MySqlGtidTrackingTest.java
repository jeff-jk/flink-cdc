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

package org.apache.flink.cdc.connectors.mysql.debezium.reader;

import org.apache.flink.cdc.connectors.mysql.debezium.DebeziumUtils;
import org.apache.flink.cdc.connectors.mysql.debezium.GtidSafeBinaryLogClient;
import org.apache.flink.cdc.connectors.mysql.debezium.task.context.StatefulTaskContext;
import org.apache.flink.cdc.connectors.mysql.source.MySqlSourceTestBase;
import org.apache.flink.cdc.connectors.mysql.source.assigners.MySqlBinlogSplitAssigner;
import org.apache.flink.cdc.connectors.mysql.source.config.MySqlSourceConfig;
import org.apache.flink.cdc.connectors.mysql.source.config.MySqlSourceConfigFactory;
import org.apache.flink.cdc.connectors.mysql.source.offset.BinlogOffset;
import org.apache.flink.cdc.connectors.mysql.source.split.MySqlBinlogSplit;
import org.apache.flink.cdc.connectors.mysql.source.split.MySqlBinlogSplitState;
import org.apache.flink.cdc.connectors.mysql.source.split.SourceRecords;
import org.apache.flink.cdc.connectors.mysql.source.utils.RecordUtils;
import org.apache.flink.cdc.connectors.mysql.source.utils.TableDiscoveryUtils;
import org.apache.flink.cdc.connectors.mysql.table.StartupOptions;
import org.apache.flink.cdc.connectors.mysql.testutils.UniqueDatabase;

import com.github.shyiko.mysql.binlog.BinaryLogClient;
import io.debezium.connector.mysql.MySqlConnectorConfig;
import io.debezium.connector.mysql.MySqlDatabaseSchema;
import io.debezium.connector.mysql.MySqlTaskContext;
import io.debezium.connector.mysql.jdbc.MySqlConnection;
import io.debezium.relational.TableId;
import io.debezium.relational.history.TableChanges;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Guards GTID tracking on the incremental source for the startup modes that begin at an explicit
 * binlog file and position.
 *
 * <p>On a server with {@code gtid_mode=ON} and a starting offset that carries no GTID set - which
 * is every {@code earliest-offset}, {@code timestamp} and {@code specific-offset} start - {@code
 * BinlogStreamingChangeEventSource#execute} at Debezium 2.7.4 takes its "No GTID stored in the
 * offset" branch and calls {@code client.setGtidSet("")}. {@link
 * org.apache.flink.cdc.connectors.mysql.debezium.GtidSafeBinaryLogClient} refuses that call, so the
 * client streams by file and position, the way Debezium 1.9.8 did.
 *
 * <p>What must survive that refusal is GTID *tracking*: at 2.7.4 the GTID event handler is
 * registered on {@code isGtidModeEnabled} alone, before any {@code setGtidSet} call, so {@code
 * handleGtidEvent} still fires and still calls {@code MySqlOffsetContext#startGtid}. Records
 * therefore keep {@code source.gtid} and the offset keeps {@code gtids}, which is what lets a
 * failed-over job resume by GTID rather than by file and position. Debezium 3.x moved that
 * registration behind a {@code shouldRecoverUsingGtid()} gate; if this connector is ever retargeted
 * onto a line that has it, or the guard is moved back into the change-event source, these
 * assertions are what fails.
 */
class MySqlGtidTrackingTest extends MySqlSourceTestBase {

    private static final String TEST_USER = "mysqluser";
    private static final String TEST_PASSWORD = "mysqlpw";
    private static final Duration RECORD_POLL_TIMEOUT = Duration.ofSeconds(60);

    private final UniqueDatabase customerDatabase =
            new UniqueDatabase(MYSQL_CONTAINER, "customer", TEST_USER, TEST_PASSWORD);

    private BinaryLogClient binaryLogClient;
    private MySqlConnection mySqlConnection;

    @AfterEach
    void after() throws Exception {
        if (mySqlConnection != null) {
            mySqlConnection.close();
        }
        if (binaryLogClient != null) {
            binaryLogClient.disconnect();
        }
        customerDatabase.dropDatabase();
    }

    /**
     * The one-line structural guard behind the container tests: whatever builds a task context the
     * Debezium way - which is what the deprecated {@code
     * org.apache.flink.cdc.connectors.mysql.MySqlSource} does, through the embedded engine - must
     * get a client that refuses an empty GTID set. Without it, {@code client.setGtidSet("")} in the
     * "No GTID stored in the offset" branch latches the vanilla client into GTID mode with a null
     * GTID set and {@code DumpBinaryLogGtidCommand} throws on connect.
     *
     * <p>Deliberately not asserted through {@code MySqlTaskContextImpl}: that class overrides the
     * getter with the client the incremental source already built, so it would pass whatever the
     * shadow does.
     */
    @Test
    void testDebeziumTaskContextHandsOutAGtidSafeClient() {
        MySqlConnectorConfig connectorConfig =
                getConfig(StartupOptions.latest()).getMySqlConnectorConfig();
        MySqlDatabaseSchema schema = DebeziumUtils.createMySqlDatabaseSchema(connectorConfig, true);
        try {
            assertThat(new MySqlTaskContext(connectorConfig, schema).getBinaryLogClient())
                    .isInstanceOf(GtidSafeBinaryLogClient.class);
        } finally {
            schema.close();
        }
    }

    @Test
    void testEarliestOffsetKeepsGtidTracking() throws Exception {
        customerDatabase.createAndInitialize();
        assertGtidIsTracked(StartupOptions.earliest());
    }

    @Test
    void testTimestampKeepsGtidTracking() throws Exception {
        customerDatabase.createAndInitialize();
        // The boundary is read off the server, not the host: the events asserted on below are
        // stamped by the server's clock, so a host clock that disagrees with the container's must
        // not be able to move it.
        assertGtidIsTracked(StartupOptions.timestamp(currentServerTimeMillis() - 1000));
    }

    @Test
    void testSpecificOffsetKeepsGtidTracking() throws Exception {
        customerDatabase.createAndInitialize();
        MySqlSourceConfig probeConfig = getConfig(StartupOptions.latest());
        final BinlogOffset current;
        try (MySqlConnection jdbc = DebeziumUtils.createMySqlConnection(probeConfig)) {
            current = DebeziumUtils.currentBinlogOffset(jdbc);
        }
        // Deliberately file + position only, with no GTID set: that is the shape that drives
        // Debezium down the "No GTID stored in the offset" branch.
        assertGtidIsTracked(
                StartupOptions.specificOffset(current.getFilename(), (int) current.getPosition()));
    }

    /**
     * Streams two changes with the given startup mode and asserts that GTID tracking survived, both
     * in the emitted records and in the offset that would be checkpointed.
     */
    private void assertGtidIsTracked(StartupOptions startupOptions) throws Exception {
        MySqlSourceConfig sourceConfig = getConfig(startupOptions);
        binaryLogClient = DebeziumUtils.createBinaryClient(sourceConfig.getDbzConfiguration());
        mySqlConnection = DebeziumUtils.createMySqlConnection(sourceConfig);

        // The server must actually have GTIDs on, or this test proves nothing.
        assertThat(mySqlConnection.isGtidModeEnabled())
                .as("test container must run with gtid_mode=ON")
                .isTrue();

        MySqlBinlogSplit split = createBinlogSplit(sourceConfig);
        BinlogSplitReader reader =
                new BinlogSplitReader(
                        new StatefulTaskContext(sourceConfig, binaryLogClient, mySqlConnection), 0);
        reader.submitSplit(split);

        String table = customerDatabase.qualifiedTableName("customers");
        mySqlConnection.execute(
                "UPDATE " + table + " SET address = 'Hangzhou' WHERE id = 103",
                "INSERT INTO " + table + " VALUES(3001, 'gtid', 'Hangzhou', '123')");
        mySqlConnection.commit();

        // The state object below is the one the reader checkpoints: MySqlRecordEmitter feeds every
        // data-change record's offset into MySqlBinlogSplitState#setStartingOffset, and
        // toMySqlSplit() is what gets serialised into the checkpoint.
        MySqlBinlogSplitState splitState = new MySqlBinlogSplitState(split);
        List<SourceRecord> records = new ArrayList<>();
        long deadline = System.currentTimeMillis() + RECORD_POLL_TIMEOUT.toMillis();
        while (records.size() < 2) {
            if (System.currentTimeMillis() > deadline) {
                throw new AssertionError(
                        "Timed out waiting for two data-change records; got " + records);
            }
            Iterator<SourceRecords> batches = reader.pollSplitRecords();
            if (batches == null) {
                continue;
            }
            while (batches.hasNext()) {
                Iterator<SourceRecord> it = batches.next().iterator();
                while (it.hasNext()) {
                    SourceRecord record = it.next();
                    if (RecordUtils.isDataChangeRecord(record)) {
                        records.add(record);
                        splitState.setStartingOffset(RecordUtils.getBinlogPosition(record));
                    }
                }
            }
        }
        reader.close();

        assertThat(records).isNotEmpty();
        for (SourceRecord record : records) {
            Struct source = ((Struct) record.value()).getStruct("source");
            assertThat(source.schema().field("gtid"))
                    .as("source struct must declare a gtid field")
                    .isNotNull();
            assertThat(source.getString("gtid"))
                    .as("record %s lost source.gtid", record)
                    .isNotNull()
                    .isNotBlank();
            assertThat(record.sourceOffset())
                    .as("offset of record %s lost the gtids key", record)
                    .containsKey(BinlogOffset.GTID_SET_KEY);
        }

        BinlogOffset checkpointed = splitState.toMySqlSplit().getStartingOffset();
        assertThat(checkpointed.getGtidSet())
                .as("checkpointed offset %s lost the gtids key", checkpointed)
                .isNotNull()
                .isNotBlank();
    }

    private long currentServerTimeMillis() throws Exception {
        try (MySqlConnection jdbc =
                DebeziumUtils.createMySqlConnection(getConfig(StartupOptions.latest()))) {
            return jdbc.queryAndMap(
                    "SELECT UNIX_TIMESTAMP()",
                    rs -> {
                        rs.next();
                        return rs.getLong(1) * 1000L;
                    });
        }
    }

    private MySqlSourceConfig getConfig(StartupOptions startupOptions) {
        String[] captureTableIds =
                Arrays.stream(new String[] {"customers"})
                        .map(table -> customerDatabase.getDatabaseName() + "." + table)
                        .toArray(String[]::new);
        return new MySqlSourceConfigFactory()
                .databaseList(customerDatabase.getDatabaseName())
                .tableList(captureTableIds)
                .hostname(MYSQL_CONTAINER.getHost())
                .port(MYSQL_CONTAINER.getDatabasePort())
                .username(customerDatabase.getUsername())
                .password(customerDatabase.getPassword())
                .splitSize(4)
                .fetchSize(2)
                .startupOptions(startupOptions)
                .createConfig(0);
    }

    private MySqlBinlogSplit createBinlogSplit(MySqlSourceConfig sourceConfig) throws Exception {
        MySqlBinlogSplitAssigner assigner = new MySqlBinlogSplitAssigner(sourceConfig);
        assigner.open();
        try (MySqlConnection jdbc = DebeziumUtils.createMySqlConnection(sourceConfig)) {
            Map<TableId, TableChanges.TableChange> tableSchemas =
                    TableDiscoveryUtils.discoverSchemaForCapturedTables(
                            DebeziumUtils.createMySqlPartition(sourceConfig), sourceConfig, jdbc);
            return MySqlBinlogSplit.fillTableSchemas(
                    assigner.getNext().get().asBinlogSplit(), tableSchemas);
        }
    }
}
