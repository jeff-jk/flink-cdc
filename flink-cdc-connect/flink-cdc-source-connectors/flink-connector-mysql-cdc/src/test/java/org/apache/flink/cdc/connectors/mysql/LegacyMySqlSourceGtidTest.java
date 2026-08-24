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

package org.apache.flink.cdc.connectors.mysql;

import org.apache.flink.cdc.connectors.mysql.table.StartupOptions;
import org.apache.flink.cdc.connectors.mysql.testutils.MySqlContainer;
import org.apache.flink.cdc.connectors.mysql.testutils.MySqlVersion;
import org.apache.flink.cdc.connectors.mysql.testutils.UniqueDatabase;
import org.apache.flink.cdc.connectors.utils.TestSourceContext;
import org.apache.flink.cdc.debezium.DebeziumSourceFunction;
import org.apache.flink.core.testutils.CheckedThread;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.test.util.AbstractTestBase;

import io.debezium.connector.mysql.jdbc.MySqlConnection;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceRecord;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.testcontainers.containers.output.Slf4jLogConsumer;
import org.testcontainers.lifecycle.Startables;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.util.stream.Stream;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static org.apache.flink.cdc.connectors.mysql.MySqlTestUtils.basicSourceBuilder;
import static org.apache.flink.cdc.connectors.mysql.MySqlTestUtils.setupSource;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Startup-mode coverage for the deprecated {@link MySqlSource} against a server with {@code
 * gtid_mode=ON}. {@link LegacyMySqlTestBase} runs {@code docker/server/my.cnf}, which has GTIDs
 * off, so nothing else in this module exercises the legacy source's GTID path.
 *
 * <p>{@code specific-offset} is the case that mattered. The legacy source puts only {@code file}
 * and {@code pos} into the offset it hands Debezium, so on a GTID-enabled server {@code
 * BinlogStreamingChangeEventSource#execute} takes its "No GTID stored in the offset" branch, sets
 * the filename and position on the client, and then calls {@code client.setGtidSet("")}. On the
 * vanilla {@code BinaryLogClient} of mysql-binlog-connector-java 0.29.2 that leaves the client
 * GTID-enabled with a null GTID set, {@code connect()} skips the {@code setupGtidSet()} repair
 * because the binlog filename is not the empty string, and the dump command dereferences the null:
 *
 * <pre>
 * java.lang.NullPointerException: Cannot invoke
 *     "com.github.shyiko.mysql.binlog.GtidSet.getUUIDSets()" because "this.gtidSet" is null
 * </pre>
 *
 * <p>The job never produces a record. {@code io.debezium.connector.mysql.MySqlTaskContext} in this
 * repository hands out a {@code GtidSafeBinaryLogClient} instead, which is what makes these tests
 * pass; revert that class and {@link #testSpecificOffsetStreamsOnAGtidServer()} times out with the
 * stack above in the log.
 */
public class LegacyMySqlSourceGtidTest extends AbstractTestBase {

    private static final Logger LOG = LoggerFactory.getLogger(LegacyMySqlSourceGtidTest.class);

    /** How long a healthy source may take to emit the row written below. */
    private static final Duration RECORD_TIMEOUT = Duration.ofSeconds(60);

    /** How long the run thread is given to notice that the source has been closed. */
    private static final Duration SHUTDOWN_TIMEOUT = Duration.ofSeconds(30);

    private static final MySqlContainer GTID_CONTAINER =
            (MySqlContainer)
                    new MySqlContainer(MySqlVersion.V8_0)
                            .withConfigurationOverride("docker/server-gtids/my.cnf")
                            .withSetupSQL("docker/setup.sql")
                            .withDatabaseName("flink-test")
                            .withUsername("flinkuser")
                            .withPassword("flinkpw")
                            .withLogConsumer(new Slf4jLogConsumer(LOG));

    private final UniqueDatabase database =
            new UniqueDatabase(GTID_CONTAINER, "inventory", "mysqluser", "mysqlpw");

    @BeforeAll
    static void startContainer() {
        Startables.deepStart(Stream.of(GTID_CONTAINER)).join();
    }

    @AfterAll
    static void stopContainer() {
        GTID_CONTAINER.stop();
    }

    @AfterEach
    void after() {
        database.dropDatabase();
    }

    @Test
    void testSpecificOffsetStreamsOnAGtidServer() throws Exception {
        database.createAndInitialize();
        assertGtidModeIsOn();
        String[] fileAndPosition = currentBinlogFileAndPosition();
        assertStreamsWithGtid(
                StartupOptions.specificOffset(
                        fileAndPosition[0], Integer.parseInt(fileAndPosition[1])));
    }

    @Test
    void testEarliestOffsetStreamsOnAGtidServer() throws Exception {
        database.createAndInitialize();
        assertGtidModeIsOn();
        assertStreamsWithGtid(StartupOptions.earliest());
    }

    @Test
    void testTimestampStreamsOnAGtidServer() throws Exception {
        database.createAndInitialize();
        assertGtidModeIsOn();
        assertStreamsWithGtid(StartupOptions.timestamp(serverTimeMillis() - 60_000));
    }

    private void assertStreamsWithGtid(StartupOptions startupOptions) throws Exception {
        DebeziumSourceFunction<SourceRecord> source =
                basicSourceBuilder(database, "UTC", false).startupOptions(startupOptions).build();
        TestSourceContext<SourceRecord> sourceContext = new TestSourceContext<>();
        setupSource(source);
        CheckedThread runThread =
                new CheckedThread() {
                    @Override
                    public void go() throws Exception {
                        source.run(sourceContext);
                    }
                };
        // Daemon, because on the failure path this thread is parked inside the embedded engine's
        // retry loop and will not return; it must not be able to hold the fork's JVM open.
        runThread.setDaemon(true);
        try (Connection connection = database.getJdbcConnection();
                Statement statement = connection.createStatement()) {
            runThread.start();
            statement.execute("INSERT INTO products VALUES (default,'gtid','gtid row',1.0)");

            StreamRecord<SourceRecord> first =
                    sourceContext
                            .getCollectedOutputs()
                            .poll(RECORD_TIMEOUT.toMillis(), MILLISECONDS);
            // Bounded poll rather than MySqlTestUtils#drain: the failure this test exists for is a
            // startup crash inside the embedded engine, which the engine retries forever without
            // ever emitting a record. A test for it has to end on a timeout of its own.
            assertThat(first)
                    .as(
                            "no record within %s - the engine log above should say why; a "
                                    + "NullPointerException from DumpBinaryLogGtidCommand means the "
                                    + "binlog client latched into GTID mode with a null GTID set",
                            RECORD_TIMEOUT)
                    .isNotNull();

            SourceRecord record = first.getValue();
            Struct recordSource = ((Struct) record.value()).getStruct("source");
            assertThat(recordSource.getString("gtid"))
                    .as("record %s lost source.gtid", record)
                    .isNotNull()
                    .isNotBlank();
            assertThat(record.sourceOffset())
                    .as("offset of record %s lost the gtids key", record)
                    .containsKey("gtids");
        } finally {
            closeWithin(source, SHUTDOWN_TIMEOUT);
            // trySync, not sync: on the failure path the run thread never returns. trySync rethrows
            // any error it recorded but does not insist that it has finished.
            runThread.trySync((int) SHUTDOWN_TIMEOUT.toMillis());
        }
    }

    /**
     * Closes the source on a daemon thread and waits at most {@code timeout} for it.
     *
     * <p>{@code DebeziumSourceFunction#close} ends up in {@code EmbeddedEngine#stop}, which blocks
     * on a {@code VariableLatch} with no timeout until the engine's own thread acknowledges the
     * stop. When the connector failed to start, that thread is parked in the engine's retry backoff
     * and does not acknowledge, so a straight {@code close()} on the test thread hangs - which
     * would turn every failure of this test into a hung build instead of a reported assertion.
     * Bounding it here keeps the assertion message as the outcome.
     */
    private static void closeWithin(DebeziumSourceFunction<?> source, Duration timeout)
            throws InterruptedException {
        Thread closer =
                new Thread(
                        () -> {
                            try {
                                source.close();
                            } catch (Exception ignored) {
                                // the assertion above is the outcome that matters
                            }
                        },
                        "legacy-gtid-source-close");
        closer.setDaemon(true);
        closer.start();
        closer.join(timeout.toMillis());
    }

    private void assertGtidModeIsOn() throws Exception {
        try (Connection connection = database.getJdbcConnection();
                Statement statement = connection.createStatement()) {
            ResultSet rs = statement.executeQuery("SELECT @@gtid_mode");
            assertThat(rs.next()).isTrue();
            assertThat(rs.getString(1)).isEqualTo("ON");
        }
    }

    private String[] currentBinlogFileAndPosition() throws Exception {
        try (Connection connection = database.getJdbcConnection();
                Statement statement = connection.createStatement()) {
            // Same statement the connector itself uses on this target - see the javadoc on
            // MySqlConnection.MASTER_STATUS_STATEMENT for why there is no 8.4 fallback here.
            ResultSet rs = statement.executeQuery(MySqlConnection.MASTER_STATUS_STATEMENT);
            assertThat(rs.next()).isTrue();
            return new String[] {rs.getString(1), String.valueOf(rs.getLong(2))};
        }
    }

    private long serverTimeMillis() throws Exception {
        try (Connection connection = database.getJdbcConnection();
                Statement statement = connection.createStatement()) {
            ResultSet rs = statement.executeQuery("SELECT UNIX_TIMESTAMP()");
            assertThat(rs.next()).isTrue();
            return rs.getLong(1) * 1000L;
        }
    }
}
