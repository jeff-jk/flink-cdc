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

package org.apache.flink.cdc.connectors.postgres.table;

import org.apache.flink.cdc.connectors.postgres.PostgresTestBase;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.StateRecoveryOptions;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.core.execution.SavepointFormatType;
import org.apache.flink.runtime.checkpoint.CheckpointException;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.util.RestartStrategyUtils;
import org.apache.flink.table.api.TableResult;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.table.planner.factories.TestValuesTableFactory;
import org.apache.flink.util.ExceptionUtils;

import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.lang.reflect.Field;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ExecutionException;

import static org.testcontainers.containers.PostgreSQLContainer.POSTGRESQL_PORT;

/**
 * Integration test for restoring a stream split whose starting offset was last written by a real
 * streaming change event.
 *
 * <p>{@link PostgreSQLSavepointITCase} does not cover this: it applies its DML immediately after
 * submitting the job, so the snapshot observes the final row state and the savepoint can be taken
 * while the stream split still carries the hand-built, purely numeric high-watermark offset. This
 * test waits for the snapshot rows first and only then produces a change, which guarantees {@code
 * IncrementalSourceRecordEmitter#updateStreamSplitState} has replaced the split's offset with
 * Debezium's own source offset — including, from Debezium 2.0 on, the non-numeric {@code
 * messageType} key that {@code PostgresOffsetUtils} must not try to parse as a number. (Measured by
 * javap of {@code PostgresOffsetContext#getOffset}: absent at 1.9.8.Final, present at 2.7.4.Final.)
 *
 * <p>It lives in its own class rather than as a second method of {@link PostgreSQLSavepointITCase}
 * because {@code JdbcDataSourceDialect#close} clears the JVM-wide {@code JdbcConnectionPools}
 * cache, so a cancelled job can close the pool underneath a job started by another test method in
 * the same fork. The {@code integration-tests} surefire execution sets {@code reuseForks=false},
 * which gives each ITCase class its own JVM.
 */
class PostgreSQLStreamSplitRestoreITCase extends PostgresTestBase {

    private static final List<String> SNAPSHOT_ROWS =
            Arrays.asList(
                    "+I[101, scooter, Small 2-wheel scooter, 3.140]",
                    "+I[102, car battery, 12V car battery, 8.100]",
                    "+I[103, 12-pack drill bits, 12-pack of drill bits with sizes ranging from #40 to #3, 0.800]",
                    "+I[104, hammer, 12oz carpenter's hammer, 0.750]",
                    "+I[105, hammer, 14oz carpenter's hammer, 0.875]",
                    "+I[106, hammer, 16oz carpenter's hammer, 1.000]",
                    "+I[107, rocks, box of assorted rocks, 5.300]",
                    "+I[108, jacket, water resistent black wind breaker, 0.100]",
                    "+I[109, spare tire, 24 inch spare tire, 22.200]");

    private static final String SINK_DDL =
            "CREATE TABLE sink "
                    + " WITH ("
                    + " 'connector' = 'values',"
                    + " 'sink-insert-only' = 'false'"
                    + ") LIKE debezium_source (EXCLUDING OPTIONS)";

    @TempDir private Path tempDir;

    @BeforeEach
    public void before() {
        TestValuesTableFactory.clearAllData();
    }

    @Test
    void testRestoreFromSavepointTakenAfterStreamingChange() throws Exception {
        initializePostgresTable(POSTGRES_CONTAINER, "inventory");

        final String sourceDDL = buildSourceDDL(getSlotName());

        StreamExecutionEnvironment env = getStreamExecutionEnvironment(null);
        StreamTableEnvironment tEnv = StreamTableEnvironment.create(env);
        tEnv.executeSql(sourceDDL);
        tEnv.executeSql(SINK_DDL);

        TableResult result = tEnv.executeSql("INSERT INTO sink SELECT * FROM debezium_source");
        JobClient jobClient = result.getJobClient().get();

        // the snapshot phase must complete before any change is made, so that the change below is
        // read from the WAL instead of being observed by the snapshot
        waitForSinkResult("sink", SNAPSHOT_ROWS);

        executeStatement(
                "INSERT INTO inventory.products VALUES (default,'jacket','water resistent white wind breaker',0.2);"); // 110

        List<String> afterStreaming = new ArrayList<>(SNAPSHOT_ROWS);
        afterStreaming.add("+I[110, jacket, water resistent white wind breaker, 0.200]");
        waitForSinkResult("sink", afterStreaming);

        String finishedSavepointPath = triggerSavepointWithRetry(jobClient, tempDir.toString());
        Assertions.assertThat(finishedSavepointPath).isNotNull();
        jobClient.cancel().get();

        executeStatement("UPDATE inventory.products SET weight='0.5' WHERE id=110;");

        env = getStreamExecutionEnvironment(finishedSavepointPath);
        tEnv = StreamTableEnvironment.create(env);
        tEnv.executeSql(sourceDDL);
        tEnv.executeSql(SINK_DDL);

        result = tEnv.executeSql("INSERT INTO sink SELECT * FROM debezium_source");
        jobClient = result.getJobClient().get();

        List<String> afterRestore = new ArrayList<>(SNAPSHOT_ROWS);
        afterRestore.add("+I[110, jacket, water resistent white wind breaker, 0.500]");
        waitForSinkResult("sink", afterRestore);

        jobClient.cancel().get();
    }

    private void executeStatement(String sql) throws Exception {
        try (Connection connection = getJdbcConnection(POSTGRES_CONTAINER);
                Statement statement = connection.createStatement()) {
            statement.execute(sql);
        }
    }

    private static String buildSourceDDL(String slotName) {
        return String.format(
                "CREATE TABLE debezium_source ("
                        + " id INT NOT NULL,"
                        + " name STRING,"
                        + " description STRING,"
                        + " weight DECIMAL(10,3),"
                        + " PRIMARY KEY (id) NOT ENFORCED"
                        + ") WITH ("
                        + " 'connector' = 'postgres-cdc',"
                        + " 'hostname' = '%s',"
                        + " 'port' = '%s',"
                        + " 'username' = '%s',"
                        + " 'password' = '%s',"
                        + " 'database-name' = '%s',"
                        + " 'schema-name' = '%s',"
                        + " 'table-name' = '%s',"
                        + " 'scan.incremental.snapshot.enabled' = 'true',"
                        + " 'scan.incremental.snapshot.chunk.size' = '2',"
                        + " 'decoding.plugin.name' = 'pgoutput', "
                        + " 'slot.name' = '%s'"
                        + ")",
                POSTGRES_CONTAINER.getHost(),
                POSTGRES_CONTAINER.getMappedPort(POSTGRESQL_PORT),
                POSTGRES_CONTAINER.getUsername(),
                POSTGRES_CONTAINER.getPassword(),
                POSTGRES_CONTAINER.getDatabaseName(),
                "inventory",
                "products",
                slotName);
    }

    private StreamExecutionEnvironment getStreamExecutionEnvironment(String savepointPath)
            throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        if (savepointPath != null) {
            // hack for test to visit protected TestStreamEnvironment#getConfiguration() method
            ClassLoader classLoader = Thread.currentThread().getContextClassLoader();
            Class<?> clazz =
                    classLoader.loadClass(
                            "org.apache.flink.streaming.api.environment.StreamExecutionEnvironment");
            Field field = clazz.getDeclaredField("configuration");
            field.setAccessible(true);
            Configuration configuration = (Configuration) field.get(env);
            configuration.set(StateRecoveryOptions.SAVEPOINT_PATH, savepointPath);
        }
        env.setParallelism(1);
        env.enableCheckpointing(200L);
        // without a restart strategy a failing restore surfaces as a failed job rather than as an
        // endless retry loop
        RestartStrategyUtils.configureNoRestartStrategy(env);
        return env;
    }

    private String triggerSavepointWithRetry(JobClient jobClient, String savepointDirectory)
            throws ExecutionException, InterruptedException {
        int retryTimes = 0;
        // retry 600 times, it takes 100 milliseconds per time, at most retry 1 minute
        while (retryTimes < 600) {
            try {
                return jobClient
                        .triggerSavepoint(savepointDirectory, SavepointFormatType.DEFAULT)
                        .get();
            } catch (Exception e) {
                Optional<CheckpointException> exception =
                        ExceptionUtils.findThrowable(e, CheckpointException.class);
                if (exception.isPresent()
                        && exception.get().getMessage().contains("Checkpoint triggering task")) {
                    Thread.sleep(100);
                    retryTimes++;
                } else {
                    throw e;
                }
            }
        }
        return null;
    }
}
