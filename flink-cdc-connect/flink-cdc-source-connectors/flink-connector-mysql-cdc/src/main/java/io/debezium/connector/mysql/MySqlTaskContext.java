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

package io.debezium.connector.mysql;

import org.apache.flink.cdc.connectors.mysql.debezium.GtidSafeBinaryLogClient;

import com.github.shyiko.mysql.binlog.BinaryLogClient;
import io.debezium.connector.binlog.BinlogTaskContext;

/**
 * Copy of {@code io.debezium.connector.mysql.MySqlTaskContext} from Debezium 2.7.4, changed in one
 * respect: the {@link BinaryLogClient} it hands out is a {@link GtidSafeBinaryLogClient}.
 *
 * <p>Vanilla {@code BinlogTaskContext} creates {@code new BinaryLogClient(hostname, port, username,
 * password)} in its constructor and exposes it through {@link #getBinaryLogClient()}, which is the
 * field's only reader (verified by {@code javap} on {@code debezium-connector-binlog-2.7.4.Final}:
 * one {@code getfield binaryLogClient} site, inside the getter). {@code
 * BinlogStreamingChangeEventSource#createBinaryLogClient} then reads the client back off the task
 * context and configures it. Overriding the getter therefore substitutes the client completely, and
 * is the same technique {@code
 * org.apache.flink.cdc.connectors.mysql.debezium.task.context.MySqlTaskContextImpl} already uses to
 * share one client across splits.
 *
 * <p>Why this is needed. On a server with {@code gtid_mode=ON}, when the restored offset carries no
 * GTID set, {@code BinlogStreamingChangeEventSource#execute} sets the binlog filename and position
 * on the client and then calls {@code client.setGtidSet("")}. In {@code
 * com.zendesk:mysql-binlog-connector-java:0.29.2} that call sets {@code gtidEnabled = true} but,
 * because the argument is the empty string specifically, leaves {@code gtidSet} at {@code null}.
 * {@code BinaryLogClient#connect} only repairs a null GTID set through {@code setupGtidSet()}, and
 * it calls that method only when {@code "".equals(binlogFilename)} - which is false here, because
 * the filename was just set to a real one. {@code requestBinaryLogStreamMysql} then takes the
 * {@code gtidEnabled} branch and builds a {@code DumpBinaryLogGtidCommand} around the null GTID
 * set, whose {@code toByteArray()} throws:
 *
 * <pre>
 * java.lang.NullPointerException: Cannot invoke
 *     "com.github.shyiko.mysql.binlog.GtidSet.getUUIDSets()" because "this.gtidSet" is null
 *   at ...network.protocol.command.DumpBinaryLogGtidCommand.toByteArray(DumpBinaryLogGtidCommand.java:50)
 *   at ...BinaryLogClient.requestBinaryLogStreamMysql(BinaryLogClient.java:808)
 *   at ...BinaryLogClient.connect(BinaryLogClient.java:615)
 * </pre>
 *
 * <p>The incremental source never reached this, because {@code DebeziumUtils#createBinaryClient}
 * already builds a {@link GtidSafeBinaryLogClient} and hands it to {@code MySqlTaskContextImpl}.
 * The deprecated {@code org.apache.flink.cdc.connectors.mysql.MySqlSource} runs the Debezium
 * engine, which builds its own task context, so it got the vanilla client and crashed on startup
 * with {@code scan.startup.mode = 'specific-offset'} against a GTID-enabled server. Making the task
 * context the place where the safe client is created closes that path and every other one that goes
 * through Debezium's own wiring.
 *
 * <p>Debezium 1.9.8 did not call {@code setGtidSet("")} in this branch at all: it set the binlog
 * file and position and left the client's GTID state alone ({@code javap} on {@code
 * debezium-connector-mysql-1.9.8.Final}, offsets 719-760 of {@code execute}). Refusing the empty
 * set restores exactly that behaviour, and GTID tracking is unaffected because the GTID event
 * handler is registered on {@code isGtidModeEnabled} alone, before any {@code setGtidSet} call.
 */
public class MySqlTaskContext extends BinlogTaskContext<MySqlDatabaseSchema> {

    private final MySqlConnectorConfig connectorConfig;

    /**
     * Created on first use rather than in the constructor. {@code MySqlTaskContextImpl} overrides
     * {@link #getBinaryLogClient()} and is instantiated once per split by {@code
     * StatefulTaskContext#configure}, so on the incremental path this client is never asked for and
     * building one eagerly would allocate a {@code BinaryLogClient} - and the {@code
     * EventDeserializer} its constructor builds - per split for nothing.
     */
    private volatile BinaryLogClient gtidSafeBinaryLogClient;

    public MySqlTaskContext(MySqlConnectorConfig connectorConfig, MySqlDatabaseSchema schema) {
        super(connectorConfig, schema);
        this.connectorConfig = connectorConfig;
    }

    @Override
    public BinaryLogClient getBinaryLogClient() {
        BinaryLogClient client = gtidSafeBinaryLogClient;
        if (client == null) {
            synchronized (this) {
                client = gtidSafeBinaryLogClient;
                if (client == null) {
                    client =
                            new GtidSafeBinaryLogClient(
                                    connectorConfig.getHostName(),
                                    connectorConfig.getPort(),
                                    connectorConfig.getUserName(),
                                    connectorConfig.getPassword());
                    gtidSafeBinaryLogClient = client;
                }
            }
        }
        return client;
    }
}
