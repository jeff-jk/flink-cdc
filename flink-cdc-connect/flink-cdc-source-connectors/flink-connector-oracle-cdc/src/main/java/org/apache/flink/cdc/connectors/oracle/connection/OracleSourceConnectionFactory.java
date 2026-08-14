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

package org.apache.flink.cdc.connectors.oracle.connection;

import io.debezium.connector.oracle.OracleConnection;
import io.debezium.connector.oracle.jdbc.OracleConnectionFactory;
import io.debezium.jdbc.JdbcConfiguration;

/**
 * An {@link OracleConnectionFactory} that hands out flink's {@link OracleSourceConnection}.
 *
 * <p>Debezium 3.x threads an {@code OracleConnectionFactory} (rather than a single {@code
 * OracleConnection}) into {@code AbstractLogMinerStreamingChangeEventSource}, because the streaming
 * source may need a distinct connection from the snapshot one (physical-standby / read-only
 * capture). Flink only ever uses a single primary connection, so both the main and any newly
 * requested connection come from the same {@code JdbcConfiguration}.
 */
public class OracleSourceConnectionFactory extends OracleConnectionFactory {

    private final JdbcConfiguration jdbcConfiguration;
    private final OracleSourceConnection mainConnection;

    public OracleSourceConnectionFactory(
            JdbcConfiguration jdbcConfiguration, OracleSourceConnection mainConnection) {
        this.jdbcConfiguration = jdbcConfiguration;
        this.mainConnection = mainConnection;
    }

    @Override
    public OracleConnection mainConnection() {
        return mainConnection;
    }

    @Override
    public OracleConnection newConnection() {
        return new OracleSourceConnection(jdbcConfiguration);
    }
}
