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

import com.github.shyiko.mysql.binlog.BinaryLogClient;
import io.debezium.connector.mysql.MySqlConnectorConfig;
import io.debezium.connector.mysql.MySqlDatabaseSchema;
import io.debezium.connector.mysql.MySqlTaskContext;

/**
 * A subclass implementation of {@link MySqlTaskContext} which reuses one BinaryLogClient.
 *
 * <p>Debezium 3.x removed both the schema and the {@code BinaryLogClient} from {@code
 * MySqlTaskContext} (the client is now handed to the streaming source and the metrics explicitly),
 * so this class keeps them as Flink-owned fields.
 */
public class MySqlTaskContextImpl extends MySqlTaskContext {

    private MySqlDatabaseSchema schema;
    private final BinaryLogClient reusedBinaryLogClient;

    public MySqlTaskContextImpl(
            MySqlConnectorConfig config, BinaryLogClient reusedBinaryLogClient) {
        super(config.getConfig(), config);
        this.reusedBinaryLogClient = reusedBinaryLogClient;
    }

    /**
     * The schema is created <em>after</em> the task context in Debezium 3.x (the schema now takes
     * the task context as a constructor argument), so it is injected here afterwards.
     */
    public void setSchema(MySqlDatabaseSchema schema) {
        this.schema = schema;
    }

    public MySqlDatabaseSchema getSchema() {
        return schema;
    }

    public BinaryLogClient getBinaryLogClient() {
        return reusedBinaryLogClient;
    }
}
