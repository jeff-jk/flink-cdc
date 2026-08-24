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

package org.apache.flink.cdc.connectors.sqlserver.source.reader.fetch;

import io.debezium.bean.StandardBeanNames;
import io.debezium.connector.sqlserver.SqlServerConnectorConfig;
import io.debezium.processors.PostProcessorRegistryServiceProvider;
import io.debezium.service.spi.ServiceRegistry;
import io.debezium.snapshot.SnapshotLockProvider;
import io.debezium.snapshot.SnapshotQueryProvider;
import io.debezium.snapshot.SnapshotterServiceProvider;

/**
 * Helpers wiring up the Debezium service registry for the SQL Server connector.
 *
 * <p>Debezium 2.7 resolves the {@code Snapshotter} and the post-processor registry through a {@link
 * ServiceRegistry} that is normally populated by {@code BaseSourceTask}. Flink CDC drives the
 * change event sources directly and never goes through {@code BaseSourceTask}, so the same minimum
 * set of beans and service providers has to be registered by hand. This mirrors {@code
 * PostgresObjectUtils#registerServiceProviders} in the Postgres connector.
 *
 * <p>The three 3.x-only providers (DebeziumHeaderProducer, CustomConverter, QueueProvider) and
 * {@code StandardBeanNames.CDC_SOURCE_TASK_CONTEXT} do not exist at 2.7.4, so neither does the
 * task-context bean registration the 3.6 target needed.
 */
public class SqlServerObjectUtils {

    private SqlServerObjectUtils() {}

    /**
     * Registers the Debezium service providers on the config's {@link ServiceRegistry}, mirroring
     * what {@code BaseSourceTask#registerServiceProviders} does for the Kafka Connect runtime.
     */
    public static void registerServiceProviders(SqlServerConnectorConfig config) {
        // The SnapshotterServiceProvider resolves the connector config through the bean registry.
        config.getBeanRegistry().add(StandardBeanNames.CONFIGURATION, config.getConfig());
        config.getBeanRegistry().add(StandardBeanNames.CONNECTOR_CONFIG, config);
        ServiceRegistry registry = config.getServiceRegistry();
        registry.registerServiceProvider(new PostProcessorRegistryServiceProvider());
        registry.registerServiceProvider(new SnapshotLockProvider());
        registry.registerServiceProvider(new SnapshotQueryProvider());
        registry.registerServiceProvider(new SnapshotterServiceProvider());
    }
}
