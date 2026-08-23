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

import org.apache.flink.cdc.common.annotation.Internal;
import org.apache.flink.cdc.connectors.base.WatermarkDispatcher;
import org.apache.flink.cdc.connectors.base.source.meta.split.StreamSplit;

import io.debezium.connector.oracle.OracleConnection;
import io.debezium.connector.oracle.OracleConnectorConfig;
import io.debezium.connector.oracle.OracleDatabaseSchema;
import io.debezium.connector.oracle.OracleOffsetContext;
import io.debezium.connector.oracle.OraclePartition;
import io.debezium.connector.oracle.logminer.LogMinerStreamingChangeEventSourceMetrics;
import io.debezium.connector.oracle.logminer.events.LogMinerEventRow;
import io.debezium.connector.oracle.logminer.processor.LogMinerEventProcessor;
import io.debezium.connector.oracle.logminer.processor.infinispan.EmbeddedInfinispanLogMinerEventProcessor;
import io.debezium.connector.oracle.logminer.processor.infinispan.RemoteInfinispanLogMinerEventProcessor;
import io.debezium.connector.oracle.logminer.processor.memory.MemoryLogMinerEventProcessor;
import io.debezium.pipeline.ErrorHandler;
import io.debezium.pipeline.EventDispatcher;
import io.debezium.pipeline.source.spi.ChangeEventSource;
import io.debezium.relational.TableId;

import java.sql.SQLException;

/**
 * Factory producing a {@link LogMinerEventProcessor} whose {@code processRow} additionally stops
 * the read once a snapshot split's high watermark is reached.
 *
 * <p>Debezium 2.7 buffers LogMiner events in one of three {@code LogMinerEventProcessor}
 * implementations chosen by {@code log.mining.buffer.type}, and the only per-row hook is {@code
 * AbstractLogMinerEventProcessor#processRow(OraclePartition, LogMinerEventRow)} — which is {@code
 * protected}, so each concrete processor has to be subclassed separately. Vanilla 2.7.4 selects
 * them through {@code OracleConnectorConfig.LogMiningBufferType#createProcessor}, an abstract enum
 * method that cannot be overridden, and {@code LogMinerStreamingChangeEventSource#createProcessor}
 * — the one call site — is {@code private}; hence the {@code LogMinerStreamingChangeEventSource}
 * shadow that widens it to {@code protected}.
 *
 * <p>Debezium 3.x removed the {@code logminer.processor} package entirely and moved per-row
 * dispatch into a single buffer-agnostic {@code
 * AbstractLogMinerStreamingChangeEventSource#processEvent}, which is why the 3.6 target could
 * replace this class with {@link BoundedRedoLogReader} alone. On 2.7 both are needed: this factory
 * supplies the three subclasses, and {@link BoundedRedoLogReader} holds the shared bounded-read
 * check they all delegate to.
 */
@Internal
public class EventProcessorFactory {

    private EventProcessorFactory() {}

    public static LogMinerEventProcessor createProcessor(
            ChangeEventSource.ChangeEventSourceContext context,
            OracleConnectorConfig connectorConfig,
            OracleConnection jdbcConnection,
            EventDispatcher<OraclePartition, TableId> eventDispatcher,
            WatermarkDispatcher watermarkDispatcher,
            OraclePartition partition,
            OracleOffsetContext offsetContext,
            OracleDatabaseSchema schema,
            LogMinerStreamingChangeEventSourceMetrics metrics,
            ErrorHandler errorHandler,
            StreamSplit redoLogSplit) {
        final OracleConnectorConfig.LogMiningBufferType bufferType =
                connectorConfig.getLogMiningBufferType();
        switch (bufferType) {
            case MEMORY:
                return new CDCMemoryLogMinerEventProcessor(
                        context,
                        connectorConfig,
                        jdbcConnection,
                        eventDispatcher,
                        watermarkDispatcher,
                        partition,
                        offsetContext,
                        schema,
                        metrics,
                        errorHandler,
                        redoLogSplit);
            case INFINISPAN_EMBEDDED:
                return new CDCEmbeddedInfinispanLogMinerEventProcessor(
                        context,
                        connectorConfig,
                        jdbcConnection,
                        eventDispatcher,
                        watermarkDispatcher,
                        partition,
                        offsetContext,
                        schema,
                        metrics,
                        errorHandler,
                        redoLogSplit);
            case INFINISPAN_REMOTE:
                return new CDCRemoteInfinispanLogMinerEventProcessor(
                        context,
                        connectorConfig,
                        jdbcConnection,
                        eventDispatcher,
                        watermarkDispatcher,
                        partition,
                        offsetContext,
                        schema,
                        metrics,
                        errorHandler,
                        redoLogSplit);
            default:
                throw new IllegalArgumentException(
                        "not support this type of bufferType: " + bufferType);
        }
    }

    /**
     * A {@link MemoryLogMinerEventProcessor} with an enhanced {@code processRow} that stops the
     * read at the split's high watermark.
     */
    public static class CDCMemoryLogMinerEventProcessor extends MemoryLogMinerEventProcessor {

        private final StreamSplit redoLogSplit;
        private final ErrorHandler errorHandler;
        private final ChangeEventSource.ChangeEventSourceContext context;
        private final WatermarkDispatcher watermarkDispatcher;

        public CDCMemoryLogMinerEventProcessor(
                ChangeEventSource.ChangeEventSourceContext context,
                OracleConnectorConfig connectorConfig,
                OracleConnection jdbcConnection,
                EventDispatcher<OraclePartition, TableId> eventDispatcher,
                WatermarkDispatcher watermarkDispatcher,
                OraclePartition partition,
                OracleOffsetContext offsetContext,
                OracleDatabaseSchema schema,
                LogMinerStreamingChangeEventSourceMetrics metrics,
                ErrorHandler errorHandler,
                StreamSplit redoLogSplit) {
            super(
                    context,
                    connectorConfig,
                    jdbcConnection,
                    eventDispatcher,
                    partition,
                    offsetContext,
                    schema,
                    metrics);
            this.redoLogSplit = redoLogSplit;
            this.errorHandler = errorHandler;
            this.context = context;
            this.watermarkDispatcher = watermarkDispatcher;
        }

        @Override
        protected void processRow(OraclePartition partition, LogMinerEventRow row)
                throws SQLException, InterruptedException {
            if (BoundedRedoLogReader.reachEndingOffset(
                    partition, row, redoLogSplit, errorHandler, watermarkDispatcher, context)) {
                return;
            }
            super.processRow(partition, row);
        }
    }

    /**
     * An {@link EmbeddedInfinispanLogMinerEventProcessor} with an enhanced {@code processRow} that
     * stops the read at the split's high watermark.
     */
    public static class CDCEmbeddedInfinispanLogMinerEventProcessor
            extends EmbeddedInfinispanLogMinerEventProcessor {

        private final StreamSplit redoLogSplit;
        private final ErrorHandler errorHandler;
        private final ChangeEventSource.ChangeEventSourceContext context;
        private final WatermarkDispatcher watermarkDispatcher;

        public CDCEmbeddedInfinispanLogMinerEventProcessor(
                ChangeEventSource.ChangeEventSourceContext context,
                OracleConnectorConfig connectorConfig,
                OracleConnection jdbcConnection,
                EventDispatcher<OraclePartition, TableId> eventDispatcher,
                WatermarkDispatcher watermarkDispatcher,
                OraclePartition partition,
                OracleOffsetContext offsetContext,
                OracleDatabaseSchema schema,
                LogMinerStreamingChangeEventSourceMetrics metrics,
                ErrorHandler errorHandler,
                StreamSplit redoLogSplit) {
            super(
                    context,
                    connectorConfig,
                    jdbcConnection,
                    eventDispatcher,
                    partition,
                    offsetContext,
                    schema,
                    metrics);
            this.redoLogSplit = redoLogSplit;
            this.errorHandler = errorHandler;
            this.context = context;
            this.watermarkDispatcher = watermarkDispatcher;
        }

        @Override
        protected void processRow(OraclePartition partition, LogMinerEventRow row)
                throws SQLException, InterruptedException {
            if (BoundedRedoLogReader.reachEndingOffset(
                    partition, row, redoLogSplit, errorHandler, watermarkDispatcher, context)) {
                return;
            }
            super.processRow(partition, row);
        }
    }

    /**
     * A {@link RemoteInfinispanLogMinerEventProcessor} with an enhanced {@code processRow} that
     * stops the read at the split's high watermark.
     */
    public static class CDCRemoteInfinispanLogMinerEventProcessor
            extends RemoteInfinispanLogMinerEventProcessor {

        private final StreamSplit redoLogSplit;
        private final ErrorHandler errorHandler;
        private final ChangeEventSource.ChangeEventSourceContext context;
        private final WatermarkDispatcher watermarkDispatcher;

        public CDCRemoteInfinispanLogMinerEventProcessor(
                ChangeEventSource.ChangeEventSourceContext context,
                OracleConnectorConfig connectorConfig,
                OracleConnection jdbcConnection,
                EventDispatcher<OraclePartition, TableId> eventDispatcher,
                WatermarkDispatcher watermarkDispatcher,
                OraclePartition partition,
                OracleOffsetContext offsetContext,
                OracleDatabaseSchema schema,
                LogMinerStreamingChangeEventSourceMetrics metrics,
                ErrorHandler errorHandler,
                StreamSplit redoLogSplit) {
            super(
                    context,
                    connectorConfig,
                    jdbcConnection,
                    eventDispatcher,
                    partition,
                    offsetContext,
                    schema,
                    metrics);
            this.redoLogSplit = redoLogSplit;
            this.errorHandler = errorHandler;
            this.context = context;
            this.watermarkDispatcher = watermarkDispatcher;
        }

        @Override
        protected void processRow(OraclePartition partition, LogMinerEventRow row)
                throws SQLException, InterruptedException {
            if (BoundedRedoLogReader.reachEndingOffset(
                    partition, row, redoLogSplit, errorHandler, watermarkDispatcher, context)) {
                return;
            }
            super.processRow(partition, row);
        }
    }
}
