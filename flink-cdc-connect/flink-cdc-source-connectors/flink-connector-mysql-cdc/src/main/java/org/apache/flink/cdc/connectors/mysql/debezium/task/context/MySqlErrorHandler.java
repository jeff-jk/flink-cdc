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

import org.apache.flink.cdc.connectors.mysql.debezium.task.context.exception.SchemaOutOfSyncException;
import org.apache.flink.cdc.connectors.mysql.source.config.MySqlSourceConfig;

import io.debezium.DebeziumException;
import io.debezium.connector.base.ChangeEventQueue;
import io.debezium.connector.mysql.MySqlConnector;
import io.debezium.connector.mysql.MySqlConnectorConfig;
import io.debezium.pipeline.ErrorHandler;
import io.debezium.relational.TableId;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.apache.kafka.connect.errors.ConnectException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * A subclass implementation of {@link ErrorHandler} which filter some {@link DebeziumException}, we
 * use this class instead of {@link io.debezium.connector.mysql.MySqlErrorHandler}.
 */
public class MySqlErrorHandler extends ErrorHandler {
    private static final Logger LOG = LoggerFactory.getLogger(MySqlErrorHandler.class);
    private static final Pattern NOT_FOUND_TABLE_MSG_PATTERN =
            Pattern.compile(
                    "Encountered change event for table (.+)\\.(.+) whose schema isn't known to this connector");

    private final MySqlTaskContextImpl context;
    private final MySqlSourceConfig sourceConfig;

    public MySqlErrorHandler(
            MySqlConnectorConfig mySqlConnectorConfig,
            ChangeEventQueue<?> queue,
            MySqlTaskContextImpl context,
            MySqlSourceConfig sourceConfig) {
        // The fourth argument is Debezium 2.x's `replacedErrorHandler` (the 4-arg
        // ErrorHandler constructor and getRetries() are absent at 1.9.8, present at 2.7.4). Its
        // only effect is to carry
        // the retry counter over from the handler of a previous connector restart
        // (`this.retries = replacedErrorHandler.getRetries()`), which is used exclusively to decide
        // whether Debezium's own restart budget (`errors.max.retries`) is exhausted. Flink CDC
        // never restarts a Debezium connector in place - a failure is surfaced out of the split
        // reader and Flink's restart strategy creates a fresh reader - so there is no previous
        // handler to inherit from and `null` is the correct value here, not a stub.
        super(MySqlConnector.class, mySqlConnectorConfig, queue, null);
        this.context = context;
        this.sourceConfig = sourceConfig;
    }

    @Override
    public void setProducerThrowable(Throwable producerThrowable) {
        Optional<TableId> notFoundTable = extractNotFoundTableId(producerThrowable);
        if (notFoundTable.isPresent()) {
            TableId tableId = notFoundTable.get();
            if (context.getSchema().schemaFor(tableId) == null) {
                LOG.warn("Schema for table " + tableId + " is null");
                return;
            }
        }

        if (isSchemaOutOfSyncException(producerThrowable)) {
            super.setProducerThrowable(
                    new SchemaOutOfSyncException(
                            "Internal schema representation is probably out of sync with real database schema. "
                                    + "The reason could be that the table schema was changed after the starting "
                                    + "binlog offset, which is not supported when startup mode is set to "
                                    + sourceConfig.getStartupOptions().startupMode,
                            producerThrowable));
            return;
        }

        super.setProducerThrowable(producerThrowable);
    }

    private Optional<TableId> extractNotFoundTableId(Throwable t) {
        if (!(t.getCause() instanceof DebeziumException)) {
            return Optional.empty();
        }
        DebeziumException e = (DebeziumException) t.getCause();
        String detailMessage = e.getMessage();
        Matcher matcher = NOT_FOUND_TABLE_MSG_PATTERN.matcher(detailMessage);
        if (matcher.find()) {
            String databaseName = matcher.group(1);
            String tableName = matcher.group(2);
            return Optional.of(new TableId(databaseName, null, tableName));
        } else {
            return Optional.empty();
        }
    }

    /**
     * Debezium changed both the type and the wording of the "row does not match the known schema"
     * error between 1.9 and 2.7:
     *
     * <ul>
     *   <li>1.9: {@code ConnectException("... internal schema representation is probably out of
     *       sync with real database schema")}
     *   <li>2.7: {@code DebeziumException("Error processing row in [table], internal schema size N,
     *       but row size M , restart connector with schema recovery mode.")} — thrown from {@code
     *       BinlogStreamingChangeEventSource#validateChangeEventWithTable}
     * </ul>
     *
     * <p>Both wordings are recognized so that Flink keeps surfacing its own {@link
     * SchemaOutOfSyncException} with an actionable message.
     */
    private boolean isSchemaOutOfSyncException(Throwable t) {
        Throwable rootCause = ExceptionUtils.getRootCause(t);
        if (rootCause == null || rootCause.getMessage() == null) {
            return false;
        }
        final String message = rootCause.getMessage();
        final boolean legacyForm =
                rootCause instanceof ConnectException
                        && message.endsWith(
                                "internal schema representation is probably out of sync with real database schema");
        final boolean debezium3Form =
                message.contains("internal schema size")
                        && message.endsWith("restart connector with schema recovery mode.");
        return (legacyForm || debezium3Form) && sourceConfig.getStartupOptions().isStreamOnly();
    }
}
