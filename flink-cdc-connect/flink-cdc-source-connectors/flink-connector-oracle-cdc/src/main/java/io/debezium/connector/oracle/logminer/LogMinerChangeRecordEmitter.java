/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.debezium.connector.oracle.logminer;

import io.debezium.DebeziumException;
import io.debezium.connector.oracle.BaseChangeRecordEmitter;
import io.debezium.connector.oracle.OracleConnectorConfig;
import io.debezium.connector.oracle.OracleDatabaseSchema;
import io.debezium.connector.oracle.OracleOffsetContext;
import io.debezium.connector.oracle.logminer.events.EventType;
import io.debezium.connector.oracle.util.TimestampUtils;
import io.debezium.data.Envelope.Operation;
import io.debezium.pipeline.spi.OffsetContext;
import io.debezium.pipeline.spi.Partition;
import io.debezium.relational.Column;
import io.debezium.relational.Table;
import io.debezium.util.Clock;
import io.debezium.util.Strings;
import oracle.jdbc.OracleTypes;
import oracle.sql.ROWID;
import org.apache.kafka.connect.data.SchemaAndValue;
import org.apache.kafka.connect.header.ConnectHeaders;

import java.sql.Connection;
import java.util.Optional;

/**
 * Copied from Debezium 3.6.1.Final. Emits change records based on an event read from Oracle
 * LogMiner.
 *
 * <p>Flink patch: overrides {@link #getEmitConnectHeaders()} so that every emitted change record
 * carries the Oracle {@code ROWID} of the changed row as a Kafka Connect header. The incremental
 * source uses ROWID as the default chunk key column (Oracle tables need not have a primary key), so
 * {@code OracleSourceFetchTaskContext#isRecordBetween} needs the ROWID of each streamed record to
 * decide whether it belongs to the snapshot split currently being backfilled.
 *
 * <p>Unlike the 1.9.8 shadow, the ROWID is no longer threaded through the constructor from
 * {@code AbstractLogMinerEventProcessor}. Debezium 3.x sets it on the offset context
 * ({@code getOffsetContext().setRowId(event.getRowIdAsString())}) immediately before constructing
 * this emitter, so it can simply be read back off the offset. That removes the need to shadow the
 * (now deleted) {@code AbstractLogMinerEventProcessor} entirely.
 *
 * <p>The rest of this file is vanilla 3.6.1.Final.
 */
public class LogMinerChangeRecordEmitter extends BaseChangeRecordEmitter<Object> {

    private final Operation operation;

    public LogMinerChangeRecordEmitter(
            OracleConnectorConfig connectorConfig,
            Partition partition,
            OffsetContext offset,
            Operation operation,
            Object[] oldValues,
            Object[] newValues,
            Table table,
            OracleDatabaseSchema schema,
            Clock clock) {
        super(connectorConfig, partition, offset, schema, table, clock, oldValues, newValues);
        this.operation = operation;
    }

    public LogMinerChangeRecordEmitter(
            OracleConnectorConfig connectorConfig,
            Partition partition,
            OffsetContext offset,
            EventType eventType,
            Object[] oldValues,
            Object[] newValues,
            Table table,
            OracleDatabaseSchema schema,
            Clock clock) {
        this(
                connectorConfig,
                partition,
                offset,
                getOperation(eventType),
                oldValues,
                newValues,
                table,
                schema,
                clock);
    }

    private static Operation getOperation(EventType eventType) {
        switch (eventType) {
            case INSERT:
                return Operation.CREATE;
            case UPDATE:
            case SELECT_LOB_LOCATOR:
            case EXTENDED_STRING_BEGIN:
            case XML_BEGIN:
                return Operation.UPDATE;
            case DELETE:
                return Operation.DELETE;
            default:
                throw new DebeziumException("Unsupported operation type: " + eventType);
        }
    }

    @Override
    public Operation getOperation() {
        return operation;
    }

    @Override
    protected Object convertReselectPrimaryKeyColumn(
            Connection connection, Column column, Object value) {
        if (value instanceof String) {
            // LogMiner raw values are always string; otherwise generally null
            switch (column.jdbcType()) {
                case OracleTypes.TIMESTAMP:
                case OracleTypes.DATE:
                    final String formattedTimestamp =
                            TimestampUtils.toSqlCompliantFunctionCall((String) value);
                    if (!Strings.isNullOrBlank(formattedTimestamp)) {
                        value = convertValueViaQuery(connection, formattedTimestamp);
                    }
                    break;
                case OracleTypes.INTERVALYM:
                case OracleTypes.INTERVALDS:
                    // LogMiner provides these values in SQL-compliant query fragments
                    value = convertValueViaQuery(connection, (String) value);
                    break;
                default:
                    // no -op
                    break;
            }
        }
        return value;
    }

    /**
     * Flink patch: expose the Oracle ROWID of the changed row as a Connect header. See the class
     * javadoc for why this is needed and where the value comes from.
     */
    @Override
    protected Optional<ConnectHeaders> getEmitConnectHeaders() {
        final OffsetContext offset = getOffset();
        if (!(offset instanceof OracleOffsetContext)) {
            return Optional.empty();
        }
        final String rowId = ((OracleOffsetContext) offset).getRowId();
        if (rowId == null) {
            return Optional.empty();
        }
        ConnectHeaders headers = new ConnectHeaders();
        headers.add(ROWID.class.getSimpleName(), new SchemaAndValue(null, rowId));
        return Optional.of(headers);
    }
}
