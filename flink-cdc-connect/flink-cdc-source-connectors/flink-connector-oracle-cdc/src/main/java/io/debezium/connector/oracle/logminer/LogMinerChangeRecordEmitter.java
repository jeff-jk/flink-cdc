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
 * Copied from Debezium 2.7.4.Final. Emits change records based on an event read from Oracle
 * LogMiner.
 *
 * <p>Flink patch: overrides {@link #getEmitConnectHeaders()} so that every emitted change record
 * carries the Oracle {@code ROWID} of the changed row as a Kafka Connect header. The incremental
 * source uses ROWID as the default chunk key column (Oracle tables need not have a primary key), so
 * {@code OracleSourceFetchTaskContext#isRecordBetween} needs the ROWID of each streamed record to
 * decide whether it belongs to the snapshot split currently being backfilled.
 *
 * <p>Unlike the pre-migration (Debezium 1.9.8) shadow, the ROWID is no longer threaded through the
 * constructor from {@code AbstractLogMinerEventProcessor}. Vanilla Debezium 2.7.4 already sets it
 * on the offset context — {@code offsetContext.setRowId(event.getRowId())} in {@code
 * AbstractLogMinerEventProcessor#dispatchDataChangeEvent} — so it can simply be read back off the
 * offset here. That is why the 1,728-line {@code AbstractLogMinerEventProcessor} shadow the 1.9.8
 * fork carried is <em>not</em> restored on the 2.7 target: its entire semantic patch was adding a
 * tenth {@code rowId} constructor argument at the two emitter construction sites, and 2.7.4 makes
 * that argument unnecessary.
 *
 * <p>The rest of this file is vanilla 2.7.4.Final.
 */
public class LogMinerChangeRecordEmitter extends BaseChangeRecordEmitter<Object> {

    /**
     * Name of the Connect header carrying the row's Oracle ROWID. Read back by {@code
     * OracleSourceFetchTaskContext#isRecordBetween}.
     */
    public static final String ROWID_HEADER = ROWID.class.getSimpleName();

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
     *
     * <p>Contract: a present {@code Optional} holding exactly one {@link #ROWID_HEADER} header
     * whenever the offset context can supply a ROWID. For LogMiner DML that is always: vanilla
     * 2.7.4's {@code AbstractLogMinerEventProcessor} calls {@code
     * offsetContext.setRowId(event.getRowId())} before both {@code LogMinerChangeRecordEmitter}
     * construction sites, on every path. Verified in the 2.7.4 bytecode of {@code
     * AbstractLogMinerEventProcessor#dispatchDataChangeEvent}: {@code LogMinerEvent.getRowId()} at
     * offset 142 feeds {@code OracleOffsetContext.setRowId(String)} at 145, and the two {@code
     * LogMinerChangeRecordEmitter} constructions are at 191/247 and 255/313; the only branches in
     * between are an {@code instanceof RedoSqlDmlEvent} test (153) and the {@code instanceof
     * TruncateEvent} test (188) that picks which of the two constructors to call — neither can skip
     * the {@code setRowId}. The 1.9.8 shadow took the ROWID through its constructor and could
     * therefore return {@code Optional.of(...)} unconditionally.
     *
     * <p>The two guards below mark states that should not occur, and deliberately do <em>not</em>
     * throw. The header is consumed in exactly one place — {@code
     * OracleSourceFetchTaskContext#isRecordBetween}, i.e. only while backfilling a snapshot split
     * whose chunk key column is ROWID. A job that sets {@code
     * scan.incremental.snapshot.chunk.key-column}, or that has finished its snapshot phase, never
     * reads it, so failing every emitted record over a value nobody asked for would be a worse
     * regression than the missing header. The loud failure lives in {@code
     * OracleSourceFetchTaskContext#extractRowId} instead: it is the only caller that needs the
     * value, so it is the only one that can say why.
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
        headers.add(ROWID_HEADER, new SchemaAndValue(null, rowId));
        return Optional.of(headers);
    }
}
