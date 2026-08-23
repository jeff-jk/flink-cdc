/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.mysql;

import com.github.shyiko.mysql.binlog.BinaryLogClient;
import com.github.shyiko.mysql.binlog.GtidSet;
import com.github.shyiko.mysql.binlog.event.AnnotateRowsEventData;
import com.github.shyiko.mysql.binlog.event.DeleteRowsEventData;
import com.github.shyiko.mysql.binlog.event.Event;
import com.github.shyiko.mysql.binlog.event.EventData;
import com.github.shyiko.mysql.binlog.event.EventType;
import com.github.shyiko.mysql.binlog.event.GtidEventData;
import com.github.shyiko.mysql.binlog.event.GtidTaggedEventData;
import com.github.shyiko.mysql.binlog.event.MySqlGtid;
import com.github.shyiko.mysql.binlog.event.RowsQueryEventData;
import com.github.shyiko.mysql.binlog.event.WriteRowsEventData;
import com.github.shyiko.mysql.binlog.event.deserialization.EventDeserializer;
import com.github.shyiko.mysql.binlog.network.SSLMode;
import io.debezium.DebeziumException;
import io.debezium.connector.binlog.BinlogConnectorConfig;
import io.debezium.connector.binlog.BinlogStreamingChangeEventSource;
import io.debezium.connector.binlog.jdbc.BinlogConnectorConnection;
import io.debezium.connector.mysql.util.ErrorMessageUtils;
import io.debezium.pipeline.ErrorHandler;
import io.debezium.pipeline.EventDispatcher;
import io.debezium.pipeline.source.spi.ChangeEventSource.ChangeEventSourceContext;
import io.debezium.relational.TableId;
import io.debezium.snapshot.SnapshotterService;
import io.debezium.util.Clock;
import org.apache.kafka.connect.source.SourceConnector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.RandomAccess;
import java.util.function.Predicate;

/**
 * Copied from flink-connector-mysql-cdc to be compatible with OceanBase Binlog Service.
 *
 * <p>Copied from Debezium project (3.6.1.Final) to enrich the error message raised on binlog client
 * failures via {@link ErrorMessageUtils#optimizeErrorMessage(String)} — see {@link
 * #wrap(Throwable)}.
 *
 * <p>OceanBase-specific patch: {@code HEARTBEAT} events must not advance the restart-skip counter.
 * The OceanBase Binlog Service emits HEARTBEAT events that are <em>not</em> replayed when the
 * client reconnects at the same binlog position, so counting them in {@code restartEventsToSkip}
 * would make the connector skip that many real events after a restart. See {@link #handleEvent}.
 *
 * <p>Everything else is vanilla; the GTID alignment patch that used to live in this class moved to
 * {@code io.debezium.connector.mysql.jdbc.MySqlConnection#filterGtidSet}, which is where Debezium
 * 3.x performs GTID filtering.
 *
 * @author Jiri Pechanec
 */
public class MySqlStreamingChangeEventSource
        extends BinlogStreamingChangeEventSource<MySqlPartition, MySqlOffsetContext> {

    private static final Logger LOGGER =
            LoggerFactory.getLogger(MySqlStreamingChangeEventSource.class);

    private final MySqlConnectorConfig connectorConfig;
    private GtidSet gtidSet;

    public MySqlStreamingChangeEventSource(
            MySqlConnectorConfig connectorConfig,
            BinlogConnectorConnection connection,
            EventDispatcher<MySqlPartition, TableId> dispatcher,
            ErrorHandler errorHandler,
            Clock clock,
            MySqlTaskContext taskContext,
            MySqlDatabaseSchema schema,
            MySqlStreamingChangeEventSourceMetrics metrics,
            SnapshotterService snapshotterService,
            BinaryLogClient binaryLogClient) {
        super(
                connectorConfig,
                connection,
                dispatcher,
                errorHandler,
                clock,
                taskContext,
                schema,
                metrics,
                snapshotterService,
                binaryLogClient);
        this.connectorConfig = connectorConfig;
    }

    @Override
    protected void setEventTimestamp(Event event, long eventTs) {
        if (eventTimestamp == null || !isGtidModeEnabled()) {
            // Fallback to second resolution event timestamps
            eventTimestamp = Instant.ofEpochMilli(eventTs);
        } else if (isGtidEvent(event)) {
            // Prefer higher resolution replication timestamps from MySQL 8 GTID events, if possible
            final long gtidEventTs = getOriginalCommitTimestamp(event);
            if (gtidEventTs != 0) {
                // >= MySQL 8.0.1, prefer the higher resolution replication timestamp
                eventTimestamp = Instant.EPOCH.plus(gtidEventTs, ChronoUnit.MICROS);
            } else {
                // Fallback to second resolution event timestamps
                eventTimestamp = Instant.ofEpochMilli(eventTs);
            }
        }
    }

    /**
     * Handle the supplied event with a {@link GtidEventData} or {@link GtidTaggedEventData} that
     * signals the beginning of a GTID transaction. We don't yet know whether this transaction
     * contains any events we're interested in, but we have to record it so that we know the
     * position of this event and know we've processed the binlog to this point.
     *
     * <p>Note that this captures the current GTID and complete GTID set, regardless of whether the
     * connector is {@link MySqlConnectorConfig#getGtidSourceFilter() filtering} the GTID set upon
     * connection. We do this because we actually want to capture all GTID set values found in the
     * binlog, whether or not we process them. However, only when we connect do we actually want to
     * pass to MySQL only those GTID ranges that are applicable per the configuration.
     *
     * @param partition the partition; never null
     * @param offsetContext the offset context; never null
     * @param event the GTID event to be processed; may not be null
     * @param gtidSourceFilter the GTID source filter
     */
    @Override
    protected void handleGtidEvent(
            MySqlPartition partition,
            MySqlOffsetContext offsetContext,
            Event event,
            Predicate<String> gtidSourceFilter) {
        LOGGER.debug("GTID transaction: {}", event);
        final MySqlGtid mySqlGtid = getGtid(event);
        String gtid = mySqlGtid.toString();
        gtidSet.add(gtid);
        offsetContext.startGtid(gtid, gtidSet.toString()); // rather than use the client's GTID set
        setIgnoreDmlEventByGtidSource(false);
        if (gtidSourceFilter != null && gtid != null) {
            String uuid = mySqlGtid.getServerId().toString();
            if (!gtidSourceFilter.test(uuid)) {
                setIgnoreDmlEventByGtidSource(true);
            }
        }
        setGtidChanged(gtid);
    }

    /**
     * Handle the supplied event with an {@link RowsQueryEventData} or {@link AnnotateRowsEventData}
     * by recording the original SQL query that generated the event.
     *
     * @param event the database change data event to be processed; may not be null
     */
    @Override
    protected void handleRecordingQuery(MySqlOffsetContext offsetContext, Event event) {
        final EventData eventData = unwrapData(event);
        if (eventData instanceof RowsQueryEventData) {
            final String query = ((RowsQueryEventData) eventData).getQuery();
            offsetContext.setQuery(query);
        }
    }

    @Override
    public void init(MySqlOffsetContext offsetContext) {
        setEffectiveOffsetContext(
                offsetContext != null
                        ? offsetContext
                        : MySqlOffsetContext.initial(connectorConfig));
    }

    @Override
    protected Class<? extends SourceConnector> getConnectorClass() {
        return MySqlConnector.class;
    }

    @Override
    protected EventType getIncludeQueryEventType() {
        return EventType.ROWS_QUERY;
    }

    @Override
    protected EventType getGtidEventType() {
        return EventType.GTID;
    }

    @Override
    protected List<EventType> getGtidEventTypes() {
        return List.of(EventType.GTID, EventType.GTID_TAGGED);
    }

    @Override
    protected void initializeGtidSet(String value) {
        this.gtidSet = new GtidSet(value);
    }

    @Override
    protected SSLMode sslModeFor(BinlogConnectorConfig.SecureConnectionMode mode) {
        switch ((MySqlConnectorConfig.MySqlSecureConnectionMode) mode) {
            case DISABLED:
                return SSLMode.DISABLED;
            case PREFERRED:
                return SSLMode.PREFERRED;
            case REQUIRED:
                return SSLMode.REQUIRED;
            case VERIFY_CA:
                return SSLMode.VERIFY_CA;
            case VERIFY_IDENTITY:
                return SSLMode.VERIFY_IDENTITY;
        }
        return null;
    }

    private boolean isGtidEvent(Event event) {
        final EventType eventType = event.getHeader().getEventType();
        return eventType == EventType.GTID || eventType == EventType.GTID_TAGGED;
    }

    private long getOriginalCommitTimestamp(Event event) {
        final EventData eventData = unwrapData(event);
        if (eventData instanceof GtidEventData) {
            return ((GtidEventData) eventData).getOriginalCommitTimestamp();
        }
        if (eventData instanceof GtidTaggedEventData) {
            return ((GtidTaggedEventData) eventData).getOriginalCommitTimestamp();
        }
        throw new IllegalArgumentException(
                "Unexpected GTID event data type: " + eventData.getClass());
    }

    private MySqlGtid getGtid(Event event) {
        final EventData eventData = unwrapData(event);
        if (eventData instanceof GtidEventData) {
            return ((GtidEventData) eventData).getMySqlGtid();
        }
        if (eventData instanceof GtidTaggedEventData) {
            return ((GtidTaggedEventData) eventData).getMySqlGtid();
        }
        throw new IllegalArgumentException(
                "Unexpected GTID event data type: " + eventData.getClass());
    }

    /**
     * OceanBase patch (was: "Skip HeartBeat event for OceanBase Binlog Service" in the 1.9.8-based
     * shadow, where the {@code offsetContext.completeEvent()} call inside {@code handleEvent} was
     * guarded by {@code eventType != EventType.HEARTBEAT}).
     *
     * <p>Debezium 3.6's {@link BinlogStreamingChangeEventSource#handleEvent} is a single monolithic
     * method whose collaborators ({@code eventHandlers}, {@code errorHandler}, {@code
     * eventDispatcher}, {@code initialEventsToSkip}, {@code skipEvent}, {@code lastOffset}) are all
     * private, so the body cannot be re-implemented here. Instead we delegate to super and then
     * undo the one side effect we do not want: {@code offsetContext.completeEvent()} increments
     * {@code restartEventsToSkip}. Snapshotting the skip counters around the super call and
     * restoring them afterwards is equivalent to never having called {@code completeEvent()} for
     * this event — {@code handleServerHeartbeat} itself only dispatches a heartbeat and touches no
     * other state.
     */
    @Override
    protected void handleEvent(
            MySqlPartition partition,
            MySqlOffsetContext offsetContext,
            ChangeEventSourceContext context,
            Event event) {
        ensureRandomAccessRows(event);
        if (event == null
                || offsetContext == null
                || event.getHeader().getEventType() != EventType.HEARTBEAT) {
            super.handleEvent(partition, offsetContext, context, event);
            return;
        }
        final long eventsToSkip = offsetContext.eventsToSkipUponRestart();
        final int rowsToSkip = offsetContext.rowsToSkipUponRestart();
        super.handleEvent(partition, offsetContext, context, event);
        offsetContext.setInitialSkips(eventsToSkip, rowsToSkip);
    }

    /**
     * Flink patch: append actionable hints (server-id conflicts, expired binlogs) to the exception
     * message before it surfaces to the user.
     */
    @Override
    protected DebeziumException wrap(Throwable error) {
        final DebeziumException wrapped = super.wrap(error);
        return new DebeziumException(
                ErrorMessageUtils.optimizeErrorMessage(wrapped.getMessage()), error);
    }

    /**
     * FLINK-38846: restore the linear row loop that the Debezium 3.x re-port dropped.
     *
     * <p>{@code BinlogStreamingChangeEventSource#handleChange} — private in 3.6.1, so it cannot be
     * overridden — walks the row list by index: {@code for (int i = 0; i < rows.size(); i++)
     * rows.get(i)}. {@code WriteRowsEventDataDeserializer} and {@code
     * DeleteRowsEventDataDeserializer} in mysql-binlog-connector-java 0.41.0 build that list as a
     * {@link java.util.LinkedList} and {@code getRows()} returns it unwrapped, so every INSERT and
     * DELETE row event is traversed in O(n^2). ({@code UpdateRowsEventDataDeserializer} already
     * builds an {@link ArrayList}, which is why UPDATE is not affected.) With {@code
     * binlog_row_event_max_size} at its 8 KB default a narrow table lands at several hundred rows
     * per event, where the index walk costs hundreds of microseconds of pure pointer chasing per
     * event.
     *
     * <p>Copying the list into an {@link ArrayList} once, before the base class sees the event,
     * gives back O(n) without duplicating any of Debezium's deserializer wiring. The copy is
     * shallow — the row arrays themselves are not touched — and is skipped when the list already
     * supports random access, so a future upstream fix makes this a no-op rather than a second
     * copy.
     */
    // package-private for MySqlStreamingChangeEventSourceRowsTest
    static void ensureRandomAccessRows(Event event) {
        if (event == null || event.getHeader() == null) {
            return;
        }
        final EventType eventType = event.getHeader().getEventType();
        if (EventType.isWrite(eventType)) {
            final WriteRowsEventData data = unwrapEventData(event);
            if (data != null && !(data.getRows() instanceof RandomAccess)) {
                data.setRows(new ArrayList<>(data.getRows()));
            }
        } else if (EventType.isDelete(eventType)) {
            final DeleteRowsEventData data = unwrapEventData(event);
            if (data != null && !(data.getRows() instanceof RandomAccess)) {
                data.setRows(new ArrayList<>(data.getRows()));
            }
        }
    }

    @SuppressWarnings("unchecked")
    private static <T extends EventData> T unwrapEventData(Event event) {
        EventData data = event.getData();
        if (data instanceof EventDeserializer.EventDataWrapper) {
            data = ((EventDeserializer.EventDataWrapper) data).getInternal();
        }
        try {
            return (T) data;
        } catch (ClassCastException e) {
            // an INCIDENT pseudo-event carrying EventDataDeserializationExceptionData, or any
            // future payload we do not recognise: leave it to the base class untouched
            return null;
        }
    }
}
