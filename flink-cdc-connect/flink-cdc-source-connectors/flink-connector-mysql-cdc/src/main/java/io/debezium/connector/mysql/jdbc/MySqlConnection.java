/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.debezium.connector.mysql.jdbc;

import io.debezium.DebeziumException;
import io.debezium.config.Configuration;
import io.debezium.connector.binlog.gtid.GtidSet;
import io.debezium.connector.binlog.jdbc.BinlogConnectorConnection;
import io.debezium.connector.binlog.jdbc.BinlogFieldReader;
import io.debezium.connector.mysql.gtid.GtidUtils;
import io.debezium.connector.mysql.gtid.MySqlGtidSet;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.SQLException;
import java.util.function.Predicate;

/**
 * Copied from Debezium project (2.7.4.Final) with the following Flink-specific changes:
 *
 * <ul>
 *   <li>{@link #filterGtidSet} re-applies Flink's GTID alignment (FLINK-39149): when restoring from
 *       a checkpoint the restored GTID set may contain gaps relative to the server's set, which
 *       makes MySQL replay pre-checkpoint transactions. {@link GtidUtils} fixes the intervals. The
 *       {@code gtid.new.channel.position} option, which Debezium removed in 2.x, is still honored
 *       here (read straight off the connector {@link Configuration}) so that {@code LATEST} keeps
 *       skipping the whole history of newly appeared GTID channels.
 *   <li>{@link #getShowBinaryLogStatement()} kept as an alias for Flink call sites.
 * </ul>
 */
public class MySqlConnection extends BinlogConnectorConnection {

    /**
     * Flink-only: Debezium removed {@code gtid.new.channel.position} in 2.x, but the Flink
     * connector still supports both behaviors. Read directly from the connector configuration.
     */
    public static final String GTID_NEW_CHANNEL_POSITION_PROPERTY = "gtid.new.channel.position";

    private static final Logger LOGGER = LoggerFactory.getLogger(MySqlConnection.class);

    public MySqlConnection(
            MySqlConnectionConfiguration connectionConfig, BinlogFieldReader fieldReader) {
        super(connectionConfig, fieldReader);
    }

    public MySqlConnection(MySqlConnectionConfiguration connectionConfig) {
        this(connectionConfig, new MySqlTextProtocolFieldReader(null));
    }

    public static boolean isNetworkError(SQLException e) {
        String sqlState = e.getSQLState();
        if (sqlState == null) {
            return false;
        }

        return sqlState.equals("08001") // Cannot connect to server
                || sqlState.equals("08003") // Connection does not exist
                || sqlState.equals("08004") // Connection rejected by server
                || sqlState.equals("08006") // Connection failure
                || sqlState.equals("08S01"); // Communication link failure
    }

    /**
     * Debezium 2.7 issues {@code SHOW MASTER STATUS} unconditionally: {@code
     * BinlogConnectorConnection} has no {@code binaryLogStatusStatement()} and no {@code SHOW
     * BINARY LOG STATUS} fallback - MySQL 8.4 renamed the statement and Debezium only learned about
     * it on the 3.x line. The lazy probe this class carried on the 3.6 target therefore has nothing
     * to probe for, and goes away with it.
     */
    public static final String MASTER_STATUS_STATEMENT = "SHOW MASTER STATUS";

    /** Flink alias kept for source compatibility with the pre-3.6 shadow. */
    public String getShowBinaryLogStatement() {
        return MASTER_STATUS_STATEMENT;
    }

    @Override
    public MySqlConnectionConfiguration connectionConfig() {
        return (MySqlConnectionConfiguration) super.connectionConfig();
    }

    @Override
    public boolean isGtidModeEnabled() {
        try {
            return queryAndMap(
                    "SHOW GLOBAL VARIABLES LIKE 'GTID_MODE'",
                    rs -> {
                        if (rs.next()) {
                            return "ON".equalsIgnoreCase(rs.getString(2));
                        }
                        return false;
                    });
        } catch (SQLException e) {
            throw new DebeziumException("Unexpected error while looking at GTID mode: ", e);
        }
    }

    @Override
    public MySqlGtidSet knownGtidSet() {
        try {
            return queryAndMap(
                    MASTER_STATUS_STATEMENT,
                    rs -> {
                        if (rs.next() && rs.getMetaData().getColumnCount() > 4) {
                            // GTID set, may be null, blank, or contain a GTID set
                            return new MySqlGtidSet(rs.getString(5));
                        }
                        return new MySqlGtidSet("");
                    });
        } catch (SQLException e) {
            throw new DebeziumException("Unexpected error while looking at GTID mode: ", e);
        }
    }

    @Override
    public MySqlGtidSet subtractGtidSet(GtidSet set1, GtidSet set2) {
        try {
            return prepareQueryAndMap(
                    "SELECT GTID_SUBTRACT(?, ?)",
                    ps -> {
                        ps.setString(1, set1.toString());
                        ps.setString(2, set2.toString());
                    },
                    rs -> {
                        if (rs.next()) {
                            return new MySqlGtidSet(rs.getString(1));
                        }
                        return new MySqlGtidSet("");
                    });
        } catch (SQLException e) {
            throw new DebeziumException("Unexpected error while executing GTID_SUBTRACT: ", e);
        }
    }

    @Override
    public MySqlGtidSet purgedGtidSet() {
        try {
            return queryAndMap(
                    "SELECT @@global.gtid_purged",
                    rs -> {
                        if (rs.next() && rs.getMetaData().getColumnCount() > 0) {
                            // GTID set, may be null, blank, or contain a GTID set
                            return new MySqlGtidSet(rs.getString(1));
                        }
                        return new MySqlGtidSet("");
                    });
        } catch (SQLException e) {
            throw new DebeziumException(
                    "Unexpected error while looking at gtid_purged variable: ", e);
        }
    }

    @Override
    public MySqlGtidSet filterGtidSet(
            Predicate<String> gtidSourceFilter,
            String offsetGtids,
            GtidSet availableServerGtidSet,
            GtidSet purgedServerGtidSet) {
        return filterGtidSet(
                gtidSourceFilter,
                offsetGtids,
                availableServerGtidSet,
                purgedServerGtidSet,
                isNewChannelPositionLatest(connectionConfig().originalConfig()));
    }

    /**
     * Flink's GTID alignment, extracted so that it can be unit tested without a live server.
     *
     * @param newChannelPositionLatest whether newly appeared GTID channels should start from the
     *     server's latest position (the removed {@code gtid.new.channel.position=latest}) rather
     *     than from the earliest available one.
     */
    public static MySqlGtidSet filterGtidSet(
            Predicate<String> gtidSourceFilter,
            String offsetGtids,
            GtidSet availableServerGtidSet,
            GtidSet purgedServerGtidSet,
            boolean newChannelPositionLatest) {
        if (offsetGtids == null) {
            return null;
        }
        LOGGER.info("Attempting to generate a filtered GTID set");
        LOGGER.info("GTID set from previous recorded offset: {}", offsetGtids);
        MySqlGtidSet filteredGtidSet = new MySqlGtidSet(offsetGtids);
        if (gtidSourceFilter != null) {
            filteredGtidSet = filteredGtidSet.retainAll(gtidSourceFilter);
            LOGGER.info(
                    "GTID set after applying GTID source includes/excludes to previous recorded offset: {}",
                    filteredGtidSet);
        }
        LOGGER.info("GTID set available on server: {}", availableServerGtidSet);

        final MySqlGtidSet availableSet = (MySqlGtidSet) availableServerGtidSet;
        final MySqlGtidSet purgedSet = (MySqlGtidSet) purgedServerGtidSet;

        final MySqlGtidSet mergedGtidSet;
        if (!newChannelPositionLatest) {
            LOGGER.info("Using first available positions for new GTID channels");
            final MySqlGtidSet relevantAvailableServerGtidSet =
                    (gtidSourceFilter != null)
                            ? availableSet.retainAll(gtidSourceFilter)
                            : availableSet;
            LOGGER.info(
                    "Relevant GTID set available on server: {}", relevantAvailableServerGtidSet);
            mergedGtidSet =
                    GtidUtils.fixOldChannelsGtidSet(
                            relevantAvailableServerGtidSet, purgedSet, filteredGtidSet);
        } else {
            LOGGER.info("Using latest positions for new GTID channels");
            mergedGtidSet =
                    GtidUtils.computeLatestModeGtidSet(
                            availableSet, purgedSet, filteredGtidSet, gtidSourceFilter);
        }

        LOGGER.info("Final merged GTID set to use when connecting to MySQL: {}", mergedGtidSet);
        return mergedGtidSet;
    }

    private static boolean isNewChannelPositionLatest(Configuration configuration) {
        final String value = configuration.getString(GTID_NEW_CHANNEL_POSITION_PROPERTY);
        return value != null && "latest".equalsIgnoreCase(value.trim());
    }
}
