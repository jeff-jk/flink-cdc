/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */

package io.debezium.connector.mysql.jdbc;

import io.debezium.config.Configuration;
import io.debezium.connector.binlog.BinlogConnectorConfig;
import io.debezium.connector.binlog.jdbc.BinlogConnectionConfiguration;
import io.debezium.connector.mysql.MySqlConnectorConfig;
import io.debezium.jdbc.JdbcConnection;
import io.debezium.util.Strings;

import java.util.Properties;
import java.util.TreeMap;

/**
 * Copied from Debezium project (2.7.4.Final) to add custom JDBC properties to the JDBC url.
 *
 * <p>The extra {@link Properties} constructor parameter is used to build the JDBC url pattern and
 * may overwrite Debezium's defaults; this backs the Flink {@code jdbc.properties.*} connector
 * options.
 *
 * <p>Debezium 2.7 builds the {@code ConnectionFactory} from inside {@link
 * BinlogConnectionConfiguration}'s constructor — verified by javap of 2.7.4.Final, which invokes
 * {@code createFactory} and assigns the {@code factory} field before returning — i.e. before this
 * subclass' fields are assigned, so the pending properties are handed over through a {@link
 * ThreadLocal} that is cleared as soon as construction finishes.
 */
public class MySqlConnectionConfiguration extends BinlogConnectionConfiguration {

    private static final String JDBC_PROPERTY_CONNECTION_TIME_ZONE = "connectionTimeZone";

    /**
     * Same as Debezium's {@code MySqlConnectionConfiguration.URL_PATTERN} but without the
     * hard-coded property list — those are contributed by {@link #DEFAULT_JDBC_PROPERTIES} so that
     * users can override any of them through {@code jdbc.properties.*}.
     */
    private static final String JDBC_URL_PATTERN =
            "${protocol}://${hostname}:${port}/?connectTimeout=${connectTimeout}";

    private static final Properties DEFAULT_JDBC_PROPERTIES = initializeDefaultJdbcProperties();

    private static final ThreadLocal<Properties> PENDING_JDBC_PROPERTIES = new ThreadLocal<>();

    private String urlPattern;

    public MySqlConnectionConfiguration(Configuration config) {
        this(config, new Properties());
    }

    public MySqlConnectionConfiguration(Configuration config, Properties jdbcProperties) {
        super(stashJdbcProperties(config, jdbcProperties));
        PENDING_JDBC_PROPERTIES.remove();
    }

    private static Configuration stashJdbcProperties(
            Configuration config, Properties jdbcProperties) {
        PENDING_JDBC_PROPERTIES.set(jdbcProperties == null ? new Properties() : jdbcProperties);
        return config;
    }

    @Override
    public String getUrlPattern() {
        // May be invoked from the super constructor, before any subclass field initializer runs.
        if (urlPattern == null) {
            urlPattern = formatJdbcUrl(PENDING_JDBC_PROPERTIES.get());
        }
        return urlPattern;
    }

    private static String formatJdbcUrl(Properties jdbcProperties) {
        Properties combinedProperties = new Properties();
        combinedProperties.putAll(DEFAULT_JDBC_PROPERTIES);
        if (jdbcProperties != null) {
            combinedProperties.putAll(jdbcProperties);
        }

        StringBuilder jdbcUrlStringBuilder = new StringBuilder(JDBC_URL_PATTERN);
        // Sort for a deterministic url (Properties iteration order is unspecified).
        new TreeMap<>(combinedProperties)
                .forEach(
                        (key, value) ->
                                jdbcUrlStringBuilder
                                        .append("&")
                                        .append(key)
                                        .append("=")
                                        .append(value));

        return jdbcUrlStringBuilder.toString();
    }

    private static Properties initializeDefaultJdbcProperties() {
        Properties defaultJdbcProperties = new Properties();
        defaultJdbcProperties.setProperty("useInformationSchema", "true");
        defaultJdbcProperties.setProperty("nullCatalogMeansCurrent", "false");
        defaultJdbcProperties.setProperty("useUnicode", "true");
        defaultJdbcProperties.setProperty("zeroDateTimeBehavior", "CONVERT_TO_NULL");
        defaultJdbcProperties.setProperty("characterEncoding", "UTF-8");
        defaultJdbcProperties.setProperty("characterSetResults", "UTF-8");
        return defaultJdbcProperties;
    }

    @Override
    protected String getConnectionTimeZonePropertyName() {
        return JDBC_PROPERTY_CONNECTION_TIME_ZONE;
    }

    @Override
    protected String resolveConnectionTimeZone(Configuration dbConfig) {
        // Debezium by default expects time zoned data delivered in server timezone
        return Strings.defaultIfBlank(
                dbConfig.getString(JDBC_PROPERTY_CONNECTION_TIME_ZONE), "SERVER");
    }

    @Override
    protected Configuration.Builder getDatabaseConfiguration(Configuration configuration) {
        Configuration.Builder builder = super.getDatabaseConfiguration(configuration);
        builder.withDefault(
                MySqlConnectorConfig.JDBC_PROTOCOL,
                MySqlConnectorConfig.JDBC_PROTOCOL.defaultValue());
        return builder;
    }

    @Override
    protected JdbcConnection.ConnectionFactory createFactory(Configuration configuration) {
        final String driverClassName = configuration.getString(MySqlConnectorConfig.JDBC_DRIVER);
        return JdbcConnection.patternBasedFactory(
                getUrlPattern(),
                driverClassName,
                getClass().getClassLoader(),
                MySqlConnectorConfig.JDBC_PROTOCOL);
    }

    // Debezium 3.x introduced MySqlConnectorConfig.MySqlSecureConnectionMode (to add MariaDB's
    // own modes alongside); at 2.7.4 that nested enum does not exist (javap: class not found),
    // there is one shared SecureConnectionMode on BinlogConnectorConfig, and SSL_MODE is declared
    // there too.
    @Override
    public BinlogConnectorConfig.SecureConnectionMode sslMode() {
        final String sslMode = originalConfig().getString(BinlogConnectorConfig.SSL_MODE);
        return BinlogConnectorConfig.SecureConnectionMode.parse(sslMode);
    }

    @Override
    public boolean sslModeEnabled() {
        return sslMode() != BinlogConnectorConfig.SecureConnectionMode.DISABLED;
    }
}
