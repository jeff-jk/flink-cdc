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

package org.apache.flink.cdc.debezium.utils;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Properties;

/**
 * Rejects user-supplied Debezium passthrough properties that Debezium 2.x no longer honours.
 *
 * <p>This has to be Flink CDC's job: Debezium's {@code Configuration} accepts unknown keys without
 * complaint, and Flink CDC never calls {@code Connector#validate()}. A removed key would therefore
 * be dropped with no log line at any level, and a removed {@code snapshot.mode} value would be
 * silently replaced by the {@code initial} default. Both produce a job that starts happily and does
 * the wrong thing — in the worst cases a full re-snapshot with duplicated rows where the user asked
 * for no snapshot at all.
 */
public class DebeziumPropertiesValidator {

    /** The prefix under which these properties are configured in Flink table options. */
    private static final String DEBEZIUM_OPTIONS_PREFIX = "debezium.";

    private static final String SNAPSHOT_MODE_KEY = "snapshot.mode";

    /**
     * Debezium configuration keys removed in Debezium 2.x, mapped to the key a user should write
     * instead ({@code null} where there is no replacement).
     *
     * <p>Every key below was verified absent from every Debezium 2.7.4.Final jar this repository
     * bundles, and every replacement verified present.
     */
    private static final Map<String, String> REMOVED_KEYS = removedKeys();

    /**
     * {@code snapshot.mode} values removed in Debezium 2.x, mapped to their replacement.
     *
     * <p>Derived from the {@code SnapshotMode} enum constants of every connector jar this
     * repository bundles, at 1.9.8.Final and at 2.7.4.Final. Exactly one value disappears:
     *
     * <pre>
     *   connector    1.9.8.Final                                          2.7.4.Final
     *   mysql        initial initial_only never schema_only               + always no_data
     *                schema_only_recovery when_needed                       recovery
     *                                                                       configuration_based
     *                                                                       custom
     *   postgres     always custom EXPORTED initial initial_only never    - exported
     *                                                                    + no_data when_needed
     *                                                                      configuration_based
     *   oracle       initial initial_only schema_only                    + always no_data
     *                schema_only_recovery                                  recovery when_needed
     *                                                                      configuration_based
     *                                                                      custom
     *   sqlserver    initial initial_only schema_only                    + always no_data
     *   db2          initial initial_only schema_only                      recovery when_needed
     *                                                                      configuration_based
     *                                                                      custom
     *   vitess       (no SnapshotMode enum)                                 initial never
     * </pre>
     *
     * <p>So on a Debezium 2.7 target {@code never}, {@code schema_only} and {@code
     * schema_only_recovery} are all still live values and must NOT be rejected: {@code never} is
     * valid on MySQL, Postgres and Vitess, {@code schema_only} on MySQL, Oracle, SQL Server and
     * Db2, {@code schema_only_recovery} on MySQL and Oracle. That is a change from the Debezium 3.6
     * target, where all three are gone. Because {@code exported} only ever existed on Postgres,
     * rejecting it needs no per-connector scoping and the connector-class exemption table the 3.6
     * target required is not needed here.
     */
    private static final Map<String, String> REMOVED_SNAPSHOT_MODES = removedSnapshotModes();

    private DebeziumPropertiesValidator() {}

    private static Map<String, String> removedKeys() {
        Map<String, String> removed = new LinkedHashMap<>();
        removed.put("database.server.name", "topic.prefix");
        removed.put("database.history", "schema.history.internal");
        removed.put("database.history.name", "schema.history.internal.name");
        // Never a real Debezium key (0 occurrences in any 1.9.8 or 2.7.4 jar), but it appears in
        // enough third-party guides to be worth a clear error rather than a silent no-op.
        removed.put("database.history.instance.name", "schema.history.internal.name");
        removed.put(
                "database.history.skip.unparseable.ddl",
                "schema.history.internal.skip.unparseable.ddl");
        removed.put(
                "database.history.store.only.monitored.tables.ddl",
                "schema.history.internal.store.only.captured.tables.ddl");
        removed.put(
                "database.history.store.only.captured.tables.ddl",
                "schema.history.internal.store.only.captured.tables.ddl");
        removed.put("database.history.ddl.filter", "schema.history.internal.ddl.filter");
        removed.put("table.whitelist", "table.include.list");
        removed.put("table.blacklist", "table.exclude.list");
        removed.put("database.whitelist", "database.include.list");
        removed.put("database.blacklist", "database.exclude.list");
        removed.put("column.whitelist", "column.include.list");
        removed.put("column.blacklist", "column.exclude.list");
        removed.put("schema.whitelist", "schema.include.list");
        removed.put("schema.blacklist", "schema.exclude.list");
        removed.put("sanitize.field.names", "field.name.adjustment.mode");
        removed.put("toasted.value.placeholder", "unavailable.value.placeholder");
        removed.put("snapshot.custom.class", "snapshot.mode.custom.name");
        removed.put("transaction.topic", "topic.transaction");
        removed.put("source.struct.version", null);
        // Never a real Debezium key either (0 occurrences in any 1.9.8 or 2.7.4 jar), but it is
        // still recommended by third-party guides and by this project's own FAQ history. Oracle
        // table-name case sensitivity comes from StreamingAdapter#getTableNameCaseSensitivity,
        // which no configuration key feeds on either version, so a clear error beats a no-op.
        removed.put("database.tablename.case.insensitive", null);
        // NOT listed: "gtid.new.channel.position". Debezium removed it in 2.x - 0 occurrences in
        // any 2.7.4.Final jar, same as at 3.6.1 - but this
        // repository's MySQL fork deliberately re-implements it -- see
        // io.debezium.connector.mysql.jdbc.MySqlConnection#isNewChannelPositionLatest, which reads
        // the key straight off the connector config to drive filterGtidSet. Rejecting it here would
        // make a feature the fork advertises unreachable.
        return Collections.unmodifiableMap(removed);
    }

    private static Map<String, String> removedSnapshotModes() {
        Map<String, String> removed = new LinkedHashMap<>();
        // Postgres-only, and gone by 2.0: the export-snapshot mechanism became how `initial`
        // works, so there is nothing left to select.
        removed.put("exported", "initial");
        return Collections.unmodifiableMap(removed);
    }

    /** Validates a whole set of Debezium properties. A {@code null} argument is a no-op. */
    public static void validate(Properties properties) {
        if (properties == null) {
            return;
        }
        for (String name : properties.stringPropertyNames()) {
            validateRemovedKey(name);
            if (SNAPSHOT_MODE_KEY.equals(name)) {
                validateSnapshotMode(properties.getProperty(name));
            }
        }
    }

    /**
     * Validates a single Debezium property.
     *
     * @param key the Debezium property name, i.e. with the {@code debezium.} table-option prefix
     *     already stripped
     * @param value the configured value, may be {@code null}
     */
    public static void validate(String key, String value) {
        validateRemovedKey(key);
        if (SNAPSHOT_MODE_KEY.equals(key)) {
            validateSnapshotMode(value);
        }
    }

    /**
     * Validates a single Debezium property <em>name</em> only.
     *
     * <p>Use this where only the key is known, e.g. while parsing table options.
     *
     * @param key the Debezium property name, i.e. with the {@code debezium.} table-option prefix
     *     already stripped
     */
    public static void validateKey(String key) {
        validateRemovedKey(key);
    }

    private static void validateRemovedKey(String key) {
        if (REMOVED_KEYS.containsKey(key)) {
            String replacement = REMOVED_KEYS.get(key);
            throw new IllegalArgumentException(
                    String.format(
                            "The Debezium option '%s%s' was removed in Debezium 2.x and would be "
                                    + "silently ignored. %s",
                            DEBEZIUM_OPTIONS_PREFIX,
                            key,
                            replacement == null
                                    ? "It has no replacement; please remove it."
                                    : String.format(
                                            "Please use '%s%s' instead.",
                                            DEBEZIUM_OPTIONS_PREFIX, replacement)));
        }
    }

    private static void validateSnapshotMode(String value) {
        if (value == null) {
            return;
        }
        String normalized = value.trim().toLowerCase();
        String replacement = REMOVED_SNAPSHOT_MODES.get(normalized);
        if (replacement != null) {
            throw new IllegalArgumentException(
                    String.format(
                            "The snapshot mode '%s%s' = '%s' was removed in Debezium 2.x. "
                                    + "Debezium's SnapshotMode.parse() returns null for it and the "
                                    + "connector falls back to 'initial' without any warning, "
                                    + "taking a full data snapshot. Please use '%s' instead.",
                            DEBEZIUM_OPTIONS_PREFIX, SNAPSHOT_MODE_KEY, value, replacement));
        }
    }
}
