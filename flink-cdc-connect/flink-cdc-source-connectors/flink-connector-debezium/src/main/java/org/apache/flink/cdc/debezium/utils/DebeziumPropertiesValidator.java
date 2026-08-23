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
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Properties;
import java.util.Set;

/**
 * Rejects user-supplied Debezium passthrough properties that Debezium 3.x no longer honours.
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
     * Debezium configuration keys removed in Debezium 2.x/3.x, mapped to the key a user should
     * write instead ({@code null} where there is no replacement).
     *
     * <p>Every key below was verified absent from every jar of Debezium 3.6.1.Final, and every
     * replacement verified present.
     */
    private static final Map<String, String> REMOVED_KEYS = removedKeys();

    /**
     * {@code snapshot.mode} values removed in Debezium 2.x, mapped to their replacement.
     *
     * <p>{@code schema_only} is rejected even though the Db2 connector still declares the enum
     * constant, because Db2 ships no {@code SchemaOnlySnapshotter} — {@code no_data} is the value
     * to use on every relational connector.
     */
    private static final Map<String, String> REMOVED_SNAPSHOT_MODES = removedSnapshotModes();

    /**
     * The connector-class property every Flink CDC source builder sets before starting Debezium.
     */
    private static final String CONNECTOR_CLASS_KEY = "connector.class";

    /**
     * Removed {@code snapshot.mode} values that an individual connector still genuinely accepts,
     * keyed by a distinctive fragment of its {@code connector.class}.
     *
     * <p>Checked against the {@code SnapshotMode} enum constants of every Debezium 3.6.1.Final
     * connector jar this repository bundles. Only Vitess is affected: its enum is still exactly
     * <code>{INITIAL, NEVER}</code>, so for Vitess {@code never} is the correct value and {@code
     * no_data} is the one that would be silently discarded. Db2 still declares {@code schema_only}
     * but registers no {@code SchemaOnlySnapshotter}, so it stays rejected.
     */
    private static final Map<String, Set<String>> CONNECTOR_SNAPSHOT_MODE_EXEMPTIONS =
            connectorSnapshotModeExemptions();

    private DebeziumPropertiesValidator() {}

    private static Map<String, String> removedKeys() {
        Map<String, String> removed = new LinkedHashMap<>();
        removed.put("database.server.name", "topic.prefix");
        removed.put("database.history", "schema.history.internal");
        removed.put("database.history.instance.name", "schema.history.internal.instance.name");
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
        removed.put("database.tablename.case.insensitive", null);
        // NOT listed: "gtid.new.channel.position". Debezium did remove it in 3.x, but this
        // repository's MySQL fork deliberately re-implements it -- see
        // io.debezium.connector.mysql.jdbc.MySqlConnection#isNewChannelPositionLatest, which reads
        // the key straight off the connector config to drive filterGtidSet. Rejecting it here would
        // make a feature the fork advertises unreachable.
        return Collections.unmodifiableMap(removed);
    }

    private static Map<String, String> removedSnapshotModes() {
        Map<String, String> removed = new LinkedHashMap<>();
        removed.put("never", "no_data");
        removed.put("schema_only", "no_data");
        removed.put("schema_only_recovery", "recovery");
        return Collections.unmodifiableMap(removed);
    }

    private static Map<String, Set<String>> connectorSnapshotModeExemptions() {
        Map<String, Set<String>> exemptions = new LinkedHashMap<>();
        exemptions.put(
                "vitess",
                Collections.unmodifiableSet(new HashSet<>(Collections.singletonList("never"))));
        return Collections.unmodifiableMap(exemptions);
    }

    /**
     * Validates a whole set of Debezium properties. A {@code null} argument is a no-op.
     *
     * <p>When the map carries a {@code connector.class} — every Flink CDC source builder sets one
     * before Debezium starts — the {@code snapshot.mode} check is scoped to the values that
     * connector actually dropped, so a connector that still declares a value is not rejected for
     * using it.
     */
    public static void validate(Properties properties) {
        if (properties == null) {
            return;
        }
        Set<String> exempt = exemptSnapshotModes(properties.getProperty(CONNECTOR_CLASS_KEY));
        for (String name : properties.stringPropertyNames()) {
            validateRemovedKey(name);
            if (SNAPSHOT_MODE_KEY.equals(name)) {
                validateSnapshotMode(properties.getProperty(name), exempt);
            }
        }
    }

    private static Set<String> exemptSnapshotModes(String connectorClass) {
        if (connectorClass == null) {
            return Collections.emptySet();
        }
        String lower = connectorClass.toLowerCase();
        for (Map.Entry<String, Set<String>> entry : CONNECTOR_SNAPSHOT_MODE_EXEMPTIONS.entrySet()) {
            if (lower.contains(entry.getKey())) {
                return entry.getValue();
            }
        }
        return Collections.emptySet();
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
            validateSnapshotMode(value, Collections.emptySet());
        }
    }

    /**
     * Validates a single Debezium property <em>name</em> only.
     *
     * <p>Use this where the target connector is not yet known, so that a {@code snapshot.mode}
     * value one connector still accepts is not rejected on another connector's behalf. The value is
     * checked further down, once {@code connector.class} is on the property map — see {@link
     * #validate(Properties)}.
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
                            "The Debezium option '%s%s' was removed in Debezium 3.x and would be "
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

    private static void validateSnapshotMode(String value, Set<String> exemptValues) {
        if (value == null) {
            return;
        }
        String normalized = value.trim().toLowerCase();
        if (exemptValues.contains(normalized)) {
            return;
        }
        String replacement = REMOVED_SNAPSHOT_MODES.get(normalized);
        if (replacement != null) {
            throw new IllegalArgumentException(
                    String.format(
                            "The snapshot mode '%s%s' = '%s' was removed in Debezium 3.x. "
                                    + "Debezium's SnapshotMode.parse() returns null for it and the "
                                    + "connector falls back to 'initial' without any warning, "
                                    + "taking a full data snapshot; on the connectors that still "
                                    + "declare the enum constant it instead fails later during "
                                    + "snapshotter service resolution. Please use '%s' instead.",
                            DEBEZIUM_OPTIONS_PREFIX, SNAPSHOT_MODE_KEY, value, replacement));
        }
    }
}
