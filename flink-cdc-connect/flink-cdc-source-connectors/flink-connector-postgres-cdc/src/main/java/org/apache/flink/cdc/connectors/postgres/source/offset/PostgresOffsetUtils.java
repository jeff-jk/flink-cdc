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

package org.apache.flink.cdc.connectors.postgres.source.offset;

import org.apache.flink.cdc.connectors.base.source.meta.offset.Offset;
import org.apache.flink.util.FlinkRuntimeException;

import io.debezium.connector.postgresql.PostgresOffsetContext;
import io.debezium.connector.postgresql.SourceInfo;
import io.debezium.pipeline.txmetadata.TransactionContext;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/** Utils for handling {@link PostgresOffset}. */
public class PostgresOffsetUtils {

    /**
     * Keys whose value {@link PostgresOffsetContext.Loader#load} reads as a {@link Number} (via its
     * {@code readOptionalLong} helper, or a {@code getOrDefault(key, 0L)} cast to {@link Long}).
     * Passing a {@code String} for any of these fails with a {@link ClassCastException} inside
     * Debezium.
     */
    private static final Set<String> LONG_VALUED_KEYS =
            Collections.unmodifiableSet(
                    new HashSet<>(
                            Arrays.asList(
                                    SourceInfo.LSN_KEY,
                                    SourceInfo.TXID_KEY,
                                    SourceInfo.XMIN_KEY,
                                    SourceInfo.TIMESTAMP_USEC_KEY,
                                    PostgresOffsetContext.LAST_COMPLETELY_PROCESSED_LSN_KEY,
                                    PostgresOffsetContext.LAST_COMMIT_LSN_KEY)));

    /**
     * Keys whose value the loader reads as a {@link Boolean} via {@code getOrDefault(key,
     * Boolean.FALSE)}. Note that {@code snapshot} and {@code snapshot_completed} are NOT in this
     * set on purpose: {@code OffsetContext.Loader#loadSnapshot} / {@code #loadSnapshotCompleted}
     * accept both the boxed value and its string form, and {@code snapshot} is a {@code
     * SnapshotType} name rather than a boolean since Debezium 2.x.
     */
    private static final Set<String> BOOLEAN_VALUED_KEYS =
            Collections.singleton(SourceInfo.LAST_SNAPSHOT_RECORD_KEY);

    /**
     * Prefix of the per-data-collection event counters written by {@link TransactionContext#store}
     * when {@code provide.transaction.metadata} is enabled; read back with a cast to {@link Long}.
     */
    private static final String TRANSACTION_TABLE_COUNT_PREFIX =
            "transaction_data_collection_order_";

    public static PostgresOffsetContext getPostgresOffsetContext(
            PostgresOffsetContext.Loader loader, Offset offset) {

        Map<String, String> offsetStrMap =
                Objects.requireNonNull(offset, "offset is null for the sourceSplitBase")
                        .getOffset();

        // Flink persists split offsets as Map<String, String> (see
        // IncrementalSourceRecordEmitter#getOffsetPosition and SourceSplitSerializer), so the
        // types Debezium put in the source offset have to be restored here before handing the map
        // back to Debezium's loader. Only the keys the loader actually reads as numbers/booleans
        // are converted; anything else - including keys added by future Debezium versions - is
        // passed through as the string it is. Coercing every key was the cause of
        // "NumberFormatException: For input string: \"INSERT\"" once Debezium 3.x started writing
        // the non-numeric `messageType` key into every streaming offset.
        Map<String, Object> offsetMap = new HashMap<>(offsetStrMap.size());
        for (Map.Entry<String, String> entry : offsetStrMap.entrySet()) {
            if (entry.getValue() != null) {
                offsetMap.put(
                        entry.getKey(), deserializeOffsetValue(entry.getKey(), entry.getValue()));
            }
        }

        try {
            return loader.load(offsetMap);
        } catch (ClassCastException | NumberFormatException e) {
            // A type mismatch here means Debezium changed how it reads an offset key and the sets
            // above are out of date. Fail with the offset in hand instead of a bare cast error.
            throw new FlinkRuntimeException(
                    "Failed to restore the Postgres offset "
                            + offsetMap
                            + ". A Debezium offset key is being read as a type that "
                            + PostgresOffsetUtils.class.getName()
                            + " does not convert to; its LONG_VALUED_KEYS / BOOLEAN_VALUED_KEYS "
                            + "sets need updating for this Debezium version.",
                    e);
        }
    }

    private static Object deserializeOffsetValue(String key, String value) {
        if (LONG_VALUED_KEYS.contains(key) || key.startsWith(TRANSACTION_TABLE_COUNT_PREFIX)) {
            try {
                return Long.parseLong(value);
            } catch (NumberFormatException e) {
                throw new FlinkRuntimeException(
                        String.format(
                                "Postgres offset key '%s' is expected to hold a number but was '%s'.",
                                key, value),
                        e);
            }
        }
        if (BOOLEAN_VALUED_KEYS.contains(key)) {
            return Boolean.parseBoolean(value);
        }
        return value;
    }
}
