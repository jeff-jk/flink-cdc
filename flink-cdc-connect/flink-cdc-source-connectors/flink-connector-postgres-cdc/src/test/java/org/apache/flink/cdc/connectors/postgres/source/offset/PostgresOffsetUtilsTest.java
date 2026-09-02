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

import io.debezium.config.Configuration;
import io.debezium.connector.postgresql.PostgresConnectorConfig;
import io.debezium.connector.postgresql.PostgresOffsetContext;
import io.debezium.connector.postgresql.SourceInfo;
import io.debezium.connector.postgresql.connection.Lsn;
import io.debezium.pipeline.txmetadata.TransactionContext;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

/**
 * Tests for {@link PostgresOffsetUtils}.
 *
 * <p>These tests are deliberately container-free and named {@code *Test} so that they run in the
 * default surefire execution. The stream-split restore path they cover used to be exercised only by
 * {@code *ITCase} classes, which run in the {@code integration-test} phase.
 */
class PostgresOffsetUtilsTest {

    private static final PostgresConnectorConfig CONNECTOR_CONFIG =
            new PostgresConnectorConfig(
                    Configuration.create()
                            .with("topic.prefix", "postgres_cdc_source")
                            .with("database.hostname", "localhost")
                            .with("database.port", 5432)
                            .with("database.user", "postgres")
                            .with("database.password", "postgres")
                            .with("database.dbname", "postgres")
                            .with("slot.name", "flink")
                            .with("plugin.name", "pgoutput")
                            .build());

    /**
     * The offset a Debezium 3.x Postgres connector emits for a streaming change event, as produced
     * by Debezium itself rather than hand-written, so this test keeps tracking Debezium's shape.
     *
     * <p>Debezium 3.x added {@code messageType}, whose value is a {@code String} such as {@code
     * INSERT}; Debezium 1.9's streaming offset was entirely numeric.
     */
    private static Map<String, Object> debeziumStreamingOffset() {
        Map<String, Object> seed = new HashMap<>();
        seed.put(SourceInfo.LSN_KEY, 23456999L);
        seed.put(PostgresOffsetContext.LAST_COMPLETELY_PROCESSED_LSN_KEY, 23456990L);
        seed.put(PostgresOffsetContext.LAST_COMMIT_LSN_KEY, 23456700L);
        seed.put(SourceInfo.TXID_KEY, 556L);
        seed.put(SourceInfo.TIMESTAMP_USEC_KEY, 1786999806107023L);
        seed.put(SourceInfo.MSG_TYPE_KEY, "INSERT");
        return offsetMapOf(new PostgresOffsetContext.Loader(CONNECTOR_CONFIG).load(seed));
    }

    /** The offset Debezium emits while an initial snapshot is still in progress. */
    private static Map<String, Object> debeziumSnapshotOffset() {
        Map<String, Object> seed = new HashMap<>();
        seed.put(SourceInfo.LSN_KEY, 23456999L);
        seed.put(SourceInfo.TXID_KEY, 556L);
        seed.put(SourceInfo.TIMESTAMP_USEC_KEY, 1786999806107023L);
        seed.put("snapshot", "INITIAL");
        seed.put("snapshot_completed", false);
        seed.put(SourceInfo.LAST_SNAPSHOT_RECORD_KEY, false);
        return offsetMapOf(new PostgresOffsetContext.Loader(CONNECTOR_CONFIG).load(seed));
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> offsetMapOf(PostgresOffsetContext offsetContext) {
        return (Map<String, Object>) offsetContext.getOffset();
    }

    /**
     * Reproduces what {@code IncrementalSourceRecordEmitter#getOffsetPosition} does on every
     * emitted record: stringify the whole Debezium source offset and store it in the stream split's
     * state. This is byte-for-byte what ends up in a checkpoint or savepoint.
     */
    private static PostgresOffset asSavepointedSplitOffset(Map<String, ?> debeziumSourceOffset) {
        return PostgresOffset.of(debeziumSourceOffset);
    }

    /**
     * A stream split whose starting offset came from a real Debezium 3.x streaming record must be
     * restorable. Before FLINK-CDC's fix this threw {@code NumberFormatException: For input string:
     * "INSERT"}, which meant a Postgres pipeline could not recover from its own checkpoints once it
     * had emitted a single change event.
     */
    @Test
    void testRestoreStreamingOffsetWithNonNumericMessageType() {
        Map<String, Object> dbzOffset = debeziumStreamingOffset();
        Assertions.assertThat(dbzOffset).containsEntry(SourceInfo.MSG_TYPE_KEY, "INSERT");

        PostgresOffsetContext restored =
                PostgresOffsetUtils.getPostgresOffsetContext(
                        new PostgresOffsetContext.Loader(CONNECTOR_CONFIG),
                        asSavepointedSplitOffset(dbzOffset));

        Assertions.assertThat(offsetMapOf(restored))
                .containsEntry(SourceInfo.LSN_KEY, 23456999L)
                .containsEntry(PostgresOffsetContext.LAST_COMPLETELY_PROCESSED_LSN_KEY, 23456990L)
                .containsEntry(PostgresOffsetContext.LAST_COMMIT_LSN_KEY, 23456700L)
                .containsEntry(SourceInfo.TXID_KEY, 556L)
                .containsEntry(SourceInfo.TIMESTAMP_USEC_KEY, 1786999806107023L)
                .containsEntry(SourceInfo.MSG_TYPE_KEY, "INSERT");
        Assertions.assertThat(restored.lastCompletelyProcessedLsn())
                .isEqualTo(Lsn.valueOf(23456990L));
        Assertions.assertThat(restored.lastCommitLsn()).isEqualTo(Lsn.valueOf(23456700L));
    }

    /** An offset captured mid-snapshot carries boolean-valued keys; those must survive too. */
    @Test
    void testRestoreSnapshotOffsetWithBooleanValues() {
        Map<String, Object> dbzOffset = debeziumSnapshotOffset();
        Assertions.assertThat(dbzOffset)
                .containsEntry("snapshot_completed", false)
                .containsEntry(SourceInfo.LAST_SNAPSHOT_RECORD_KEY, false);

        PostgresOffsetContext restored =
                PostgresOffsetUtils.getPostgresOffsetContext(
                        new PostgresOffsetContext.Loader(CONNECTOR_CONFIG),
                        asSavepointedSplitOffset(dbzOffset));

        Assertions.assertThat(offsetMapOf(restored))
                .containsEntry("snapshot", "INITIAL")
                .containsEntry("snapshot_completed", false)
                .containsEntry(SourceInfo.LAST_SNAPSHOT_RECORD_KEY, false)
                .containsEntry(SourceInfo.LSN_KEY, 23456999L);
        Assertions.assertThat(restored.isInitialSnapshotRunning()).isTrue();
    }

    /** A pre-Debezium-3.x (all numeric) split offset must keep restoring. */
    @Test
    void testRestoreLegacyAllNumericOffset() {
        Map<String, String> legacy = new HashMap<>();
        legacy.put(SourceInfo.LSN_KEY, "23456789");
        legacy.put(PostgresOffsetContext.LAST_COMPLETELY_PROCESSED_LSN_KEY, "23456780");
        legacy.put(PostgresOffsetContext.LAST_COMMIT_LSN_KEY, "23456700");
        legacy.put(SourceInfo.TXID_KEY, "555");
        legacy.put(SourceInfo.TIMESTAMP_USEC_KEY, "1786999806107000");

        PostgresOffsetContext restored =
                PostgresOffsetUtils.getPostgresOffsetContext(
                        new PostgresOffsetContext.Loader(CONNECTOR_CONFIG),
                        new PostgresOffsetFactory().newOffset(legacy));

        Assertions.assertThat(offsetMapOf(restored))
                .containsEntry(SourceInfo.LSN_KEY, 23456789L)
                .containsEntry(SourceInfo.TXID_KEY, 555L);
    }

    /**
     * Keys this class does not know about must be passed through as the strings they are rather
     * than coerced. That is the property which keeps the restore path working the next time
     * Debezium adds a non-numeric offset key, as 3.x did with {@code messageType}.
     */
    @Test
    void testUnknownKeysArePassedThroughAsStrings() {
        Map<String, String> offset = new HashMap<>();
        offset.put(SourceInfo.LSN_KEY, "23456789");
        offset.put("some_future_debezium_key", "SOME_ENUM_VALUE");
        // transaction_id is numeric-looking in Postgres but Debezium's TransactionContext casts it
        // to String, so a "parse anything numeric-looking as a long" strategy would break here.
        offset.put(TransactionContext.OFFSET_TRANSACTION_ID, "556");

        PostgresOffsetContext restored =
                PostgresOffsetUtils.getPostgresOffsetContext(
                        new PostgresOffsetContext.Loader(CONNECTOR_CONFIG),
                        new PostgresOffsetFactory().newOffset(offset));

        Assertions.assertThat(restored.getTransactionContext().getTransactionId()).isEqualTo("556");
        Assertions.assertThat(offsetMapOf(restored)).containsEntry(SourceInfo.LSN_KEY, 23456789L);
        // Debezium rebuilds the offset map from its own typed fields, so a key it does not know is
        // simply not echoed back - which is why passing it through untouched is the only workable
        // policy here.
        Assertions.assertThat(offsetMapOf(restored)).doesNotContainKey("some_future_debezium_key");
    }
}
