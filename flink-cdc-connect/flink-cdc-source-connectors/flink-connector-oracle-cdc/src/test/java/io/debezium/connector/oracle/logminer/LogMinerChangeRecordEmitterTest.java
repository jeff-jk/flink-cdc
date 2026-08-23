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

package io.debezium.connector.oracle.logminer;

import io.debezium.config.Configuration;
import io.debezium.connector.oracle.OracleConnectorConfig;
import io.debezium.connector.oracle.OracleOffsetContext;
import io.debezium.connector.oracle.OraclePartition;
import io.debezium.connector.oracle.Scn;
import io.debezium.data.Envelope.Operation;
import io.debezium.pipeline.spi.OffsetContext;
import io.debezium.pipeline.txmetadata.TransactionContext;
import io.debezium.util.Clock;
import org.apache.kafka.connect.header.ConnectHeaders;
import org.junit.jupiter.api.Test;

import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests the ROWID Connect header contract of {@link LogMinerChangeRecordEmitter}.
 *
 * <p>The Flink CDC Oracle incremental source uses ROWID as the default chunk key column, and {@code
 * OracleSourceFetchTaskContext#isRecordBetween} reads the ROWID back off the record's Connect
 * headers to decide whether a streamed record falls inside the snapshot split being backfilled.
 * Attaching that header is the only reason this class is shadowed, and nothing else in the repo
 * covered it: the port changed where the ROWID comes from (constructor argument in 1.9.8, offset
 * context in 3.6.1) with no test watching.
 *
 * <p>The consumer half is covered by {@code OracleSourceFetchTaskContextTest}. Only the Oracle
 * {@code *ITCase} classes exercise the two together, and they need an Oracle container.
 */
class LogMinerChangeRecordEmitterTest {

    private static final String SERVER_NAME = "oracle_logminer";

    @Test
    void testRowIdIsEmittedAsAConnectHeader() {
        OracleOffsetContext offset = offsetContext();
        offset.setRowId("AAAzxTAAAAAAACHAAA");

        Optional<ConnectHeaders> headers = emitterFor(offset).getEmitConnectHeaders();

        assertThat(headers).isPresent();
        assertThat(headers.get())
                .singleElement()
                .satisfies(
                        header -> {
                            assertThat(header.key())
                                    .isEqualTo(LogMinerChangeRecordEmitter.ROWID_HEADER);
                            assertThat(header.value()).isEqualTo("AAAzxTAAAAAAACHAAA");
                        });
    }

    @Test
    void testHeaderNameMatchesTheDefaultChunkKeyColumnName() {
        // ChunkUtils.getChunkKeyColumn() names the synthetic default chunk key column
        // ROWID.class.getSimpleName(), and OracleSourceFetchTaskContext#isRecordBetween switches on
        // that name before looking the header up. The two must stay the same string.
        assertThat(LogMinerChangeRecordEmitter.ROWID_HEADER)
                .isEqualTo(oracle.sql.ROWID.class.getSimpleName());
    }

    @Test
    void testNoHeaderIsEmittedWhenTheOffsetCarriesNoRowId() {
        // Documented contract: absent rather than fatal. The ROWID is only consumed while
        // backfilling a ROWID-keyed snapshot split, so a job with a configured chunk key column
        // must not be failed over it. OracleSourceFetchTaskContext#extractRowId raises the
        // actionable error on the one path that needs the value.
        assertThat(emitterFor(offsetContext()).getEmitConnectHeaders()).isEmpty();
    }

    @Test
    void testNoHeaderIsEmittedForANonOracleOffsetContext() {
        assertThat(emitterFor(new NonOracleOffsetContext()).getEmitConnectHeaders()).isEmpty();
    }

    private static LogMinerChangeRecordEmitter emitterFor(OffsetContext offset) {
        return new LogMinerChangeRecordEmitter(
                connectorConfig(),
                new OraclePartition(SERVER_NAME, "ORCLPDB1"),
                offset,
                Operation.UPDATE,
                new Object[] {"old"},
                new Object[] {"new"},
                null,
                null,
                Clock.system());
    }

    private static OracleConnectorConfig connectorConfig() {
        return new OracleConnectorConfig(
                Configuration.create()
                        .with("topic.prefix", SERVER_NAME)
                        .with("database.hostname", "localhost")
                        .with("database.port", 1521)
                        .with("database.user", "dbzuser")
                        .with("database.password", "dbz")
                        .with("database.dbname", "ORCLCDB")
                        .build());
    }

    private static OracleOffsetContext offsetContext() {
        return OracleOffsetContext.create()
                .logicalName(connectorConfig())
                .scn(Scn.valueOf(1000L))
                .transactionContext(new TransactionContext())
                .build();
    }

    /** Anything that is not an {@link OracleOffsetContext} cannot supply a ROWID. */
    private static class NonOracleOffsetContext implements OffsetContext {

        @Override
        public java.util.Map<String, ?> getOffset() {
            return java.util.Collections.emptyMap();
        }

        @Override
        public org.apache.kafka.connect.data.Schema getSourceInfoSchema() {
            return null;
        }

        @Override
        public org.apache.kafka.connect.data.Struct getSourceInfo() {
            return null;
        }

        @Override
        public boolean isInitialSnapshotRunning() {
            return false;
        }

        @Override
        public void markSnapshotRecord(io.debezium.connector.SnapshotRecord record) {}

        @Override
        public void preSnapshotStart(boolean onDemand) {}

        @Override
        public void preSnapshotCompletion() {}

        @Override
        public void postSnapshotCompletion() {}

        @Override
        public void event(
                io.debezium.spi.schema.DataCollectionId collectionId,
                java.time.Instant timestamp) {}

        @Override
        public TransactionContext getTransactionContext() {
            return new TransactionContext();
        }
    }
}
