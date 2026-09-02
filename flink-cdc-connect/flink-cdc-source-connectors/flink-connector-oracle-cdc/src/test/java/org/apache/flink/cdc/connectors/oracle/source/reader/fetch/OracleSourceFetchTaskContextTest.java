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

package org.apache.flink.cdc.connectors.oracle.source.reader.fetch;

import org.apache.flink.util.FlinkRuntimeException;

import io.debezium.connector.oracle.logminer.LogMinerChangeRecordEmitter;
import io.debezium.relational.RelationalChangeRecordEmitter;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.header.ConnectHeaders;
import org.apache.kafka.connect.source.SourceRecord;
import org.junit.jupiter.api.Test;

import java.util.Collections;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests {@link OracleSourceFetchTaskContext#extractRowId(SourceRecord)}, the consumer half of the
 * ROWID Connect-header contract that {@link LogMinerChangeRecordEmitter} produces.
 */
class OracleSourceFetchTaskContextTest {

    private static final Schema VALUE_SCHEMA = SchemaBuilder.string().build();

    @Test
    void testRowIdIsReadFromTheHeader() {
        ConnectHeaders headers = new ConnectHeaders();
        headers.addString(LogMinerChangeRecordEmitter.ROWID_HEADER, "AAAzxTAAAAAAACHAAA");

        assertThat(OracleSourceFetchTaskContext.extractRowId(recordWith(headers)))
                .isEqualTo("AAAzxTAAAAAAACHAAA");
    }

    @Test
    void testRowIdIsFoundByNameEvenWhenItIsNotTheFirstHeader() {
        // Debezium 3.x is free to add headers of its own. emitUpdateAsPrimaryKeyChangeRecord
        // appends
        // __debezium.newkey / __debezium.oldkey after the ROWID, and extended.headers.enabled adds
        // more, so the previous headers.iterator().next() would read the wrong value as soon as any
        // of them landed first.
        ConnectHeaders headers = new ConnectHeaders();
        headers.addString(RelationalChangeRecordEmitter.PK_UPDATE_NEWKEY_FIELD, "not-a-rowid");
        headers.addString(LogMinerChangeRecordEmitter.ROWID_HEADER, "AAAzxTAAAAAAACHAAB");

        assertThat(OracleSourceFetchTaskContext.extractRowId(recordWith(headers)))
                .isEqualTo("AAAzxTAAAAAAACHAAB");
    }

    @Test
    void testMissingRowIdHeaderFailsWithAnActionableMessage() {
        // Regression guard: this used to be headers.iterator().next(), i.e. a bare
        // NoSuchElementException with no indication of which record or which header was missing.
        SourceRecord record = recordWith(new ConnectHeaders());

        assertThatThrownBy(() -> OracleSourceFetchTaskContext.extractRowId(record))
                .isInstanceOf(FlinkRuntimeException.class)
                .hasMessageContaining(LogMinerChangeRecordEmitter.ROWID_HEADER)
                .hasMessageContaining("snapshot split");
    }

    @Test
    void testHeaderWithADifferentNameIsNotMistakenForTheRowId() {
        ConnectHeaders headers = new ConnectHeaders();
        headers.addString(RelationalChangeRecordEmitter.PK_UPDATE_OLDKEY_FIELD, "not-a-rowid");
        SourceRecord record = recordWith(headers);

        assertThatThrownBy(() -> OracleSourceFetchTaskContext.extractRowId(record))
                .isInstanceOf(FlinkRuntimeException.class);
    }

    private static SourceRecord recordWith(ConnectHeaders headers) {
        return new SourceRecord(
                Collections.singletonMap("server", "oracle_logminer"),
                Collections.singletonMap("scn", "1000"),
                "oracle_logminer.DEBEZIUM.PRODUCTS",
                /* partition= */ null,
                /* keySchema= */ null,
                /* key= */ null,
                VALUE_SCHEMA,
                "payload",
                /* timestamp= */ null,
                headers);
    }
}
