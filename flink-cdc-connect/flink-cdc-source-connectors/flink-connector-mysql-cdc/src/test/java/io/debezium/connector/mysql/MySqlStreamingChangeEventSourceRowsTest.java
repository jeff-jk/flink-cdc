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

package io.debezium.connector.mysql;

import com.github.shyiko.mysql.binlog.event.DeleteRowsEventData;
import com.github.shyiko.mysql.binlog.event.Event;
import com.github.shyiko.mysql.binlog.event.EventHeaderV4;
import com.github.shyiko.mysql.binlog.event.EventType;
import com.github.shyiko.mysql.binlog.event.UpdateRowsEventData;
import com.github.shyiko.mysql.binlog.event.WriteRowsEventData;
import com.github.shyiko.mysql.binlog.event.deserialization.EventDeserializer;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.LinkedList;
import java.util.List;
import java.util.RandomAccess;

/**
 * Guards FLINK-38846: {@code BinlogStreamingChangeEventSource#handleChange} walks the row list by
 * index, while mysql-binlog-connector-java's WRITE_ROWS and DELETE_ROWS deserializers hand it a
 * {@link LinkedList}, giving O(n^2) traversal per row event.
 */
class MySqlStreamingChangeEventSourceRowsTest {

    private static List<Serializable[]> linkedRows(int n) {
        List<Serializable[]> rows = new LinkedList<>();
        for (int i = 0; i < n; i++) {
            rows.add(new Serializable[] {i});
        }
        return rows;
    }

    private static Event event(EventType type, Object data) {
        EventHeaderV4 header = new EventHeaderV4();
        header.setEventType(type);
        return new Event(header, (com.github.shyiko.mysql.binlog.event.EventData) data);
    }

    @Test
    void testWriteRowsAreMadeRandomAccess() {
        WriteRowsEventData data = new WriteRowsEventData();
        data.setRows(linkedRows(5));
        Assertions.assertThat(data.getRows()).isNotInstanceOf(RandomAccess.class);

        MySqlStreamingChangeEventSource.ensureRandomAccessRows(
                event(EventType.EXT_WRITE_ROWS, data));

        Assertions.assertThat(data.getRows()).isInstanceOf(RandomAccess.class).hasSize(5);
        Assertions.assertThat(data.getRows().get(4)[0]).isEqualTo(4);
    }

    @Test
    void testDeleteRowsAreMadeRandomAccess() {
        DeleteRowsEventData data = new DeleteRowsEventData();
        data.setRows(linkedRows(3));

        MySqlStreamingChangeEventSource.ensureRandomAccessRows(event(EventType.DELETE_ROWS, data));

        Assertions.assertThat(data.getRows()).isInstanceOf(RandomAccess.class).hasSize(3);
    }

    /** The event data may arrive wrapped by Debezium's own deserializer. */
    @Test
    void testWrappedEventDataIsUnwrapped() {
        WriteRowsEventData data = new WriteRowsEventData();
        data.setRows(linkedRows(4));

        MySqlStreamingChangeEventSource.ensureRandomAccessRows(
                event(EventType.WRITE_ROWS, new EventDeserializer.EventDataWrapper(data, data)));

        Assertions.assertThat(data.getRows()).isInstanceOf(RandomAccess.class);
    }

    /** An already-random-access list must not be copied a second time. */
    @Test
    void testArrayListIsLeftAlone() {
        WriteRowsEventData data = new WriteRowsEventData();
        List<Serializable[]> rows = new ArrayList<>(linkedRows(2));
        data.setRows(rows);

        MySqlStreamingChangeEventSource.ensureRandomAccessRows(
                event(EventType.EXT_WRITE_ROWS, data));

        Assertions.assertThat(data.getRows()).isSameAs(rows);
    }

    /** UPDATE already builds an ArrayList upstream, and must be passed through untouched. */
    @Test
    void testUpdateAndUnrelatedEventsAreUntouched() {
        UpdateRowsEventData update = new UpdateRowsEventData();
        Assertions.assertThatCode(
                        () ->
                                MySqlStreamingChangeEventSource.ensureRandomAccessRows(
                                        event(EventType.EXT_UPDATE_ROWS, update)))
                .doesNotThrowAnyException();
        Assertions.assertThatCode(
                        () ->
                                MySqlStreamingChangeEventSource.ensureRandomAccessRows(
                                        event(EventType.HEARTBEAT, null)))
                .doesNotThrowAnyException();
        Assertions.assertThatCode(
                        () -> MySqlStreamingChangeEventSource.ensureRandomAccessRows(null))
                .doesNotThrowAnyException();
    }
}
