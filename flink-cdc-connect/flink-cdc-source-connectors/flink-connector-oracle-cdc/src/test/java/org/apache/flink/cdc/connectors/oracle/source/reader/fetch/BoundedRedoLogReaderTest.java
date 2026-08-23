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

import org.apache.flink.cdc.connectors.base.source.meta.offset.Offset;
import org.apache.flink.cdc.connectors.base.source.meta.split.SourceSplitBase;
import org.apache.flink.cdc.connectors.base.source.meta.split.StreamSplit;
import org.apache.flink.cdc.connectors.base.source.meta.wartermark.WatermarkKind;
import org.apache.flink.cdc.connectors.oracle.source.meta.offset.RedoLogOffset;

import io.debezium.connector.oracle.OracleConnectorConfig;
import io.debezium.connector.oracle.OraclePartition;
import io.debezium.connector.oracle.Scn;
import io.debezium.connector.oracle.logminer.LogMinerStreamingChangeEventSource;
import io.debezium.connector.oracle.logminer.events.LogMinerEventRow;
import io.debezium.connector.oracle.logminer.processor.AbstractLogMinerEventProcessor;
import io.debezium.pipeline.ErrorHandler;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests the bounded redo-log read that terminates a snapshot split's backfill, and guards the two
 * Debezium 2.7 access modifiers the whole mechanism hangs off.
 *
 * <p>Why this exists: on Debezium 2.7 there is no buffer-agnostic per-row hook on the streaming
 * change event source. The bounded check has to be installed by overriding {@code processRow} on
 * each concrete {@code LogMinerEventProcessor} ({@link EventProcessorFactory}) and substituting
 * those subclasses through {@code createProcessor}, which vanilla 2.7.4 declares {@code private}
 * and the flink shadow of {@link LogMinerStreamingChangeEventSource} widens to {@code protected}.
 * If either modifier regresses — most plausibly by someone dropping the shadow as "unnecessary
 * vanilla" — the module still compiles and a snapshot split's backfill silently never terminates.
 * Only the Oracle {@code *ITCase} classes would catch that, and they need an Oracle container.
 */
class BoundedRedoLogReaderTest {

    private static final OraclePartition PARTITION =
            new OraclePartition("oracle_logminer", "ORCLPDB1");

    // ------------------------------------------------------------------
    // the bounded-read predicate
    // ------------------------------------------------------------------

    @Test
    void testUnboundedSplitNeverStops() throws Exception {
        RecordingDispatcher dispatcher = new RecordingDispatcher();
        StoppableChangeEventSourceContext context = new StoppableChangeEventSourceContext();

        boolean stopped =
                BoundedRedoLogReader.reachEndingOffset(
                        PARTITION,
                        rowAtScn(9_999_999L),
                        splitEndingAt(RedoLogOffset.NO_STOPPING_OFFSET),
                        errorHandler(),
                        dispatcher,
                        context);

        assertThat(stopped).isFalse();
        assertThat(dispatcher.events).isEmpty();
        assertThat(context.isRunning()).isTrue();
    }

    @Test
    void testRowBeforeTheHighWatermarkDoesNotStop() throws Exception {
        RecordingDispatcher dispatcher = new RecordingDispatcher();
        StoppableChangeEventSourceContext context = new StoppableChangeEventSourceContext();

        boolean stopped =
                BoundedRedoLogReader.reachEndingOffset(
                        PARTITION,
                        rowAtScn(999L),
                        splitEndingAt(new RedoLogOffset(1000L)),
                        errorHandler(),
                        dispatcher,
                        context);

        assertThat(stopped).isFalse();
        assertThat(dispatcher.events).isEmpty();
        assertThat(context.isRunning()).isTrue();
    }

    @Test
    void testRowAtTheHighWatermarkStopsAndDispatchesAnEndWatermark() throws Exception {
        RecordingDispatcher dispatcher = new RecordingDispatcher();
        StoppableChangeEventSourceContext context = new StoppableChangeEventSourceContext();

        boolean stopped =
                BoundedRedoLogReader.reachEndingOffset(
                        PARTITION,
                        rowAtScn(1000L),
                        splitEndingAt(new RedoLogOffset(1000L)),
                        errorHandler(),
                        dispatcher,
                        context);

        assertThat(stopped).isTrue();
        assertThat(dispatcher.events).containsExactly(WatermarkKind.END);
        assertThat(context.isRunning()).isFalse();
    }

    @Test
    void testRowAfterTheHighWatermarkStops() throws Exception {
        RecordingDispatcher dispatcher = new RecordingDispatcher();
        StoppableChangeEventSourceContext context = new StoppableChangeEventSourceContext();

        boolean stopped =
                BoundedRedoLogReader.reachEndingOffset(
                        PARTITION,
                        rowAtScn(1001L),
                        splitEndingAt(new RedoLogOffset(1000L)),
                        errorHandler(),
                        dispatcher,
                        context);

        assertThat(stopped).isTrue();
        assertThat(dispatcher.events).containsExactly(WatermarkKind.END);
        assertThat(context.isRunning()).isFalse();
    }

    // ------------------------------------------------------------------
    // the two access modifiers the mechanism depends on
    // ------------------------------------------------------------------

    @Test
    void testCreateProcessorIsOverridableOnTheStreamingSource() throws Exception {
        // Vanilla Debezium 2.7.4 declares this private; the flink shadow widens it so that
        // RedoLogSplitReadTask can substitute the bounded-aware processors. There is no other
        // substitution point: LogMiningBufferType#createProcessor is an abstract enum method.
        Method createProcessor =
                LogMinerStreamingChangeEventSource.class.getDeclaredMethod(
                        "createProcessor",
                        io.debezium.pipeline.source.spi.ChangeEventSource.ChangeEventSourceContext
                                .class,
                        OraclePartition.class,
                        io.debezium.connector.oracle.OracleOffsetContext.class);

        assertThat(Modifier.isPrivate(createProcessor.getModifiers())).isFalse();
        assertThat(Modifier.isFinal(createProcessor.getModifiers())).isFalse();
    }

    @Test
    void testRedoLogSplitReadTaskActuallyOverridesCreateProcessor() throws Exception {
        // Guards the wiring, not just the modifier: if the override were lost the inherited
        // vanilla method would be used and every processor would be unbounded.
        Method override =
                OracleStreamFetchTask.RedoLogSplitReadTask.class.getDeclaredMethod(
                        "createProcessor",
                        io.debezium.pipeline.source.spi.ChangeEventSource.ChangeEventSourceContext
                                .class,
                        OraclePartition.class,
                        io.debezium.connector.oracle.OracleOffsetContext.class);

        assertThat(override.getDeclaringClass())
                .isEqualTo(OracleStreamFetchTask.RedoLogSplitReadTask.class);
        assertThat(LogMinerStreamingChangeEventSource.class)
                .isAssignableFrom(OracleStreamFetchTask.RedoLogSplitReadTask.class);
    }

    @Test
    void testProcessRowIsOverridableOnTheProcessorBaseClass() throws Exception {
        // processRow is the only per-row hook Debezium 2.7 offers. It is protected in vanilla
        // 2.7.4; the three EventProcessorFactory subclasses override it.
        Method processRow =
                AbstractLogMinerEventProcessor.class.getDeclaredMethod(
                        "processRow", OraclePartition.class, LogMinerEventRow.class);

        assertThat(Modifier.isPrivate(processRow.getModifiers())).isFalse();
        assertThat(Modifier.isFinal(processRow.getModifiers())).isFalse();
    }

    @Test
    void testEveryBufferTypeHasABoundedProcessorSubclass() throws Exception {
        // EventProcessorFactory switches on LogMiningBufferType and must produce a bounded
        // subclass for every constant. A new buffer type in a future Debezium would otherwise
        // fall through to the IllegalArgumentException at runtime, unbounded-by-omission.
        for (OracleConnectorConfig.LogMiningBufferType bufferType :
                OracleConnectorConfig.LogMiningBufferType.values()) {
            assertThat(boundedSubclassFor(bufferType))
                    .as("bounded processor subclass for buffer type %s", bufferType)
                    .isNotNull();
        }
    }

    /**
     * Resolves the {@link EventProcessorFactory} subclass declared for a buffer type. The
     * processors themselves cannot be instantiated here — the Infinispan ones open a cache manager
     * in their constructor — so the mapping is checked structurally: every buffer type must have a
     * declared {@code CDC*} subclass whose {@code processRow} is its own.
     */
    private static Class<?> boundedSubclassFor(
            OracleConnectorConfig.LogMiningBufferType bufferType) {
        String expected;
        switch (bufferType) {
            case MEMORY:
                expected = "CDCMemoryLogMinerEventProcessor";
                break;
            case INFINISPAN_EMBEDDED:
                expected = "CDCEmbeddedInfinispanLogMinerEventProcessor";
                break;
            case INFINISPAN_REMOTE:
                expected = "CDCRemoteInfinispanLogMinerEventProcessor";
                break;
            default:
                return null;
        }
        for (Class<?> nested : EventProcessorFactory.class.getDeclaredClasses()) {
            if (nested.getSimpleName().equals(expected)) {
                try {
                    Method processRow =
                            nested.getDeclaredMethod(
                                    "processRow", OraclePartition.class, LogMinerEventRow.class);
                    return processRow.getDeclaringClass();
                } catch (NoSuchMethodException e) {
                    return null;
                }
            }
        }
        return null;
    }

    // ------------------------------------------------------------------
    // helpers
    // ------------------------------------------------------------------

    /**
     * {@link LogMinerEventRow} is only ever built by Debezium from a {@code ResultSet}, so the one
     * field the bounded check reads is set directly.
     */
    private static LogMinerEventRow rowAtScn(long scn) throws Exception {
        LogMinerEventRow row = new LogMinerEventRow();
        Field field = LogMinerEventRow.class.getDeclaredField("scn");
        field.setAccessible(true);
        field.set(row, Scn.valueOf(scn));
        return row;
    }

    private static StreamSplit splitEndingAt(RedoLogOffset endingOffset) {
        return new StreamSplit(
                "stream-split",
                new RedoLogOffset(1L),
                endingOffset,
                Collections.emptyList(),
                Collections.emptyMap(),
                0);
    }

    /**
     * {@link BoundedRedoLogReader#reachEndingOffset} touches the error handler only from the {@code
     * catch (InterruptedException)} branch of the watermark dispatch, which {@link
     * RecordingDispatcher} never enters, so none of these tests needs a real one.
     */
    private static ErrorHandler errorHandler() {
        return null;
    }

    private static class RecordingDispatcher
            implements org.apache.flink.cdc.connectors.base.WatermarkDispatcher {

        private final List<WatermarkKind> events = new ArrayList<>();

        @Override
        public void dispatchWatermarkEvent(
                Map<String, ?> sourcePartition,
                SourceSplitBase sourceSplit,
                Offset watermark,
                WatermarkKind watermarkKind) {
            events.add(watermarkKind);
        }
    }
}
