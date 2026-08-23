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

package org.apache.flink.cdc.debezium.internal;

import org.apache.flink.cdc.debezium.DebeziumSourceFunction;

import io.debezium.embedded.EmbeddedEngineConfig;
import org.apache.kafka.common.utils.ThreadUtils;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.json.JsonConverter;
import org.apache.kafka.connect.json.JsonConverterConfig;
import org.apache.kafka.connect.runtime.WorkerConfig;
import org.apache.kafka.connect.storage.Converter;
import org.apache.kafka.connect.storage.OffsetBackingStore;
import org.apache.kafka.connect.storage.OffsetStorageWriter;
import org.apache.kafka.connect.util.Callback;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * A implementation of {@link OffsetBackingStore} backed on Flink's state mechanism.
 *
 * <p>Under Debezium 1.9 the raw position and offset data was handed over as a JSON string in a
 * custom {@link WorkerConfig} property. This connector instead hands it over through {@link
 * #registerOffsetState(String, String)}, keyed by the engine name, because the engine name is a
 * declared engine field on every Debezium engine and therefore the one value both sides can agree
 * on without depending on which engine implementation is in use.
 *
 * <p>This mechanism was introduced on the assumption that {@code AsyncEmbeddedEngine} builds its
 * worker config from declared fields only and so drops a custom property. On Debezium 2.7.4 that
 * assumption does not hold, and the measurements are recorded here so nobody re-derives them: both
 * engines build the config through {@code Configuration#asMap(Field$Set)}, whose bytecode is
 * identical at 1.9.8.Final and 2.7.4.Final and which copies every entry of {@code keys()} before
 * filling in defaults for the fields in the set — it does not drop unknown keys; and {@code
 * DebeziumEngine.create(...)} on 2.7.4 hard-codes {@code
 * io.debezium.embedded.ConvertingEngineBuilderFactory}, i.e. the classic {@code EmbeddedEngine}, so
 * the async engine is not even the default. A custom property would most likely still arrive. The
 * engine-name handoff is kept anyway: it is engine-agnostic, it is what the passing tests exercise,
 * and the property path has not been exercised end to end on this target.
 *
 * <p>{@link DebeziumSourceFunction} makes that key unique per engine <em>instance</em> (see {@code
 * DebeziumSourceFunction#run}), not per job, so that two engines alive in the same TaskManager JVM
 * — a restore overlapping a lingering previous attempt, or two jobs restored from one savepoint —
 * cannot consume each other's entry. Every run registers exactly one entry, including a clean
 * start, so that a missing entry is a bug and can be reported as one rather than being
 * indistinguishable from "no offset to restore" (which Debezium would answer with a full
 * re-snapshot).
 *
 * @see DebeziumSourceFunction
 */
public class FlinkOffsetBackingStore implements OffsetBackingStore {
    private static final Logger LOG = LoggerFactory.getLogger(FlinkOffsetBackingStore.class);

    public static final int FLUSH_TIMEOUT_SECONDS = 10;

    /** Registered for an engine that starts from a clean state, i.e. with nothing to restore. */
    private static final String NO_RESTORED_STATE = "";

    /**
     * The offset state each live engine should start from, keyed by engine name. Written by {@link
     * DebeziumSourceFunction} before the engine starts, consumed once by {@link
     * #configure(WorkerConfig)}, and removed again by {@link
     * DebeziumSourceFunction#cancel()}/{@code close()} for engines that never got that far.
     */
    private static final Map<String, String> RESTORED_OFFSET_STATES = new ConcurrentHashMap<>();

    /**
     * Registers the serialized offset state the named engine must start from. Every engine must
     * register, passing {@code null} when there is nothing to restore.
     *
     * @param engineName the value of the engine's {@code name} property, unique per engine instance
     * @param stateJson the serialized {@link DebeziumOffset}, or {@code null} for a clean start
     */
    public static void registerOffsetState(String engineName, @Nullable String stateJson) {
        RESTORED_OFFSET_STATES.put(engineName, stateJson == null ? NO_RESTORED_STATE : stateJson);
    }

    /**
     * Drops the entry for an engine that will never be configured, e.g. one cancelled between
     * registration and start. Mirrors {@code DatabaseHistoryUtil#removeHistory}.
     */
    public static void unregisterOffsetState(String engineName) {
        if (engineName != null) {
            RESTORED_OFFSET_STATES.remove(engineName);
        }
    }

    protected Map<ByteBuffer, ByteBuffer> data = new HashMap<>();
    protected ExecutorService executor;

    @SuppressWarnings("unchecked")
    @Override
    public void configure(WorkerConfig config) {
        // eagerly initialize the executor, because OffsetStorageWriter will use it later
        start();

        Map<String, ?> conf = config.originals();
        String engineName = (String) conf.get(EmbeddedEngineConfig.ENGINE_NAME.name());
        String stateJson = RESTORED_OFFSET_STATES.remove(engineName);
        if (stateJson == null) {
            // Not "nothing to restore" -- DebeziumSourceFunction registers an entry for every
            // engine it starts, clean ones included. Falling through silently here would leave the
            // store empty, which Debezium reads as "no offset exists" and answers with a full
            // re-snapshot, duplicating every row that was already emitted.
            throw new IllegalStateException(
                    "No offset state was registered for Debezium engine '"
                            + engineName
                            + "'. This is a Flink CDC bug: the engine name used to hand the "
                            + "restored offset over to the offset store no longer matches the one "
                            + "the engine was started with.");
        }
        if (NO_RESTORED_STATE.equals(stateJson)) {
            // a normal startup from clean state, no need to initialize the offset
            return;
        }

        DebeziumOffsetSerializer serializer = new DebeziumOffsetSerializer();
        DebeziumOffset debeziumOffset;
        try {
            debeziumOffset = serializer.deserialize(stateJson.getBytes(StandardCharsets.UTF_8));
        } catch (IOException e) {
            LOG.error("Can't deserialize debezium offset state from JSON: " + stateJson, e);
            throw new RuntimeException(e);
        }

        // Must match AsyncEmbeddedEngine's offset converters exactly (schemas disabled for both
        // key and value), otherwise the serialized partition keys written here will not match the
        // keys the engine's OffsetStorageReader looks up.
        Converter keyConverter = new JsonConverter();
        Converter valueConverter = new JsonConverter();
        Map<String, Object> converterConfig =
                Collections.singletonMap(JsonConverterConfig.SCHEMAS_ENABLE_CONFIG, "false");
        keyConverter.configure(converterConfig, true);
        valueConverter.configure(converterConfig, false);
        OffsetStorageWriter offsetWriter =
                new OffsetStorageWriter(
                        this,
                        // must use engineName as namespace to align with Debezium Engine
                        // implementation
                        engineName,
                        keyConverter,
                        valueConverter);

        offsetWriter.offset(
                (Map<String, Object>) debeziumOffset.sourcePartition,
                (Map<String, Object>) debeziumOffset.sourceOffset);

        // flush immediately
        if (!offsetWriter.beginFlush()) {
            // if nothing is needed to be flushed, there must be something wrong with the
            // initialization
            LOG.warn(
                    "Initialize FlinkOffsetBackingStore from empty offset state, this shouldn't happen.");
            return;
        }

        // trigger flushing
        Future<Void> flushFuture =
                offsetWriter.doFlush(
                        (error, result) -> {
                            if (error != null) {
                                LOG.error("Failed to flush initial offset.", error);
                            } else {
                                LOG.debug("Successfully flush initial offset.");
                            }
                        });

        // wait until flushing finished
        try {
            flushFuture.get(FLUSH_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            LOG.info(
                    "Flush offsets successfully, partition: {}, offsets: {}",
                    debeziumOffset.sourcePartition,
                    debeziumOffset.sourceOffset);
        } catch (InterruptedException e) {
            LOG.warn("Flush offsets interrupted, cancelling.", e);
            offsetWriter.cancelFlush();
        } catch (ExecutionException e) {
            LOG.error("Flush offsets threw an unexpected exception.", e);
            offsetWriter.cancelFlush();
        } catch (TimeoutException e) {
            LOG.error("Timed out waiting to flush offsets to storage.", e);
            offsetWriter.cancelFlush();
        }
    }

    @Override
    public void start() {
        if (executor == null) {
            executor =
                    Executors.newFixedThreadPool(
                            1,
                            ThreadUtils.createThreadFactory(
                                    this.getClass().getSimpleName() + "-%d", false));
        }
    }

    @Override
    public void stop() {
        if (executor != null) {
            executor.shutdown();
            // Best effort wait for any get() and set() tasks (and caller's callbacks) to complete.
            try {
                executor.awaitTermination(30, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            if (!executor.shutdownNow().isEmpty()) {
                throw new ConnectException(
                        "Failed to stop FlinkOffsetBackingStore. Exiting without cleanly "
                                + "shutting down pending tasks and/or callbacks.");
            }
            executor = null;
        }
    }

    // Used by the Connect REST layer to enumerate the partitions of a connector. Kafka Connect
    // declares it abstract on OffsetBackingStore from 3.7.0 (javap: absent at 3.2.0 and 3.4.0,
    // present at 3.7.0 and 4.3.0), and Debezium 2.7.4 resolves Kafka Connect 3.7.0, so the
    // override is required on this target and is not Kafka-4 fallout. The embedded engine does
    // not rely on it, so an empty set is sufficient.
    @Override
    public Set<Map<String, Object>> connectorPartitions(String connectorName) {
        return Collections.emptySet();
    }

    @Override
    public Future<Map<ByteBuffer, ByteBuffer>> get(final Collection<ByteBuffer> keys) {
        return executor.submit(
                () -> {
                    Map<ByteBuffer, ByteBuffer> result = new HashMap<>();
                    for (ByteBuffer key : keys) {
                        result.put(key, data.get(key));
                    }
                    return result;
                });
    }

    @Override
    public Future<Void> set(
            final Map<ByteBuffer, ByteBuffer> values, final Callback<Void> callback) {
        return executor.submit(
                () -> {
                    data.putAll(values);
                    if (callback != null) {
                        callback.onCompletion(null, null);
                    }
                    return null;
                });
    }
}
