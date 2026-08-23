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

import io.debezium.embedded.EmbeddedEngineConfig;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.connect.runtime.WorkerConfig;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

/**
 * Tests the offset handoff between {@link org.apache.flink.cdc.debezium.DebeziumSourceFunction} and
 * {@link FlinkOffsetBackingStore}.
 *
 * <p>Debezium 3.x's {@code AsyncEmbeddedEngine} builds the {@link WorkerConfig} from declared
 * engine fields only, so the restored offset travels through a static registry keyed by engine name
 * rather than as a config property. That registry is process-wide, which makes two properties worth
 * pinning: an engine must never consume another engine's entry, and a lost entry must fail loudly
 * instead of looking like "nothing to restore" — which Debezium answers with a full re-snapshot.
 */
class FlinkOffsetBackingStoreTest {

    private static final String STATE_A =
            "{\"sourcePartition\":{\"server\":\"a\"},\"sourceOffset\":{\"lsn\":\"1\"}}";
    private static final String STATE_B =
            "{\"sourcePartition\":{\"server\":\"b\"},\"sourceOffset\":{\"lsn\":\"2\"}}";

    private static WorkerConfig workerConfig(String engineName) {
        Map<String, String> props = new HashMap<>();
        props.put(EmbeddedEngineConfig.ENGINE_NAME.name(), engineName);
        return new WorkerConfig(new ConfigDef(), props);
    }

    private static FlinkOffsetBackingStore configured(String engineName) {
        FlinkOffsetBackingStore store = new FlinkOffsetBackingStore();
        store.configure(workerConfig(engineName));
        return store;
    }

    private static String storedOffsetFor(FlinkOffsetBackingStore store, String server)
            throws Exception {
        ByteBuffer key =
                ByteBuffer.wrap(
                        ("[\"" + server + "\",{\"server\":\"" + server + "\"}]")
                                .getBytes(StandardCharsets.UTF_8));
        Map<ByteBuffer, ByteBuffer> got = store.get(Collections.singletonList(key)).get();
        ByteBuffer value = got.get(key);
        return value == null ? null : new String(value.array(), StandardCharsets.UTF_8);
    }

    @Test
    void testRestoredStateIsHandedOverToTheStore() throws Exception {
        String engineName = "engine-" + System.nanoTime();
        FlinkOffsetBackingStore.registerOffsetState(engineName, STATE_A);

        FlinkOffsetBackingStore store = configured(engineName);
        Assertions.assertThat(storedOffsetFor(store, engineName)).isNull();
        // the offset is keyed by <engineName, sourcePartition>; assert the store is non-empty by
        // reading back the partition the state declares
        ByteBuffer key =
                ByteBuffer.wrap(
                        ("[\"" + engineName + "\",{\"server\":\"a\"}]")
                                .getBytes(StandardCharsets.UTF_8));
        Assertions.assertThat(store.get(Collections.singletonList(key)).get().get(key)).isNotNull();
    }

    @Test
    void testCleanStartIsAcceptedAndLeavesTheStoreEmpty() throws Exception {
        String engineName = "engine-" + System.nanoTime();
        FlinkOffsetBackingStore.registerOffsetState(engineName, null);

        FlinkOffsetBackingStore store = configured(engineName);
        ByteBuffer anyKey = ByteBuffer.wrap("[\"x\",{}]".getBytes(StandardCharsets.UTF_8));
        Assertions.assertThat(store.get(Collections.singletonList(anyKey)).get().get(anyKey))
                .isNull();
    }

    /**
     * The bug this guards: the handoff key used to be the job-stable {@code engineInstanceName},
     * which is persisted in Flink state and restored with the job. Two engines alive in one JVM
     * under that key consumed each other's entry, and the loser silently started with no offset —
     * i.e. re-snapshotted and duplicated every row. The key now carries a per-instance suffix.
     */
    @Test
    void testTwoEnginesDoNotConsumeEachOthersState() throws Exception {
        String base = "job-" + System.nanoTime();
        String engineA = base + "-a";
        String engineB = base + "-b";
        FlinkOffsetBackingStore.registerOffsetState(engineA, STATE_A);
        FlinkOffsetBackingStore.registerOffsetState(engineB, STATE_B);

        FlinkOffsetBackingStore storeA = configured(engineA);
        FlinkOffsetBackingStore storeB = configured(engineB);

        ByteBuffer keyA =
                ByteBuffer.wrap(
                        ("[\"" + engineA + "\",{\"server\":\"a\"}]")
                                .getBytes(StandardCharsets.UTF_8));
        ByteBuffer keyB =
                ByteBuffer.wrap(
                        ("[\"" + engineB + "\",{\"server\":\"b\"}]")
                                .getBytes(StandardCharsets.UTF_8));
        Assertions.assertThat(storeA.get(Collections.singletonList(keyA)).get().get(keyA))
                .isNotNull();
        Assertions.assertThat(storeB.get(Collections.singletonList(keyB)).get().get(keyB))
                .isNotNull();
    }

    /**
     * A missing entry is a bug in the handoff, not a clean start. Returning quietly here is what
     * makes Debezium take a full snapshot over an offset that actually existed, so it must throw.
     */
    @Test
    void testUnregisteredEngineFailsLoudlyInsteadOfReSnapshotting() {
        FlinkOffsetBackingStore store = new FlinkOffsetBackingStore();
        Assertions.assertThatThrownBy(() -> store.configure(workerConfig("never-registered")))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("No offset state was registered")
                .hasMessageContaining("never-registered");
    }

    /** The entry must be droppable for an engine that is cancelled before it is ever configured. */
    @Test
    void testUnregisterDropsTheEntry() {
        String engineName = "engine-" + System.nanoTime();
        FlinkOffsetBackingStore.registerOffsetState(engineName, STATE_A);
        FlinkOffsetBackingStore.unregisterOffsetState(engineName);

        FlinkOffsetBackingStore store = new FlinkOffsetBackingStore();
        Assertions.assertThatThrownBy(() -> store.configure(workerConfig(engineName)))
                .isInstanceOf(IllegalStateException.class);
        // and a null name must not blow up
        Assertions.assertThatCode(() -> FlinkOffsetBackingStore.unregisterOffsetState(null))
                .doesNotThrowAnyException();
    }
}
