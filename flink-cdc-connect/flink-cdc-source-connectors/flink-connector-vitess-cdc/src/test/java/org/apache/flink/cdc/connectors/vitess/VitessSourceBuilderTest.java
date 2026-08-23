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

package org.apache.flink.cdc.connectors.vitess;

import org.apache.flink.cdc.debezium.JsonDebeziumDeserializationSchema;

import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;

/**
 * Container-free tests for {@link VitessSource.Builder}, covering the Debezium properties the
 * builder generates.
 */
class VitessSourceBuilderTest {

    /**
     * The builder must not generate a Debezium option that Debezium 2.x removed.
     *
     * <p>{@code VitessSource} used to set {@code database.server.name}, which Debezium 2.x replaced
     * with {@code topic.prefix}. Because Debezium's {@code Configuration} ignores unknown keys,
     * that left the connector with no logical name at all — and once {@code DebeziumSourceFunction}
     * started rejecting removed keys, it made every Vitess source fail to build. This test is the
     * cheap guard for both directions.
     */
    @Test
    void testBuildDoesNotUseRemovedDebeziumOptions() {
        Assertions.assertThatCode(
                        () ->
                                VitessSource.<String>builder()
                                        .hostname("localhost")
                                        .port(15991)
                                        .keyspace("test")
                                        .gtid("current")
                                        .deserializer(new JsonDebeziumDeserializationSchema())
                                        .build())
                .doesNotThrowAnyException();
    }
}
