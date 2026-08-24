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

package org.apache.flink.cdc.connectors.mysql.debezium;

import com.github.shyiko.mysql.binlog.BinaryLogClient;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A {@link BinaryLogClient} that refuses to switch itself into GTID mode for an empty GTID set.
 *
 * <p>When the server has {@code gtid_mode=ON} but the restored offset carries no GTID set, {@code
 * BinlogStreamingChangeEventSource#execute} sets the binlog filename and position on the client and
 * then calls {@code client.setGtidSet("")}. In {@code
 * com.zendesk:mysql-binlog-connector-java:0.29.2} - the client Debezium 2.7 pins - that call:
 *
 * <ul>
 *   <li>sets {@code gtidEnabled = true}, and there is no way back: {@code gtidEnabled} is private
 *       and is assigned in exactly two places, the constructor and this setter (verified by javap:
 *       two {@code putfield gtidEnabled} sites);
 *   <li>and, <em>because the argument is the empty string specifically</em>, skips assigning {@code
 *       gtidSet}, leaving it {@code null}.
 * </ul>
 *
 * <p>{@code connect()} then dumps with {@code COM_BINLOG_DUMP_GTID} and a null GTID set. Debezium
 * 1.9.8 had no such call: with GTID mode on but nothing to recover from, it set the binlog file and
 * position and left the client's GTID state alone. Refusing the empty set restores exactly that
 * behaviour, for every startup mode that begins at an explicit file and position - from a
 * timestamp, from a binlog file and position, from the earliest offset, and every snapshot
 * backfill.
 *
 * <p>The Debezium 3.x line grew a {@code shouldRecoverUsingGtid()} hook that this connector used to
 * override for the same purpose. That hook does not exist at 2.7 - the branch is taken
 * unconditionally whenever the filtered GTID set comes back null - so the guard moves into the
 * client, which is where the state actually latches. Doing it here is also version-independent: it
 * needs no knowledge of which branch Debezium took.
 *
 * <p>Clearing GTID state that an <em>earlier</em> split installed on the same reused client is a
 * different problem, and is handled by {@code
 * StatefulTaskContext#replaceBinaryLogClientIfGtidModeLatched}.
 */
public class GtidSafeBinaryLogClient extends BinaryLogClient {

    private static final Logger LOG = LoggerFactory.getLogger(GtidSafeBinaryLogClient.class);

    public GtidSafeBinaryLogClient(String hostname, int port, String username, String password) {
        super(hostname, port, username, password);
    }

    @Override
    public void setGtidSet(String gtidSet) {
        if (gtidSet == null || gtidSet.trim().isEmpty()) {
            LOG.debug(
                    "Ignoring a request to register this binlog client with an empty GTID set; "
                            + "streaming continues from the binlog file and position instead.");
            return;
        }
        super.setGtidSet(gtidSet);
    }
}
