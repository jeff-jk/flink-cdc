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

package org.apache.flink.cdc.connectors.mysql.source.parser;

import org.apache.flink.cdc.common.event.SchemaChangeEvent;

import io.debezium.antlr.AntlrDdlParserListener;
import io.debezium.connector.mysql.antlr.MySqlPtAntlrDdlParser;
import io.debezium.connector.mysql.charset.MySqlCharsetRegistry;
import io.debezium.relational.Tables;

import java.util.ArrayList;
import java.util.LinkedList;
import java.util.List;

/**
 * A ddl parser that will use custom listener.
 *
 * <p>Debezium 3.x ships two MySQL DDL grammars, selected by {@code ddl.parser.type}: the Positive
 * Technologies grammar ({@code io.debezium.ddl.parser.mysql.legacy}, driven by {@link
 * MySqlPtAntlrDdlParser}) and a newer Oracle-MySQL grammar ({@code
 * io.debezium.ddl.parser.mysql.generated}, driven by {@code MySqlAntlrDdlParser}). The listeners in
 * this package are keyed to the Positive Technologies parse-tree contexts, so this parser must
 * extend {@link MySqlPtAntlrDdlParser}. {@code MySqlDataSourceFactory} pins {@code
 * ddl.parser.type=legacy} accordingly, so Debezium's own schema model is built from the same
 * grammar.
 */
public class CustomMySqlAntlrDdlParser extends MySqlPtAntlrDdlParser {

    private final LinkedList<SchemaChangeEvent> parsedEvents;
    private final boolean tinyInt1isBit;
    private boolean isTableIdCaseInsensitive;

    public CustomMySqlAntlrDdlParser(
            boolean includeComments, boolean tinyInt1isBit, boolean isTableIdCaseInsensitive) {
        // The charset registry is only consulted for `COLLATE` clauses that carry no `CHARACTER
        // SET`
        // clause. Debezium 1.9 resolved those against the static com.mysql.cj CharsetMapping
        // directly; 3.x injects it, so pass the MySQL implementation to keep the same behaviour
        // (passing null here would NPE on `... COLLATE utf8mb4_bin` column definitions).
        super(
                true,
                false,
                includeComments,
                Tables.TableFilter.includeAll(),
                new MySqlCharsetRegistry());
        this.parsedEvents = new LinkedList<>();
        this.tinyInt1isBit = tinyInt1isBit;
        this.isTableIdCaseInsensitive = isTableIdCaseInsensitive;
    }

    // NOTE: Debezium 1.9 needed an `initializeDataTypeResolver()` override here, because the BIT
    // type lacked a default length dimension of 1, which made `BIT` decode as BINARY rather than
    // BOOLEAN. Debezium 3.x registers that default itself, and the override point is gone in any
    // case: `AntlrDdlParser` no longer declares the `initializeDataTypeResolver()` hook, and
    // `MySqlPtAntlrDdlParser`'s own copy is private. So the inherited resolver is used as-is.
    //
    // It is a superset of the resolver Flink used to install: `VECTOR` and `NATIONAL CHAR` now
    // resolve where the 1.9.8 grammar could not parse them at all (both then fail in
    // MySqlTypeUtils, which has no mapping for them - the same outcome, a different exception).
    // One mapping genuinely changes: `ZEROFILL` without an explicit `UNSIGNED` now yields the type
    // name `<TYPE> UNSIGNED ZEROFILL`, matching MySQL's rule that ZEROFILL implies UNSIGNED. That
    // reaches MySqlTypeUtils' long-standing `*_UNSIGNED_ZEROFILL` branches, so such columns are
    // newly supported instead of throwing. See
    // CustomMySqlAntlrDdlParserTest#testCreateTableZerofillTypesImplyUnsigned.

    @Override
    protected AntlrDdlParserListener createParseTreeWalkerListener() {
        return new CustomMySqlAntlrDdlParserListener(
                this, parsedEvents, tinyInt1isBit, isTableIdCaseInsensitive);
    }

    public List<SchemaChangeEvent> getAndClearParsedEvents() {
        List<SchemaChangeEvent> result = new ArrayList<>(parsedEvents);
        parsedEvents.clear();
        return result;
    }
}
