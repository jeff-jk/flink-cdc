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

import org.apache.flink.cdc.common.event.AddColumnEvent;
import org.apache.flink.cdc.common.event.AlterColumnTypeEvent;
import org.apache.flink.cdc.common.event.AlterTableCommentEvent;
import org.apache.flink.cdc.common.event.CreateTableEvent;
import org.apache.flink.cdc.common.event.DropColumnEvent;
import org.apache.flink.cdc.common.event.DropTableEvent;
import org.apache.flink.cdc.common.event.RenameColumnEvent;
import org.apache.flink.cdc.common.event.SchemaChangeEvent;
import org.apache.flink.cdc.common.event.TableId;
import org.apache.flink.cdc.common.event.TruncateTableEvent;
import org.apache.flink.cdc.common.schema.Column;
import org.apache.flink.cdc.common.schema.Schema;
import org.apache.flink.cdc.common.types.DataTypes;

import io.debezium.connector.mysql.antlr.MySqlAntlrDdlParser;
import io.debezium.relational.Tables;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Unit tests for {@link CustomMySqlAntlrDdlParser} and the listeners it installs.
 *
 * <p>These tests exist because the listeners in this package bind to parse-tree context classes of
 * one specific MySQL grammar. Pointing them at a different grammar - Debezium 3.x ships a second
 * one and selects between them with {@code ddl.parser.type} - compiles cleanly but leaves every
 * callback unreachable, so the parser would silently emit no schema change events at all. Every
 * assertion here therefore proves a specific listener callback actually fires. Debezium 2.7 has
 * only one MySQL grammar, so the trap is not reachable on this target, but the coverage is worth
 * keeping: until these tests existed the behaviour was covered only by {@code MySqlPipelineITCase},
 * which needs a MySQL container.
 */
class CustomMySqlAntlrDdlParserTest {

    private static final String DATABASE = "inventory";
    private static final TableId PRODUCTS = TableId.tableId(DATABASE, "products");

    private CustomMySqlAntlrDdlParser parser;
    private Tables tables;

    @BeforeEach
    void before() {
        parser = new CustomMySqlAntlrDdlParser(true, true, false);
        tables = new Tables();
    }

    private List<SchemaChangeEvent> parse(String ddl) {
        parser.setCurrentDatabase(DATABASE);
        parser.parse(ddl, tables);
        assertThat(parser.getParsingExceptionsFromWalker()).isEmpty();
        return parser.getAndClearParsedEvents();
    }

    private List<SchemaChangeEvent> createProducts() {
        return parse(
                "CREATE TABLE products ("
                        + "  id INTEGER NOT NULL AUTO_INCREMENT PRIMARY KEY,"
                        + "  name VARCHAR(255) NOT NULL DEFAULT 'flink',"
                        + "  description VARCHAR(512),"
                        + "  weight FLOAT"
                        + ")");
    }

    /**
     * The parser must extend Debezium's own MySQL DDL parser, otherwise none of the listener
     * callbacks below can ever be reached. Asserting the base class makes an accidental repoint to
     * a different grammar's parser fail loudly here rather than silently at runtime.
     */
    @Test
    void testParserIsBoundToDebeziumsMySqlGrammar() {
        assertThat(parser).isInstanceOf(MySqlAntlrDdlParser.class);
    }

    @Test
    void testCreateTable() {
        assertThat(createProducts())
                .containsExactly(
                        new CreateTableEvent(
                                PRODUCTS,
                                Schema.newBuilder()
                                        .physicalColumn("id", DataTypes.INT().notNull())
                                        .physicalColumn(
                                                "name",
                                                DataTypes.VARCHAR(255).notNull(),
                                                null,
                                                "flink")
                                        .physicalColumn("description", DataTypes.VARCHAR(512))
                                        .physicalColumn("weight", DataTypes.FLOAT())
                                        .primaryKey(Collections.singletonList("id"))
                                        .build()));
    }

    /**
     * Covers every branch of {@code CustomColumnDefinitionParserListener#resolveColumnDataType},
     * and with it the inherited {@code DataTypeResolver}. The BIT and TINYINT(1) rows are the
     * reason {@link CustomMySqlAntlrDdlParser} used to override {@code
     * initializeDataTypeResolver()}: without a default length dimension of 1 for BIT, {@code
     * col_bit} would decode as BINARY instead of BOOLEAN. Debezium 3.x registers that default
     * itself, so this test guards the removal of that override.
     */
    @Test
    void testCreateTableColumnTypes() {
        List<SchemaChangeEvent> events =
                parse(
                        "CREATE TABLE types ("
                                + "  col_tinyint1 TINYINT(1),"
                                + "  col_tinyint TINYINT(4),"
                                + "  col_smallint SMALLINT,"
                                + "  col_mediumint MEDIUMINT,"
                                + "  col_int INT,"
                                + "  col_bigint BIGINT,"
                                + "  col_bigint_unsigned BIGINT UNSIGNED,"
                                + "  col_decimal DECIMAL(10, 2),"
                                + "  col_decimal_default DECIMAL,"
                                + "  col_float FLOAT,"
                                + "  col_float6 FLOAT(6),"
                                + "  col_double DOUBLE,"
                                + "  col_bit BIT,"
                                + "  col_bit8 BIT(8),"
                                + "  col_char CHAR,"
                                + "  col_char10 CHAR(10),"
                                + "  col_varchar VARCHAR(255),"
                                + "  col_text TEXT,"
                                + "  col_binary BINARY(16),"
                                + "  col_varbinary VARBINARY(32),"
                                + "  col_blob BLOB,"
                                + "  col_date DATE,"
                                + "  col_time TIME(3),"
                                + "  col_datetime DATETIME(6),"
                                + "  col_timestamp TIMESTAMP(3) NULL,"
                                + "  col_year YEAR,"
                                + "  col_json JSON,"
                                + "  col_enum ENUM('a', 'b'),"
                                + "  col_set SET('a', 'b')"
                                + ")");

        assertThat(events).hasSize(1);
        Schema schema = ((CreateTableEvent) events.get(0)).getSchema();
        assertThat(schema.getColumns())
                .containsExactly(
                        Column.physicalColumn("col_tinyint1", DataTypes.BOOLEAN()),
                        Column.physicalColumn("col_tinyint", DataTypes.TINYINT()),
                        Column.physicalColumn("col_smallint", DataTypes.SMALLINT()),
                        Column.physicalColumn("col_mediumint", DataTypes.INT()),
                        Column.physicalColumn("col_int", DataTypes.INT()),
                        Column.physicalColumn("col_bigint", DataTypes.BIGINT()),
                        Column.physicalColumn("col_bigint_unsigned", DataTypes.DECIMAL(20, 0)),
                        Column.physicalColumn("col_decimal", DataTypes.DECIMAL(10, 2)),
                        Column.physicalColumn("col_decimal_default", DataTypes.DECIMAL(10, 0)),
                        Column.physicalColumn("col_float", DataTypes.FLOAT()),
                        // FLOAT with an explicit precision is widened to DOUBLE, see
                        // MySqlTypeUtils#convertFromColumn.
                        Column.physicalColumn("col_float6", DataTypes.DOUBLE()),
                        Column.physicalColumn("col_double", DataTypes.DOUBLE()),
                        Column.physicalColumn("col_bit", DataTypes.BOOLEAN()),
                        Column.physicalColumn("col_bit8", DataTypes.BINARY(1)),
                        Column.physicalColumn("col_char", DataTypes.CHAR(1)),
                        Column.physicalColumn("col_char10", DataTypes.CHAR(10)),
                        Column.physicalColumn("col_varchar", DataTypes.VARCHAR(255)),
                        Column.physicalColumn("col_text", DataTypes.STRING()),
                        Column.physicalColumn("col_binary", DataTypes.BINARY(16)),
                        Column.physicalColumn("col_varbinary", DataTypes.VARBINARY(32)),
                        Column.physicalColumn("col_blob", DataTypes.BYTES()),
                        Column.physicalColumn("col_date", DataTypes.DATE()),
                        Column.physicalColumn("col_time", DataTypes.TIME(3)),
                        Column.physicalColumn("col_datetime", DataTypes.TIMESTAMP(6)),
                        Column.physicalColumn("col_timestamp", DataTypes.TIMESTAMP_LTZ(3)),
                        Column.physicalColumn("col_year", DataTypes.INT()),
                        Column.physicalColumn("col_json", DataTypes.STRING()),
                        Column.physicalColumn("col_enum", DataTypes.STRING()),
                        Column.physicalColumn("col_set", DataTypes.ARRAY(DataTypes.STRING())));
    }

    /**
     * {@code ZEROFILL} without an explicit {@code UNSIGNED} is the one user-visible type-mapping
     * change this migration brings, so it is pinned here.
     *
     * <p>MySQL treats {@code ZEROFILL} as implying {@code UNSIGNED}. Debezium 1.9.8's grammar did
     * not record that, so it produced type names like {@code INT ZEROFILL}; {@code MySqlTypeUtils}
     * only knows {@code INT UNSIGNED ZEROFILL}, so every such column threw {@code
     * UnsupportedOperationException: MySQL type 'INT ZEROFILL' is not supported yet} and the
     * pipeline could not start. Debezium 3.6.1 adds the implied {@code UNSIGNED} to the type name,
     * which reaches the {@code *_UNSIGNED_ZEROFILL} branches that {@code MySqlTypeUtils} has always
     * had and that were until now unreachable. These tables are therefore newly supported, and the
     * widened types below are the same ones an explicitly-{@code UNSIGNED} column has always got.
     */
    @Test
    void testCreateTableZerofillTypesImplyUnsigned() {
        List<SchemaChangeEvent> events =
                parse(
                        "CREATE TABLE zerofill_types ("
                                + "  col_tinyint TINYINT(3) ZEROFILL,"
                                + "  col_smallint SMALLINT(5) ZEROFILL,"
                                + "  col_mediumint MEDIUMINT ZEROFILL,"
                                + "  col_int INT ZEROFILL,"
                                + "  col_bigint BIGINT ZEROFILL,"
                                + "  col_decimal DECIMAL(6, 2) ZEROFILL,"
                                + "  col_float FLOAT ZEROFILL,"
                                + "  col_double DOUBLE ZEROFILL,"
                                // an explicit UNSIGNED ZEROFILL must keep mapping as before
                                + "  col_int_unsigned INT UNSIGNED ZEROFILL"
                                + ")");

        assertThat(events).hasSize(1);
        Schema schema = ((CreateTableEvent) events.get(0)).getSchema();
        assertThat(schema.getColumns())
                .containsExactly(
                        Column.physicalColumn("col_tinyint", DataTypes.SMALLINT()),
                        Column.physicalColumn("col_smallint", DataTypes.INT()),
                        Column.physicalColumn("col_mediumint", DataTypes.INT()),
                        Column.physicalColumn("col_int", DataTypes.BIGINT()),
                        Column.physicalColumn("col_bigint", DataTypes.DECIMAL(20, 0)),
                        Column.physicalColumn("col_decimal", DataTypes.DECIMAL(6, 2)),
                        Column.physicalColumn("col_float", DataTypes.FLOAT()),
                        Column.physicalColumn("col_double", DataTypes.DOUBLE()),
                        Column.physicalColumn("col_int_unsigned", DataTypes.BIGINT()));
    }

    /**
     * {@code CHARACTER SET} / {@code COLLATE} clauses reach {@code
     * MySqlAntlrDdlParser#extractCharset}, which from Debezium 2.7 on resolves collation names
     * through an injected {@code BinlogCharsetRegistry}. A {@code COLLATE} clause with no {@code
     * CHARACTER SET} clause is the only path that dereferences it, so this parse would NPE if the
     * registry were left null.
     */
    @Test
    void testCreateTableWithCharsetAndCollate() {
        List<SchemaChangeEvent> events =
                parse(
                        "CREATE TABLE charsets ("
                                + "  a VARCHAR(20) CHARACTER SET utf8mb4,"
                                + "  b VARCHAR(20) COLLATE utf8mb4_bin,"
                                + "  c VARCHAR(20) CHARACTER SET latin1 COLLATE latin1_bin"
                                + ") DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci");

        assertThat(events).hasSize(1);
        assertThat(((CreateTableEvent) events.get(0)).getSchema().getColumnNames())
                .containsExactly("a", "b", "c");
    }

    /** Comments must survive when {@code includeComments} is enabled. */
    @Test
    void testCreateTableWithComments() {
        List<SchemaChangeEvent> events =
                parse(
                        "CREATE TABLE commented ("
                                + "  id INT NOT NULL PRIMARY KEY COMMENT 'the id',"
                                + "  v VARCHAR(10) COMMENT 'the value'"
                                + ") COMMENT 'a commented table'");

        assertThat(events).hasSize(1);
        Schema schema = ((CreateTableEvent) events.get(0)).getSchema();
        assertThat(schema.comment()).isEqualTo("a commented table");
        assertThat(schema.getColumn("id").map(Column::getComment)).hasValue("the id");
        assertThat(schema.getColumn("v").map(Column::getComment)).hasValue("the value");
    }

    /** Exercises {@code CustomAlterTableParserListener#exitCopyCreateTable}. */
    @Test
    void testCreateTableLike() {
        createProducts();
        assertThat(parse("CREATE TABLE products_copy LIKE products"))
                .containsExactly(
                        new CreateTableEvent(
                                TableId.tableId(DATABASE, "products_copy"),
                                Schema.newBuilder()
                                        .physicalColumn("id", DataTypes.INT().notNull())
                                        .physicalColumn(
                                                "name",
                                                DataTypes.VARCHAR(255).notNull(),
                                                null,
                                                "flink")
                                        .physicalColumn("description", DataTypes.VARCHAR(512))
                                        .physicalColumn("weight", DataTypes.FLOAT())
                                        .primaryKey(Collections.singletonList("id"))
                                        .build()));
    }

    @Test
    void testAddColumn() {
        createProducts();
        assertThat(parse("ALTER TABLE products ADD COLUMN `desc1` VARCHAR(45) NULL"))
                .containsExactly(
                        new AddColumnEvent(
                                PRODUCTS,
                                Collections.singletonList(
                                        new AddColumnEvent.ColumnWithPosition(
                                                Column.physicalColumn(
                                                        "desc1", DataTypes.VARCHAR(45))))));
    }

    @Test
    void testAddColumnFirstAndAfter() {
        createProducts();
        assertThat(parse("ALTER TABLE products ADD COLUMN `c0` INT NULL FIRST"))
                .containsExactly(
                        new AddColumnEvent(
                                PRODUCTS,
                                Collections.singletonList(
                                        new AddColumnEvent.ColumnWithPosition(
                                                Column.physicalColumn("c0", DataTypes.INT()),
                                                AddColumnEvent.ColumnPosition.FIRST,
                                                null))));
        assertThat(
                        parse(
                                "ALTER TABLE products ADD COLUMN `desc1` VARCHAR(45) NULL AFTER `weight`, "
                                        + "ADD COLUMN `col2` VARCHAR(55) NULL AFTER `desc1`"))
                .containsExactly(
                        new AddColumnEvent(
                                PRODUCTS,
                                Collections.singletonList(
                                        new AddColumnEvent.ColumnWithPosition(
                                                Column.physicalColumn(
                                                        "desc1", DataTypes.VARCHAR(45)),
                                                AddColumnEvent.ColumnPosition.AFTER,
                                                "weight"))),
                        new AddColumnEvent(
                                PRODUCTS,
                                Collections.singletonList(
                                        new AddColumnEvent.ColumnWithPosition(
                                                Column.physicalColumn(
                                                        "col2", DataTypes.VARCHAR(55)),
                                                AddColumnEvent.ColumnPosition.AFTER,
                                                "desc1"))));
    }

    /** Exercises {@code enterAlterByAddColumns} / {@code exitAlterByAddColumns}. */
    @Test
    void testAddMultipleColumnsInParentheses() {
        createProducts();
        assertThat(
                        parse(
                                "ALTER TABLE products ADD COLUMN (`cols1` VARCHAR(45), `cols2` VARCHAR(55))"))
                .containsExactly(
                        new AddColumnEvent(
                                PRODUCTS,
                                Arrays.asList(
                                        new AddColumnEvent.ColumnWithPosition(
                                                Column.physicalColumn(
                                                        "cols1", DataTypes.VARCHAR(45))),
                                        new AddColumnEvent.ColumnWithPosition(
                                                Column.physicalColumn(
                                                        "cols2", DataTypes.VARCHAR(55))))));
    }

    @Test
    void testDropColumn() {
        createProducts();
        assertThat(parse("ALTER TABLE products DROP COLUMN `description`"))
                .containsExactly(
                        new DropColumnEvent(PRODUCTS, Collections.singletonList("description")));
    }

    @Test
    void testModifyColumn() {
        createProducts();
        assertThat(parse("ALTER TABLE products MODIFY COLUMN `description` VARCHAR(255) NULL"))
                .containsExactly(
                        new AlterColumnTypeEvent(
                                PRODUCTS,
                                Collections.singletonMap("description", DataTypes.VARCHAR(255))));
    }

    /** {@code CHANGE COLUMN} must emit a type change and, when renamed, a rename. */
    @Test
    void testChangeColumn() {
        createProducts();
        assertThat(
                        parse(
                                "ALTER TABLE products CHANGE COLUMN `description` `desc` VARCHAR(255) NULL DEFAULT NULL"))
                .containsExactly(
                        new AlterColumnTypeEvent(
                                PRODUCTS,
                                Collections.singletonMap("description", DataTypes.VARCHAR(255))),
                        new RenameColumnEvent(
                                PRODUCTS, Collections.singletonMap("description", "desc")));
    }

    @Test
    void testChangeColumnWithoutRename() {
        createProducts();
        assertThat(
                        parse(
                                "ALTER TABLE products CHANGE COLUMN `description` `description` VARCHAR(65) NULL DEFAULT NULL"))
                .containsExactly(
                        new AlterColumnTypeEvent(
                                PRODUCTS,
                                Collections.singletonMap("description", DataTypes.VARCHAR(65))));
    }

    @Test
    void testRenameColumn() {
        createProducts();
        assertThat(parse("ALTER TABLE products RENAME COLUMN `description` TO `desc3`"))
                .containsExactly(
                        new RenameColumnEvent(
                                PRODUCTS, Collections.singletonMap("description", "desc3")));
    }

    /** A single ALTER statement carrying several specifications must emit one event per action. */
    @Test
    void testMultipleAlterSpecifications() {
        createProducts();
        assertThat(
                        parse(
                                "ALTER TABLE products DROP COLUMN `weight`, "
                                        + "CHANGE COLUMN `description` `description` VARCHAR(65) NULL DEFAULT NULL"))
                .containsExactly(
                        new DropColumnEvent(PRODUCTS, Collections.singletonList("weight")),
                        new AlterColumnTypeEvent(
                                PRODUCTS,
                                Collections.singletonMap("description", DataTypes.VARCHAR(65))));
    }

    @Test
    void testAlterTableComment() {
        createProducts();
        assertThat(parse("ALTER TABLE products COMMENT = 'a new comment'"))
                .containsExactly(new AlterTableCommentEvent(PRODUCTS, "a new comment"));
    }

    @Test
    void testTruncateTable() {
        createProducts();
        assertThat(parse("TRUNCATE TABLE products"))
                .containsExactly(new TruncateTableEvent(PRODUCTS));
    }

    @Test
    void testDropTable() {
        createProducts();
        parse("CREATE TABLE orders (id INT NOT NULL PRIMARY KEY)");
        assertThat(parse("DROP TABLE products, orders"))
                .containsExactly(
                        new DropTableEvent(PRODUCTS),
                        new DropTableEvent(TableId.tableId(DATABASE, "orders")));
    }

    /**
     * {@code CustomMySqlAntlrDdlParserListener#enterRoutineBody} switches the walker into skip
     * mode; the events emitted before and after must be unaffected.
     */
    @Test
    void testRoutineBodyIsSkipped() {
        createProducts();
        assertThat(
                        parse(
                                "CREATE PROCEDURE p() BEGIN ALTER TABLE products DROP COLUMN `weight`; END"))
                .isEmpty();
        assertThat(parse("ALTER TABLE products DROP COLUMN `weight`"))
                .containsExactly(
                        new DropColumnEvent(PRODUCTS, Collections.singletonList("weight")));
    }

    /** Statements for other databases/tables must still parse and emit their own events. */
    @Test
    void testQualifiedTableNames() {
        assertThat(parse("CREATE TABLE `other_db`.`t` (id INT NOT NULL PRIMARY KEY)"))
                .containsExactly(
                        new CreateTableEvent(
                                TableId.tableId("other_db", "t"),
                                Schema.newBuilder()
                                        .physicalColumn("id", DataTypes.INT().notNull())
                                        .primaryKey(Collections.singletonList("id"))
                                        .build()));
    }
}
