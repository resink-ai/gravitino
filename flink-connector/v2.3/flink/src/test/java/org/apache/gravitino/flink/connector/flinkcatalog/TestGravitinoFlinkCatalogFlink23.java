/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *  http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.gravitino.flink.connector.flinkcatalog;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.api.TableResult;
import org.apache.flink.table.catalog.CatalogBaseTable;
import org.apache.flink.table.catalog.CatalogTable;
import org.apache.flink.table.catalog.CatalogView;
import org.apache.flink.table.catalog.ObjectPath;
import org.apache.flink.table.factories.FactoryUtil;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.SQLRepresentation;
import org.apache.gravitino.rel.Table;
import org.apache.gravitino.rel.ViewChange;
import org.apache.gravitino.rel.indexes.Index;
import org.apache.gravitino.rel.types.Types;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Round trips of Flink tables and views through the {@code flink} provider's catalog. */
public class TestGravitinoFlinkCatalogFlink23 {

  private static final String CREATE_ORDERS =
      "CREATE TABLE g.connectors.datagen_orders ("
          + " order_id BIGINT NOT NULL COMMENT 'the id',"
          + " amount DECIMAL(10, 2),"
          + " amount_x2 AS amount * 2,"
          + " ts TIMESTAMP(3),"
          + " PRIMARY KEY (order_id) NOT ENFORCED,"
          + " WATERMARK FOR ts AS ts - INTERVAL '5' SECOND"
          + ") COMMENT 'datagen sample' WITH ("
          + " 'connector' = 'datagen', 'number-of-rows' = '5')";

  private InMemoryGravitinoCatalog gravitino;
  private TableEnvironment tEnv;
  private GravitinoFlinkCatalogFlink23 flinkCatalog;

  @BeforeEach
  @SuppressWarnings("deprecation") // registerCatalog: the catalog instance is built here
  void setUp() {
    gravitino = new InMemoryGravitinoCatalog("connectors");
    Map<String, String> options = new HashMap<>();
    flinkCatalog =
        new GravitinoFlinkCatalogFlink23(
            new FactoryUtil.DefaultCatalogContext(
                "g", options, new Configuration(), getClass().getClassLoader())) {
          @Override
          protected Catalog catalog() {
            return gravitino.catalog;
          }
        };
    tEnv = TableEnvironment.create(EnvironmentSettings.inBatchMode());
    tEnv.registerCatalog("g", flinkCatalog);
  }

  @Test
  void testTableIsStoredAsGravitinoColumnsKeyAndOptions() {
    tEnv.executeSql(CREATE_ORDERS);

    Table stored = gravitino.tables.get("connectors").get("datagen_orders");
    assertEquals(
        List.of("order_id", "amount", "ts"),
        Arrays.stream(stored.columns()).map(Column::name).collect(Collectors.toList()));
    assertFalse(stored.columns()[0].nullable());
    assertEquals("the id", stored.columns()[0].comment());
    assertEquals("datagen sample", stored.comment());
    assertEquals(Index.IndexType.PRIMARY_KEY, stored.index()[0].type());
    Map<String, String> props = stored.properties();
    assertEquals("datagen", props.get("connector"));
    assertEquals("5", props.get("number-of-rows"));
    assertEquals("`amount` * 2", props.get("flink.computed.amount_x2"));
    assertEquals("2", props.get("flink.position.amount_x2"));
    assertEquals("ts", props.get("flink.watermark.rowtime"));
    assertTrue(props.get("flink.watermark.expr").contains("INTERVAL '5' SECOND"));
  }

  @Test
  void testTableComesBackInItsOriginalColumnOrder() throws Exception {
    tEnv.executeSql(CREATE_ORDERS);

    CatalogBaseTable table = flinkCatalog.getTable(new ObjectPath("connectors", "datagen_orders"));
    assertInstanceOf(CatalogTable.class, table);
    Schema schema = table.getUnresolvedSchema();
    assertEquals(
        List.of("order_id", "amount", "amount_x2", "ts"),
        schema.getColumns().stream()
            .map(Schema.UnresolvedColumn::getName)
            .collect(Collectors.toList()));
    assertEquals(1, schema.getWatermarkSpecs().size());
    assertTrue(schema.getPrimaryKey().isPresent());
    // Reserved properties are not connector options.
    assertEquals(
        Map.of("connector", "datagen", "number-of-rows", "5"), ((CatalogTable) table).getOptions());

    // The table is usable: Flink resolves it, and DESCRIBE shows the original order.
    assertEquals(
        List.of("order_id", "amount", "amount_x2", "ts"),
        firstColumn(tEnv.executeSql("DESCRIBE g.connectors.datagen_orders")));
  }

  @Test
  void testMetadataColumnRoundTrip() throws Exception {
    tEnv.executeSql(
        "CREATE TABLE g.connectors.kafka_clicks ("
            + " event_time TIMESTAMP_LTZ(3) METADATA FROM 'timestamp' VIRTUAL,"
            + " user_id STRING,"
            + " url STRING,"
            + " WATERMARK FOR event_time AS event_time"
            + ") WITH ('connector' = 'kafka', 'topic' = 'clicks', 'format' = 'json',"
            + " 'properties.bootstrap.servers' = 'kafka:9092')");

    Table stored = gravitino.tables.get("connectors").get("kafka_clicks");
    assertEquals(2, stored.columns().length);
    assertEquals("0", stored.properties().get("flink.position.event_time"));
    assertEquals(
        List.of("event_time", "user_id", "url"),
        firstColumn(tEnv.executeSql("DESCRIBE g.connectors.kafka_clicks")));
  }

  @Test
  void testColumnAddedThroughGravitinoIsVisible() throws Exception {
    tEnv.executeSql(CREATE_ORDERS);
    gravitino.addColumn("connectors", "datagen_orders", Column.of("note", Types.StringType.get()));

    assertEquals(
        List.of("order_id", "amount", "amount_x2", "ts", "note"),
        firstColumn(tEnv.executeSql("DESCRIBE g.connectors.datagen_orders")));
  }

  @Test
  void testTableWithoutPositionsPutsDerivedColumnsLast() throws Exception {
    tEnv.executeSql(CREATE_ORDERS);
    Table stored = gravitino.tables.get("connectors").get("datagen_orders");
    stored.properties().remove("flink.position.amount_x2");

    assertEquals(
        List.of("order_id", "amount", "ts", "amount_x2"),
        firstColumn(tEnv.executeSql("DESCRIBE g.connectors.datagen_orders")));
  }

  @Test
  void testDatagenTableReturnsRows() throws Exception {
    tEnv.executeSql(CREATE_ORDERS);
    List<Row> rows =
        collect(tEnv.executeSql("SELECT amount, amount_x2 FROM g.connectors.datagen_orders"));
    assertEquals(5, rows.size());
  }

  @Test
  void testViewsAreListedWithTables() throws Exception {
    tEnv.executeSql(CREATE_ORDERS);
    tEnv.executeSql(
        "CREATE VIEW g.connectors.big_orders AS"
            + " SELECT * FROM g.connectors.datagen_orders WHERE amount > 10");

    assertEquals(
        List.of("big_orders", "datagen_orders"),
        firstColumn(tEnv.executeSql("SHOW TABLES IN g.connectors")).stream()
            .sorted()
            .collect(Collectors.toList()));
    assertEquals(List.of("big_orders"), firstColumn(tEnv.executeSql("SHOW VIEWS IN g.connectors")));
    assertInstanceOf(
        CatalogView.class, flinkCatalog.getTable(new ObjectPath("connectors", "big_orders")));
  }

  @Test
  void testAlterViewReplacesTheQuery() throws Exception {
    tEnv.executeSql(CREATE_ORDERS);
    tEnv.executeSql(
        "CREATE VIEW g.connectors.big_orders AS"
            + " SELECT order_id FROM g.connectors.datagen_orders WHERE amount > 10");

    tEnv.executeSql(
        "ALTER VIEW g.connectors.big_orders AS"
            + " SELECT order_id, amount FROM g.connectors.datagen_orders WHERE amount > 100");

    ViewChange[] changes = gravitino.viewChanges.get(gravitino.viewChanges.size() - 1);
    assertInstanceOf(ViewChange.ReplaceView.class, changes[0]);
    String sql =
        ((SQLRepresentation)
                gravitino.views.get("connectors").get("big_orders").representations()[0])
            .sql();
    assertTrue(sql.contains("100"), sql);
    assertEquals(
        List.of("order_id", "amount"),
        firstColumn(tEnv.executeSql("DESCRIBE g.connectors.big_orders")));
  }

  @Test
  void testAlterViewRename() throws Exception {
    tEnv.executeSql(CREATE_ORDERS);
    tEnv.executeSql(
        "CREATE VIEW g.connectors.big_orders AS SELECT order_id FROM g.connectors.datagen_orders");

    tEnv.executeSql("ALTER VIEW g.connectors.big_orders RENAME TO g.connectors.large_orders");

    assertEquals(
        List.of("large_orders"), firstColumn(tEnv.executeSql("SHOW VIEWS IN g.connectors")));
  }

  private static List<String> firstColumn(TableResult result) throws Exception {
    return collect(result).stream()
        .map(r -> String.valueOf(r.getField(0)))
        .collect(Collectors.toList());
  }

  private static List<Row> collect(TableResult result) throws Exception {
    try (CloseableIterator<Row> it = result.collect()) {
      List<Row> rows = new ArrayList<>();
      it.forEachRemaining(rows::add);
      return rows;
    }
  }
}
