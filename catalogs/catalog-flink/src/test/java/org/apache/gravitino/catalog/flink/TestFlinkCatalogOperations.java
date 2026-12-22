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
package org.apache.gravitino.catalog.flink;

import static org.apache.gravitino.Configs.DEFAULT_ENTITY_RELATIONAL_STORE;
import static org.apache.gravitino.Configs.ENTITY_CHANGE_LOG_CLEANUP_INTERVAL_SECS;
import static org.apache.gravitino.Configs.ENTITY_CHANGE_LOG_POLL_INTERVAL_SECS;
import static org.apache.gravitino.Configs.ENTITY_CHANGE_LOG_RETENTION_SECS;
import static org.apache.gravitino.Configs.ENTITY_RELATIONAL_JDBC_BACKEND_DRIVER;
import static org.apache.gravitino.Configs.ENTITY_RELATIONAL_JDBC_BACKEND_MAX_CONNECTIONS;
import static org.apache.gravitino.Configs.ENTITY_RELATIONAL_JDBC_BACKEND_PASSWORD;
import static org.apache.gravitino.Configs.ENTITY_RELATIONAL_JDBC_BACKEND_PATH;
import static org.apache.gravitino.Configs.ENTITY_RELATIONAL_JDBC_BACKEND_URL;
import static org.apache.gravitino.Configs.ENTITY_RELATIONAL_JDBC_BACKEND_USER;
import static org.apache.gravitino.Configs.ENTITY_RELATIONAL_JDBC_BACKEND_WAIT_MILLISECONDS;
import static org.apache.gravitino.Configs.ENTITY_RELATIONAL_STORE;
import static org.apache.gravitino.Configs.ENTITY_STORE;
import static org.apache.gravitino.Configs.RELATIONAL_ENTITY_STORE;
import static org.apache.gravitino.Configs.STORE_DELETE_AFTER_TIME;
import static org.apache.gravitino.Configs.STORE_TRANSACTION_MAX_SKEW_TIME;
import static org.apache.gravitino.Configs.VERSION_RETENTION_COUNT;
import static org.mockito.Mockito.when;

import com.google.common.collect.ImmutableMap;
import java.io.File;
import java.io.IOException;
import java.time.Instant;
import java.util.Arrays;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import org.apache.commons.io.FileUtils;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.Config;
import org.apache.gravitino.Configs;
import org.apache.gravitino.EntityStore;
import org.apache.gravitino.EntityStoreFactory;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.StringIdentifier;
import org.apache.gravitino.exceptions.NoSuchViewException;
import org.apache.gravitino.exceptions.NonEmptySchemaException;
import org.apache.gravitino.exceptions.ViewAlreadyExistsException;
import org.apache.gravitino.meta.AuditInfo;
import org.apache.gravitino.meta.BaseMetalake;
import org.apache.gravitino.meta.CatalogEntity;
import org.apache.gravitino.meta.SchemaVersion;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.Representation;
import org.apache.gravitino.rel.SQLRepresentation;
import org.apache.gravitino.rel.Table;
import org.apache.gravitino.rel.TableChange;
import org.apache.gravitino.rel.View;
import org.apache.gravitino.rel.ViewChange;
import org.apache.gravitino.rel.expressions.distributions.Distributions;
import org.apache.gravitino.rel.expressions.sorts.SortOrder;
import org.apache.gravitino.rel.expressions.transforms.Transform;
import org.apache.gravitino.rel.indexes.Index;
import org.apache.gravitino.rel.indexes.Indexes;
import org.apache.gravitino.rel.types.Types;
import org.apache.gravitino.storage.IdGenerator;
import org.apache.gravitino.storage.RandomIdGenerator;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

public class TestFlinkCatalogOperations {

  private static final String STORE_PATH =
      "/tmp/gravitino_test_flink_catalog_" + UUID.randomUUID().toString().replace("-", "");
  private static final String METALAKE = "lake";
  private static final String CATALOG = "flink_s";

  private static EntityStore store;
  private static IdGenerator idGenerator;
  private static FlinkCatalogOperations ops;

  @BeforeAll
  public static void setUp() throws IOException, IllegalAccessException {
    Config config = Mockito.mock(Config.class);
    when(config.get(ENTITY_STORE)).thenReturn(RELATIONAL_ENTITY_STORE);
    when(config.get(ENTITY_RELATIONAL_STORE)).thenReturn(DEFAULT_ENTITY_RELATIONAL_STORE);
    when(config.get(ENTITY_RELATIONAL_JDBC_BACKEND_PATH)).thenReturn(STORE_PATH);
    when(config.get(ENTITY_RELATIONAL_JDBC_BACKEND_URL))
        .thenReturn(String.format("jdbc:h2:%s;DB_CLOSE_DELAY=-1;MODE=MYSQL", STORE_PATH));
    when(config.get(ENTITY_RELATIONAL_JDBC_BACKEND_USER)).thenReturn("gravitino");
    when(config.get(ENTITY_RELATIONAL_JDBC_BACKEND_PASSWORD)).thenReturn("gravitino");
    when(config.get(ENTITY_RELATIONAL_JDBC_BACKEND_DRIVER)).thenReturn("org.h2.Driver");
    when(config.get(ENTITY_RELATIONAL_JDBC_BACKEND_MAX_CONNECTIONS)).thenReturn(100);
    when(config.get(ENTITY_RELATIONAL_JDBC_BACKEND_WAIT_MILLISECONDS)).thenReturn(1000L);
    when(config.get(VERSION_RETENTION_COUNT)).thenReturn(1L);
    when(config.get(STORE_TRANSACTION_MAX_SKEW_TIME)).thenReturn(1000L);
    when(config.get(STORE_DELETE_AFTER_TIME)).thenReturn(20 * 60 * 1000L);
    when(config.get(ENTITY_CHANGE_LOG_POLL_INTERVAL_SECS)).thenReturn(3L);
    when(config.get(ENTITY_CHANGE_LOG_RETENTION_SECS)).thenReturn(24 * 60 * 60L);
    when(config.get(ENTITY_CHANGE_LOG_CLEANUP_INTERVAL_SECS)).thenReturn(60 * 60L);
    when(config.get(Configs.CACHE_ENABLED)).thenReturn(false);

    store = EntityStoreFactory.createEntityStore(config);
    store.initialize(config);
    idGenerator = RandomIdGenerator.INSTANCE;

    AuditInfo audit = AuditInfo.builder().withCreator("test").withCreateTime(Instant.now()).build();
    store.put(
        BaseMetalake.builder()
            .withId(idGenerator.nextId())
            .withName(METALAKE)
            .withVersion(SchemaVersion.V_0_1)
            .withAuditInfo(audit)
            .build(),
        false);
    store.put(
        CatalogEntity.builder()
            .withId(idGenerator.nextId())
            .withName(CATALOG)
            .withNamespace(Namespace.of(METALAKE))
            .withProvider("flink")
            .withType(Catalog.Type.RELATIONAL)
            .withAuditInfo(audit)
            .build(),
        false);
    FieldUtils.writeField(GravitinoEnv.getInstance(), "config", config, true);

    ops = new FlinkCatalogOperations(store, idGenerator);
  }

  @AfterAll
  public static void tearDown() throws IOException {
    ops.close();
    store.close();
    FileUtils.deleteDirectory(new File(STORE_PATH));
  }

  @Test
  public void testConnectionIsANoOp() {
    Assertions.assertDoesNotThrow(() -> ops.testConnection(NameIdentifier.of(METALAKE, CATALOG)));
  }

  @Test
  public void testConnectorTableKeepsColumnsKeyAndOptions() {
    Namespace ns = newSchema();
    NameIdentifier ident = NameIdentifier.of(ns, "datagen_orders");
    Map<String, String> options =
        withId(
            ImmutableMap.of(
                "connector", "datagen",
                "number-of-rows", "5",
                "flink.computed.amount_x2", "`amount` * 2"));
    Column[] columns = {
      Column.of("order_id", Types.LongType.get(), null, false, false, null),
      Column.of("amount", Types.DecimalType.of(10, 2), "the amount", true, false, null)
    };
    Index[] pk = {Indexes.primary("PK_order_id", new String[][] {{"order_id"}})};

    ops.createTable(
        ident,
        columns,
        "datagen sample",
        options,
        new Transform[0],
        Distributions.NONE,
        new SortOrder[0],
        pk);

    Table loaded = ops.loadTable(ident);
    Assertions.assertEquals("datagen sample", loaded.comment());
    Assertions.assertEquals(
        Arrays.asList("order_id", "amount"),
        Arrays.stream(loaded.columns()).map(Column::name).collect(Collectors.toList()));
    Assertions.assertFalse(loaded.columns()[0].nullable());
    Assertions.assertEquals("datagen", loaded.properties().get("connector"));
    Assertions.assertEquals("`amount` * 2", loaded.properties().get("flink.computed.amount_x2"));
    Assertions.assertEquals(1, loaded.index().length);
    Assertions.assertEquals(Index.IndexType.PRIMARY_KEY, loaded.index()[0].type());
    Assertions.assertArrayEquals(new NameIdentifier[] {ident}, ops.listTables(ns));

    // A column added through Gravitino is part of the table (P6).
    Table altered =
        ops.alterTable(ident, TableChange.addColumn(new String[] {"note"}, Types.StringType.get()));
    Assertions.assertEquals(3, altered.columns().length);
  }

  @Test
  public void testViewCreateListLoad() {
    Namespace ns = newSchema();
    NameIdentifier ident = NameIdentifier.of(ns, "big_orders");
    View view = createView(ident, "SELECT * FROM `datagen_orders` WHERE `amount` > 10");

    Assertions.assertEquals("big_orders", view.name());
    Assertions.assertArrayEquals(new NameIdentifier[] {ident}, ops.listViews(ns));
    View loaded = ops.loadView(ident);
    Assertions.assertEquals("SELECT * FROM `datagen_orders` WHERE `amount` > 10", flinkSql(loaded));
    Assertions.assertThrows(ViewAlreadyExistsException.class, () -> createView(ident, "SELECT 1"));
    Assertions.assertThrows(
        NoSuchViewException.class, () -> ops.loadView(NameIdentifier.of(ns, "nope")));
  }

  @Test
  public void testAlterViewReplacesTheQuery() {
    Namespace ns = newSchema();
    NameIdentifier ident = NameIdentifier.of(ns, "v");
    createView(ident, "SELECT 1 AS `a`");

    View altered =
        ops.alterView(
            ident,
            ViewChange.replaceView(
                new Column[] {Column.of("b", Types.IntegerType.get())},
                new Representation[] {flink("SELECT 2 AS `b`")},
                null,
                null,
                "new comment"));

    Assertions.assertEquals("SELECT 2 AS `b`", flinkSql(altered));
    View loaded = ops.loadView(ident);
    Assertions.assertEquals("SELECT 2 AS `b`", flinkSql(loaded));
    Assertions.assertEquals("new comment", loaded.comment());
    Assertions.assertEquals("b", loaded.columns()[0].name());
  }

  @Test
  public void testAlterViewRenameAndProperties() {
    Namespace ns = newSchema();
    NameIdentifier ident = NameIdentifier.of(ns, "old_name");
    createView(ident, "SELECT 1");
    createView(NameIdentifier.of(ns, "taken"), "SELECT 2");

    View renamed =
        ops.alterView(
            ident, ViewChange.rename("new_name"), ViewChange.setProperty("owner-team", "data"));

    Assertions.assertEquals("new_name", renamed.name());
    Assertions.assertFalse(ops.viewExists(ident));
    View loaded = ops.loadView(NameIdentifier.of(ns, "new_name"));
    Assertions.assertEquals("data", loaded.properties().get("owner-team"));

    ops.alterView(NameIdentifier.of(ns, "new_name"), ViewChange.removeProperty("owner-team"));
    Assertions.assertNull(
        ops.loadView(NameIdentifier.of(ns, "new_name")).properties().get("owner-team"));

    Assertions.assertThrows(
        ViewAlreadyExistsException.class,
        () -> ops.alterView(NameIdentifier.of(ns, "new_name"), ViewChange.rename("taken")));
    Assertions.assertThrows(
        NoSuchViewException.class,
        () -> ops.alterView(NameIdentifier.of(ns, "missing"), ViewChange.rename("x")));
  }

  @Test
  public void testDropSchemaWithTablesAndViews() {
    Namespace ns = newSchema();
    NameIdentifier schema = NameIdentifier.of(METALAKE, CATALOG, ns.level(2));
    ops.createTable(
        NameIdentifier.of(ns, "t"),
        new Column[] {Column.of("a", Types.IntegerType.get())},
        null,
        withId(ImmutableMap.of("connector", "datagen")),
        new Transform[0],
        Distributions.NONE,
        new SortOrder[0],
        new Index[0]);
    createView(NameIdentifier.of(ns, "v"), "SELECT 1");

    Assertions.assertThrows(NonEmptySchemaException.class, () -> ops.dropSchema(schema, false));
    Assertions.assertTrue(ops.dropSchema(schema, true));
    Assertions.assertFalse(ops.schemaExists(schema));
    Assertions.assertFalse(ops.dropSchema(schema, true));
  }

  @Test
  public void testDropView() {
    Namespace ns = newSchema();
    NameIdentifier ident = NameIdentifier.of(ns, "v");
    createView(ident, "SELECT 1");
    Assertions.assertTrue(ops.dropView(ident));
    Assertions.assertFalse(ops.dropView(ident));
    Assertions.assertEquals(Set.of(), Set.of(ops.listViews(ns)));
  }

  private static Namespace newSchema() {
    String name = "s_" + UUID.randomUUID().toString().replace("-", "").substring(0, 8);
    ops.createSchema(NameIdentifier.of(METALAKE, CATALOG, name), null, withId(ImmutableMap.of()));
    return Namespace.of(METALAKE, CATALOG, name);
  }

  private static View createView(NameIdentifier ident, String sql) {
    return ops.createView(
        ident,
        "a view",
        new Column[] {Column.of("a", Types.IntegerType.get())},
        new Representation[] {flink(sql)},
        null,
        null,
        withId(ImmutableMap.of()));
  }

  private static Representation flink(String sql) {
    return SQLRepresentation.builder().withDialect("flink").withSql(sql).build();
  }

  private static String flinkSql(View view) {
    return ((SQLRepresentation) view.representations()[0]).sql();
  }

  private static Map<String, String> withId(Map<String, String> properties) {
    return StringIdentifier.newPropertiesWithId(
        StringIdentifier.fromId(idGenerator.nextId()), properties);
  }
}
