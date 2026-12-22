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

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.Schema;
import org.apache.gravitino.SupportsSchemas;
import org.apache.gravitino.exceptions.NoSuchSchemaException;
import org.apache.gravitino.exceptions.NoSuchTableException;
import org.apache.gravitino.exceptions.NoSuchViewException;
import org.apache.gravitino.exceptions.TableAlreadyExistsException;
import org.apache.gravitino.exceptions.ViewAlreadyExistsException;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.Representation;
import org.apache.gravitino.rel.Table;
import org.apache.gravitino.rel.TableCatalog;
import org.apache.gravitino.rel.TableChange;
import org.apache.gravitino.rel.View;
import org.apache.gravitino.rel.ViewCatalog;
import org.apache.gravitino.rel.ViewChange;
import org.apache.gravitino.rel.expressions.distributions.Distributions;
import org.apache.gravitino.rel.expressions.transforms.Transform;
import org.apache.gravitino.rel.indexes.Index;

/**
 * An in-memory stand-in for a Gravitino {@code flink} catalog as the client sees it: schemas,
 * tables (columns, comment, properties, partitioning, indexes) and views, kept as given.
 */
final class InMemoryGravitinoCatalog {

  final Map<String, Map<String, Table>> tables = new LinkedHashMap<>();
  final Map<String, Map<String, View>> views = new LinkedHashMap<>();
  final List<ViewChange[]> viewChanges = new ArrayList<>();
  final Catalog catalog = mock(Catalog.class);

  InMemoryGravitinoCatalog(String... schemas) {
    for (String s : schemas) {
      tables.put(s, new LinkedHashMap<>());
      views.put(s, new LinkedHashMap<>());
    }
    SupportsSchemas schemaOps = mock(SupportsSchemas.class);
    TableCatalog tableOps = mock(TableCatalog.class);
    ViewCatalog viewOps = mock(ViewCatalog.class);
    when(catalog.asSchemas()).thenReturn(schemaOps);
    when(catalog.asTableCatalog()).thenReturn(tableOps);
    when(catalog.asViewCatalog()).thenReturn(viewOps);
    when(catalog.name()).thenReturn("flink_s");

    when(schemaOps.listSchemas()).thenAnswer(inv -> tables.keySet().toArray(new String[0]));
    when(schemaOps.schemaExists(anyString()))
        .thenAnswer(inv -> tables.containsKey(inv.<String>getArgument(0)));
    when(schemaOps.loadSchema(anyString()))
        .thenAnswer(
            inv -> {
              String name = inv.getArgument(0);
              if (!tables.containsKey(name)) {
                throw new NoSuchSchemaException("no schema %s", name);
              }
              Schema schema = mock(Schema.class);
              when(schema.name()).thenReturn(name);
              when(schema.properties()).thenReturn(new HashMap<>());
              return schema;
            });

    when(tableOps.listTables(any()))
        .thenAnswer(
            inv -> {
              String schema = inv.<Namespace>getArgument(0).level(0);
              return schemaTables(schema).keySet().stream()
                  .map(t -> NameIdentifier.of(schema, t))
                  .toArray(NameIdentifier[]::new);
            });
    when(tableOps.loadTable(any()))
        .thenAnswer(
            inv -> {
              NameIdentifier id = inv.getArgument(0);
              Table t = schemaTables(id.namespace().level(0)).get(id.name());
              if (t == null) {
                throw new NoSuchTableException("no table %s", id);
              }
              return t;
            });
    when(tableOps.tableExists(any()))
        .thenAnswer(
            inv -> {
              NameIdentifier id = inv.getArgument(0);
              Map<String, Table> ts = tables.get(id.namespace().level(0));
              return ts != null && ts.containsKey(id.name());
            });
    when(tableOps.createTable(any(), any(), any(), any(), any(), any(), any(), any()))
        .thenAnswer(
            inv -> {
              NameIdentifier id = inv.getArgument(0);
              Map<String, Table> ts = schemaTables(id.namespace().level(0));
              if (ts.containsKey(id.name())) {
                throw new TableAlreadyExistsException("exists %s", id);
              }
              Table t =
                  table(
                      id.name(),
                      inv.getArgument(1),
                      inv.getArgument(2),
                      inv.getArgument(3),
                      inv.getArgument(4),
                      inv.getArgument(7));
              ts.put(id.name(), t);
              return t;
            });

    // Only renames reach alterTable here (renameTable tries a table first, then a view).
    when(tableOps.alterTable(any(), any(TableChange[].class)))
        .thenAnswer(
            inv -> {
              NameIdentifier id = inv.getArgument(0);
              Map<String, Table> ts = schemaTables(id.namespace().level(0));
              Table t = ts.get(id.name());
              if (t == null) {
                throw new NoSuchTableException("no table %s", id);
              }
              TableChange change = inv.getArgument(1);
              String newName = ((TableChange.RenameTable) change).getNewName();
              Table renamed =
                  table(
                      newName,
                      t.columns(),
                      t.comment(),
                      t.properties(),
                      t.partitioning(),
                      t.index());
              ts.remove(id.name());
              ts.put(newName, renamed);
              return renamed;
            });

    when(viewOps.listViews(any()))
        .thenAnswer(
            inv -> {
              String schema = inv.<Namespace>getArgument(0).level(0);
              return schemaViews(schema).keySet().stream()
                  .map(v -> NameIdentifier.of(schema, v))
                  .toArray(NameIdentifier[]::new);
            });
    when(viewOps.loadView(any()))
        .thenAnswer(
            inv -> {
              NameIdentifier id = inv.getArgument(0);
              View v = schemaViews(id.namespace().level(0)).get(id.name());
              if (v == null) {
                throw new NoSuchViewException("no view %s", id);
              }
              return v;
            });
    when(viewOps.viewExists(any()))
        .thenAnswer(
            inv -> {
              NameIdentifier id = inv.getArgument(0);
              Map<String, View> vs = views.get(id.namespace().level(0));
              return vs != null && vs.containsKey(id.name());
            });
    when(viewOps.createView(any(), any(), any(), any(), any(), any(), any()))
        .thenAnswer(
            inv -> {
              NameIdentifier id = inv.getArgument(0);
              Map<String, View> vs = schemaViews(id.namespace().level(0));
              if (vs.containsKey(id.name())) {
                throw new ViewAlreadyExistsException("exists %s", id);
              }
              View v = view(id.name(), inv.getArgument(1), inv.getArgument(2), inv.getArgument(3));
              vs.put(id.name(), v);
              return v;
            });
    when(viewOps.alterView(any(), any(ViewChange[].class)))
        .thenAnswer(
            inv -> {
              NameIdentifier id = inv.getArgument(0);
              Object[] raw = Arrays.copyOfRange(inv.getArguments(), 1, inv.getArguments().length);
              ViewChange[] changes =
                  Arrays.stream(raw)
                      .flatMap(
                          o ->
                              o instanceof ViewChange[]
                                  ? Arrays.stream((ViewChange[]) o)
                                  : Arrays.stream(new ViewChange[] {(ViewChange) o}))
                      .toArray(ViewChange[]::new);
              viewChanges.add(changes);
              Map<String, View> vs = schemaViews(id.namespace().level(0));
              View v = vs.get(id.name());
              if (v == null) {
                throw new NoSuchViewException("no view %s", id);
              }
              for (ViewChange c : changes) {
                if (c instanceof ViewChange.RenameView
                    && vs.containsKey(((ViewChange.RenameView) c).getNewName())) {
                  throw new ViewAlreadyExistsException("exists %s", c);
                }
              }
              String name = id.name();
              String comment = v.comment();
              Column[] columns = v.columns();
              Representation[] reps = v.representations();
              for (ViewChange c : changes) {
                if (c instanceof ViewChange.RenameView) {
                  name = ((ViewChange.RenameView) c).getNewName();
                } else if (c instanceof ViewChange.ReplaceView) {
                  ViewChange.ReplaceView r = (ViewChange.ReplaceView) c;
                  columns = r.getColumns();
                  reps = r.getRepresentations();
                  comment = r.getComment();
                }
              }
              View altered = view(name, comment, columns, reps);
              vs.remove(id.name());
              vs.put(name, altered);
              return altered;
            });
    when(viewOps.dropView(any()))
        .thenAnswer(
            inv -> {
              NameIdentifier id = inv.getArgument(0);
              return schemaViews(id.namespace().level(0)).remove(id.name()) != null;
            });
  }

  /** Adds a physical column as Gravitino's API would (P6: a column added outside Flink). */
  void addColumn(String schema, String table, Column column) {
    Table t = tables.get(schema).get(table);
    Column[] columns = Arrays.copyOf(t.columns(), t.columns().length + 1);
    columns[columns.length - 1] = column;
    tables
        .get(schema)
        .put(
            table, table(table, columns, t.comment(), t.properties(), t.partitioning(), t.index()));
  }

  private Map<String, Table> schemaTables(String schema) {
    Map<String, Table> ts = tables.get(schema);
    if (ts == null) {
      throw new NoSuchSchemaException("no schema %s", schema);
    }
    return ts;
  }

  private Map<String, View> schemaViews(String schema) {
    Map<String, View> vs = views.get(schema);
    if (vs == null) {
      throw new NoSuchSchemaException("no schema %s", schema);
    }
    return vs;
  }

  private static Table table(
      String name,
      Column[] columns,
      String comment,
      Map<String, String> properties,
      Transform[] partitioning,
      Index[] indexes) {
    Table t = mock(Table.class);
    when(t.name()).thenReturn(name);
    when(t.columns()).thenReturn(columns);
    when(t.comment()).thenReturn(comment);
    when(t.properties()).thenReturn(new HashMap<>(properties));
    when(t.partitioning()).thenReturn(partitioning == null ? new Transform[0] : partitioning);
    when(t.index()).thenReturn(indexes == null ? new Index[0] : indexes);
    when(t.distribution()).thenReturn(Distributions.NONE);
    return t;
  }

  private static View view(
      String name, String comment, Column[] columns, Representation[] representations) {
    View v = mock(View.class);
    when(v.name()).thenReturn(name);
    when(v.comment()).thenReturn(comment);
    when(v.columns()).thenReturn(columns);
    when(v.representations()).thenReturn(representations);
    when(v.properties()).thenReturn(new HashMap<>());
    when(v.sqlFor(anyString())).thenCallRealMethod();
    return v;
  }
}
