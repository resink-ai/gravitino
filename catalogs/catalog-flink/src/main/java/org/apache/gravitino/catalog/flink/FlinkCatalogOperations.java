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

import java.io.IOException;
import java.time.Instant;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.gravitino.Catalog;
import org.apache.gravitino.Entity;
import org.apache.gravitino.EntityAlreadyExistsException;
import org.apache.gravitino.EntityStore;
import org.apache.gravitino.GravitinoEnv;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.Namespace;
import org.apache.gravitino.Schema;
import org.apache.gravitino.SchemaChange;
import org.apache.gravitino.StringIdentifier;
import org.apache.gravitino.catalog.ManagedSchemaOperations;
import org.apache.gravitino.catalog.ManagedTableOperations;
import org.apache.gravitino.connector.CatalogInfo;
import org.apache.gravitino.connector.CatalogOperations;
import org.apache.gravitino.connector.HasPropertyMetadata;
import org.apache.gravitino.connector.SupportsSchemas;
import org.apache.gravitino.exceptions.NoSuchCatalogException;
import org.apache.gravitino.exceptions.NoSuchEntityException;
import org.apache.gravitino.exceptions.NoSuchSchemaException;
import org.apache.gravitino.exceptions.NoSuchTableException;
import org.apache.gravitino.exceptions.NoSuchViewException;
import org.apache.gravitino.exceptions.NonEmptySchemaException;
import org.apache.gravitino.exceptions.SchemaAlreadyExistsException;
import org.apache.gravitino.exceptions.TableAlreadyExistsException;
import org.apache.gravitino.exceptions.ViewAlreadyExistsException;
import org.apache.gravitino.meta.AuditInfo;
import org.apache.gravitino.meta.ViewEntity;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.Representation;
import org.apache.gravitino.rel.Table;
import org.apache.gravitino.rel.TableCatalog;
import org.apache.gravitino.rel.TableChange;
import org.apache.gravitino.rel.View;
import org.apache.gravitino.rel.ViewCatalog;
import org.apache.gravitino.rel.ViewChange;
import org.apache.gravitino.rel.expressions.distributions.Distribution;
import org.apache.gravitino.rel.expressions.sorts.SortOrder;
import org.apache.gravitino.rel.expressions.transforms.Transform;
import org.apache.gravitino.rel.indexes.Index;
import org.apache.gravitino.storage.IdGenerator;
import org.apache.gravitino.utils.PrincipalUtils;

/**
 * Schemas and tables go through Gravitino's managed operations (entity store only, no storage side
 * effect); views are kept as {@link ViewEntity} in the same store.
 */
public class FlinkCatalogOperations
    implements CatalogOperations, SupportsSchemas, TableCatalog, ViewCatalog {

  private final EntityStore store;
  private final IdGenerator idGenerator;
  private final ManagedSchemaOperations schemaOps;
  private final ManagedTableOperations tableOps;

  /** Uses the server's entity store and id generator. */
  public FlinkCatalogOperations() {
    this(GravitinoEnv.getInstance().entityStore(), GravitinoEnv.getInstance().idGenerator());
  }

  /**
   * Uses the given entity store and id generator.
   *
   * @param store the entity store
   * @param idGenerator the id generator
   */
  public FlinkCatalogOperations(EntityStore store, IdGenerator idGenerator) {
    this.store = store;
    this.idGenerator = idGenerator;
    this.schemaOps =
        new ManagedSchemaOperations() {
          @Override
          protected EntityStore store() {
            return store;
          }
        };
    this.tableOps =
        new ManagedTableOperations() {
          @Override
          protected EntityStore store() {
            return store;
          }

          @Override
          protected SupportsSchemas schemas() {
            return schemaOps;
          }

          @Override
          protected IdGenerator idGenerator() {
            return idGenerator;
          }
        };
  }

  @Override
  public void initialize(
      Map<String, String> config, CatalogInfo info, HasPropertyMetadata propertiesMetadata) {}

  @Override
  public void close() {}

  @Override
  public void testConnection(
      NameIdentifier catalogIdent,
      Catalog.Type type,
      String provider,
      String comment,
      Map<String, String> properties) {
    // Nothing outside Gravitino to reach.
  }

  @Override
  public void testConnection(NameIdentifier catalogIdent) {
    // Nothing outside Gravitino to reach.
  }

  // ---- schemas ----
  @Override
  public NameIdentifier[] listSchemas(Namespace namespace) throws NoSuchCatalogException {
    return schemaOps.listSchemas(namespace);
  }

  @Override
  public Schema createSchema(NameIdentifier ident, String comment, Map<String, String> properties)
      throws NoSuchCatalogException, SchemaAlreadyExistsException {
    return schemaOps.createSchema(ident, comment, properties);
  }

  @Override
  public Schema loadSchema(NameIdentifier ident) throws NoSuchSchemaException {
    return schemaOps.loadSchema(ident);
  }

  @Override
  public Schema alterSchema(NameIdentifier ident, SchemaChange... changes)
      throws NoSuchSchemaException {
    return schemaOps.alterSchema(ident, changes);
  }

  @Override
  public boolean dropSchema(NameIdentifier ident, boolean cascade) throws NonEmptySchemaException {
    Namespace ns =
        Namespace.of(ident.namespace().level(0), ident.namespace().level(1), ident.name());
    try {
      NameIdentifier[] tables = tableOps.listTables(ns);
      NameIdentifier[] views = listViews(ns);
      if (!cascade && (tables.length > 0 || views.length > 0)) {
        throw new NonEmptySchemaException("Schema %s is not empty", ident);
      }
      for (NameIdentifier t : tables) {
        tableOps.dropTable(t);
      }
      for (NameIdentifier v : views) {
        dropView(v);
      }
    } catch (NoSuchSchemaException e) {
      return false;
    }
    return schemaOps.dropSchema(ident, cascade);
  }

  // ---- tables: columns, key, comment and the connector options as properties ----
  @Override
  public NameIdentifier[] listTables(Namespace namespace) throws NoSuchSchemaException {
    return tableOps.listTables(namespace);
  }

  @Override
  public Table loadTable(NameIdentifier ident) throws NoSuchTableException {
    return tableOps.loadTable(ident);
  }

  @Override
  public Table createTable(
      NameIdentifier ident,
      Column[] columns,
      String comment,
      Map<String, String> properties,
      Transform[] partitions,
      Distribution distribution,
      SortOrder[] sortOrders,
      Index[] indexes)
      throws NoSuchSchemaException, TableAlreadyExistsException {
    return tableOps.createTable(
        ident, columns, comment, properties, partitions, distribution, sortOrders, indexes);
  }

  @Override
  public Table alterTable(NameIdentifier ident, TableChange... changes)
      throws NoSuchTableException {
    return tableOps.alterTable(ident, changes);
  }

  @Override
  public boolean dropTable(NameIdentifier ident) {
    return tableOps.dropTable(ident);
  }

  // ---- views: a ViewEntity (columns, SQL per dialect, properties) ----
  @Override
  public NameIdentifier[] listViews(Namespace namespace) throws NoSuchSchemaException {
    try {
      List<ViewEntity> views = store.list(namespace, ViewEntity.class, Entity.EntityType.VIEW);
      return views.stream()
          .map(v -> NameIdentifier.of(namespace, v.name()))
          .toArray(NameIdentifier[]::new);
    } catch (NoSuchEntityException e) {
      throw new NoSuchSchemaException(e, "Schema %s does not exist", namespace);
    } catch (IOException e) {
      throw new RuntimeException("Failed to list views in " + namespace, e);
    }
  }

  @Override
  public View loadView(NameIdentifier ident) throws NoSuchViewException {
    try {
      return store.get(ident, Entity.EntityType.VIEW, ViewEntity.class);
    } catch (NoSuchEntityException e) {
      throw new NoSuchViewException(e, "View %s does not exist", ident);
    } catch (IOException e) {
      throw new RuntimeException("Failed to load view " + ident, e);
    }
  }

  @Override
  public View createView(
      NameIdentifier ident,
      String comment,
      Column[] columns,
      Representation[] representations,
      String defaultCatalog,
      String defaultSchema,
      Map<String, String> properties)
      throws NoSuchSchemaException, ViewAlreadyExistsException {
    StringIdentifier sid = StringIdentifier.fromProperties(properties);
    long id = sid != null ? sid.id() : idGenerator.nextId();
    ViewEntity view =
        ViewEntity.builder()
            .withId(id)
            .withName(ident.name())
            .withNamespace(ident.namespace())
            .withComment(comment)
            .withColumns(columns == null ? new Column[0] : columns)
            .withRepresentations(representations)
            .withDefaultCatalog(defaultCatalog)
            .withDefaultSchema(defaultSchema)
            .withProperties(properties == null ? Collections.emptyMap() : properties)
            .withAuditInfo(
                AuditInfo.builder()
                    .withCreator(PrincipalUtils.getCurrentPrincipal().getName())
                    .withCreateTime(Instant.now())
                    .build())
            .build();
    try {
      store.put(view, false);
    } catch (NoSuchEntityException e) {
      throw new NoSuchSchemaException(e, "Schema %s does not exist", ident.namespace());
    } catch (EntityAlreadyExistsException e) {
      throw new ViewAlreadyExistsException(e, "View %s already exists", ident);
    } catch (IOException e) {
      throw new RuntimeException("Failed to create view " + ident, e);
    }
    return view;
  }

  /**
   * Applies rename, property and replace changes to a stored view. The Flink connector uses replace
   * for {@code ALTER VIEW ... AS} and rename for {@code ALTER VIEW ... RENAME TO}.
   */
  @Override
  public View alterView(NameIdentifier ident, ViewChange... changes)
      throws NoSuchViewException, IllegalArgumentException {
    NameIdentifier target = ident;
    for (ViewChange change : changes) {
      if (change instanceof ViewChange.RenameView) {
        target =
            NameIdentifier.of(ident.namespace(), ((ViewChange.RenameView) change).getNewName());
      } else if (!(change instanceof ViewChange.SetProperty
          || change instanceof ViewChange.RemoveProperty
          || change instanceof ViewChange.ReplaceView)) {
        throw new IllegalArgumentException("Unsupported view change: " + change);
      }
    }
    if (!target.equals(ident) && viewExists(target)) {
      throw new ViewAlreadyExistsException("Cannot rename view %s to %s: it exists", ident, target);
    }
    try {
      return store.update(
          ident, ViewEntity.class, Entity.EntityType.VIEW, view -> applyChanges(view, changes));
    } catch (NoSuchEntityException e) {
      throw new NoSuchViewException(e, "View %s does not exist", ident);
    } catch (EntityAlreadyExistsException e) {
      throw new ViewAlreadyExistsException(
          e, "Cannot rename view %s to %s: it exists", ident, target);
    } catch (IOException e) {
      throw new RuntimeException("Failed to alter view " + ident, e);
    }
  }

  @Override
  public boolean dropView(NameIdentifier ident) {
    try {
      return store.delete(ident, Entity.EntityType.VIEW);
    } catch (NoSuchEntityException e) {
      return false;
    } catch (IOException e) {
      throw new RuntimeException("Failed to drop view " + ident, e);
    }
  }

  private static ViewEntity applyChanges(ViewEntity current, ViewChange... changes) {
    String name = current.name();
    String comment = current.comment();
    Column[] columns = current.columns();
    Representation[] representations = current.representations();
    String defaultCatalog = current.defaultCatalog();
    String defaultSchema = current.defaultSchema();
    Map<String, String> properties =
        current.properties() == null ? new HashMap<>() : new HashMap<>(current.properties());
    for (ViewChange change : changes) {
      if (change instanceof ViewChange.RenameView) {
        name = ((ViewChange.RenameView) change).getNewName();
      } else if (change instanceof ViewChange.SetProperty) {
        ViewChange.SetProperty set = (ViewChange.SetProperty) change;
        properties.put(set.getProperty(), set.getValue());
      } else if (change instanceof ViewChange.RemoveProperty) {
        properties.remove(((ViewChange.RemoveProperty) change).getProperty());
      } else if (change instanceof ViewChange.ReplaceView) {
        ViewChange.ReplaceView replace = (ViewChange.ReplaceView) change;
        columns = replace.getColumns();
        representations = replace.getRepresentations();
        defaultCatalog = replace.getDefaultCatalog();
        defaultSchema = replace.getDefaultSchema();
        comment = replace.getComment();
      }
    }
    return ViewEntity.builder()
        .withId(current.id())
        .withName(name)
        .withNamespace(current.namespace())
        .withComment(comment)
        .withColumns(columns)
        .withRepresentations(representations)
        .withDefaultCatalog(defaultCatalog)
        .withDefaultSchema(defaultSchema)
        .withProperties(properties)
        .withAuditInfo(
            AuditInfo.builder()
                .withCreator(current.auditInfo().creator())
                .withCreateTime(current.auditInfo().createTime())
                .withLastModifier(PrincipalUtils.getCurrentPrincipal().getName())
                .withLastModifiedTime(Instant.now())
                .build())
        .build();
  }
}
