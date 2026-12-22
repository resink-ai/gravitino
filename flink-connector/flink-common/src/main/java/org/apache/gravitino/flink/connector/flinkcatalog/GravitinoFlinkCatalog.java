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

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Consumer;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.catalog.AbstractCatalog;
import org.apache.flink.table.catalog.CatalogBaseTable;
import org.apache.flink.table.catalog.CatalogPartitionSpec;
import org.apache.flink.table.catalog.CatalogTable;
import org.apache.flink.table.catalog.Column.ComputedColumn;
import org.apache.flink.table.catalog.Column.MetadataColumn;
import org.apache.flink.table.catalog.GenericInMemoryCatalog;
import org.apache.flink.table.catalog.ObjectPath;
import org.apache.flink.table.catalog.ResolvedCatalogTable;
import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.table.catalog.UniqueConstraint;
import org.apache.flink.table.catalog.WatermarkSpec;
import org.apache.flink.table.catalog.exceptions.CatalogException;
import org.apache.flink.table.catalog.exceptions.DatabaseNotExistException;
import org.apache.flink.table.catalog.exceptions.TableAlreadyExistException;
import org.apache.flink.table.catalog.stats.CatalogColumnStatistics;
import org.apache.flink.table.catalog.stats.CatalogTableStatistics;
import org.apache.flink.table.factories.CatalogFactory;
import org.apache.flink.table.types.DataType;
import org.apache.gravitino.NameIdentifier;
import org.apache.gravitino.exceptions.NoSuchSchemaException;
import org.apache.gravitino.exceptions.TableAlreadyExistsException;
import org.apache.gravitino.flink.connector.DefaultPartitionConverter;
import org.apache.gravitino.flink.connector.catalog.BaseCatalog;
import org.apache.gravitino.rel.Column;
import org.apache.gravitino.rel.Table;
import org.apache.gravitino.rel.expressions.distributions.Distributions;
import org.apache.gravitino.rel.expressions.sorts.SortOrder;
import org.apache.gravitino.rel.indexes.Index;
import org.apache.gravitino.rel.indexes.Indexes;

/**
 * A Flink catalog over the resink fork's Gravitino provider {@code flink}.
 *
 * <p>A connector table is stored as: physical columns as Gravitino columns (types, nullability,
 * comments), the primary key as a Gravitino index, the connector options verbatim as properties,
 * and what Gravitino's column model cannot hold as reserved {@code flink.*} properties:
 *
 * <ul>
 *   <li>{@code flink.watermark.rowtime} and {@code flink.watermark.expr}
 *   <li>{@code flink.computed.<column>} = expression
 *   <li>{@code flink.metadata.<column>} = {@code <type>|<metadata key or empty>|<virtual>}
 *   <li>{@code flink.position.<column>} = the position of a computed or metadata column in the
 *       table, so the original column order comes back
 * </ul>
 *
 * Views go through {@link BaseCatalog}'s Gravitino view support (SQL in the {@code flink} dialect),
 * and are listed by {@link #listTables(String)} as Flink's catalog contract asks.
 */
public abstract class GravitinoFlinkCatalog extends BaseCatalog {

  static final String WATERMARK_ROWTIME = "flink.watermark.rowtime";
  static final String WATERMARK_EXPR = "flink.watermark.expr";
  static final String COMPUTED_PREFIX = "flink.computed.";
  static final String METADATA_PREFIX = "flink.metadata.";
  static final String POSITION_PREFIX = "flink.position.";

  private final AbstractCatalog inMemory;

  /**
   * Creates the catalog.
   *
   * @param context the factory context
   */
  protected GravitinoFlinkCatalog(CatalogFactory.Context context) {
    super(
        context.getName(),
        new HashMap<>(context.getOptions()),
        "default",
        FlinkCatalogPropertiesConverter.INSTANCE,
        DefaultPartitionConverter.INSTANCE);
    // Partitions, functions and statistics are not stored; an in-memory catalog answers them.
    this.inMemory = new GenericInMemoryCatalog(context.getName() + "-unused", "default");
  }

  @Override
  protected AbstractCatalog realCatalog() {
    return inMemory;
  }

  /** Tables and views, as Flink's {@code Catalog#listTables} contract asks. */
  @Override
  public List<String> listTables(String databaseName)
      throws DatabaseNotExistException, CatalogException {
    Set<String> names = new LinkedHashSet<>(super.listTables(databaseName));
    names.addAll(listViews(databaseName));
    return new ArrayList<>(names);
  }

  @Override
  public CatalogTableStatistics getTableStatistics(ObjectPath tablePath) {
    return CatalogTableStatistics.UNKNOWN;
  }

  @Override
  public CatalogColumnStatistics getTableColumnStatistics(ObjectPath tablePath) {
    return CatalogColumnStatistics.UNKNOWN;
  }

  @Override
  public CatalogTableStatistics getPartitionStatistics(
      ObjectPath tablePath, CatalogPartitionSpec partitionSpec) {
    return CatalogTableStatistics.UNKNOWN;
  }

  @Override
  public CatalogColumnStatistics getPartitionColumnStatistics(
      ObjectPath tablePath, CatalogPartitionSpec partitionSpec) {
    return CatalogColumnStatistics.UNKNOWN;
  }

  // BaseCatalog refuses watermarks and computed or metadata columns for non-Hive catalogs; this
  // catalog stores them as reserved properties instead.
  @Override
  public void createTable(ObjectPath tablePath, CatalogBaseTable table, boolean ignoreIfExists)
      throws TableAlreadyExistException, DatabaseNotExistException, CatalogException {
    if (table.getTableKind() != CatalogBaseTable.TableKind.TABLE) {
      super.createTable(tablePath, table, ignoreIfExists); // views
      return;
    }
    if (!(table instanceof ResolvedCatalogTable)) {
      throw new CatalogException("Expected a resolved table, got " + table.getClass().getName());
    }
    ResolvedCatalogTable resolved = (ResolvedCatalogTable) table;
    ResolvedSchema schema = resolved.getResolvedSchema();
    Map<String, String> properties = new HashMap<>(resolved.getOptions());
    List<Column> physical = new ArrayList<>();
    List<org.apache.flink.table.catalog.Column> columns = schema.getColumns();
    for (int i = 0; i < columns.size(); i++) {
      org.apache.flink.table.catalog.Column c = columns.get(i);
      if (c instanceof ComputedColumn) {
        properties.put(
            COMPUTED_PREFIX + c.getName(),
            ((ComputedColumn) c).getExpression().asSerializableString());
        properties.put(POSITION_PREFIX + c.getName(), String.valueOf(i));
      } else if (c instanceof MetadataColumn) {
        MetadataColumn m = (MetadataColumn) c;
        properties.put(
            METADATA_PREFIX + c.getName(),
            m.getDataType().getLogicalType().asSerializableString()
                + "|"
                + m.getMetadataKey().orElse("")
                + "|"
                + m.isVirtual());
        properties.put(POSITION_PREFIX + c.getName(), String.valueOf(i));
      } else {
        physical.add(
            Column.of(
                c.getName(),
                toGravitinoType(c.getDataType().getLogicalType()),
                c.getComment().orElse(null),
                c.getDataType().getLogicalType().isNullable(),
                false,
                null));
      }
    }
    List<WatermarkSpec> watermarks = schema.getWatermarkSpecs();
    if (!watermarks.isEmpty()) {
      properties.put(WATERMARK_ROWTIME, watermarks.get(0).getRowtimeAttribute());
      properties.put(
          WATERMARK_EXPR, watermarks.get(0).getWatermarkExpression().asSerializableString());
    }
    Index[] indexes = new Index[0];
    Optional<UniqueConstraint> pk = schema.getPrimaryKey();
    if (pk.isPresent()) {
      String[][] fields =
          pk.get().getColumns().stream().map(n -> new String[] {n}).toArray(String[][]::new);
      indexes = new Index[] {Indexes.primary(pk.get().getName(), fields)};
    }
    try {
      catalog()
          .asTableCatalog()
          .createTable(
              NameIdentifier.of(tablePath.getDatabaseName(), tablePath.getObjectName()),
              physical.toArray(new Column[0]),
              table.getComment(),
              properties,
              DefaultPartitionConverter.INSTANCE.toGravitinoPartitions(resolved.getPartitionKeys()),
              Distributions.NONE,
              new SortOrder[0],
              indexes);
    } catch (NoSuchSchemaException e) {
      throw new DatabaseNotExistException(getName(), tablePath.getDatabaseName(), e);
    } catch (TableAlreadyExistsException e) {
      if (!ignoreIfExists) {
        throw new TableAlreadyExistException(getName(), tablePath, e);
      }
    } catch (RuntimeException e) {
      throw new CatalogException(e);
    }
  }

  @Override
  protected CatalogBaseTable toFlinkTable(Table table, ObjectPath tablePath) {
    // Physical columns in Gravitino's order; computed and metadata columns go back to the
    // positions they had (a column added through Gravitino comes after them).
    List<Consumer<Schema.Builder>> ordered = new ArrayList<>();
    for (Column column : table.columns()) {
      DataType type = toFlinkType(column.dataType());
      DataType flinkType = column.nullable() ? type.nullable() : type.notNull();
      ordered.add(b -> b.column(column.name(), flinkType).withComment(column.comment()));
    }
    List<PositionedColumn> extra = new ArrayList<>();
    Map<String, String> options = new HashMap<>();
    String rowtime = null;
    String watermark = null;
    Map<String, String> properties = table.properties();
    for (Map.Entry<String, String> e : properties.entrySet()) {
      String k = e.getKey();
      if (k.startsWith(COMPUTED_PREFIX)) {
        String name = k.substring(COMPUTED_PREFIX.length());
        String expression = e.getValue();
        extra.add(
            new PositionedColumn(
                position(properties, name), name, b -> b.columnByExpression(name, expression)));
      } else if (k.startsWith(METADATA_PREFIX)) {
        String name = k.substring(METADATA_PREFIX.length());
        String[] parts = e.getValue().split("\\|", -1);
        extra.add(
            new PositionedColumn(
                position(properties, name),
                name,
                b ->
                    b.columnByMetadata(
                        name,
                        DataTypes.of(parts[0]),
                        parts[1].isEmpty() ? null : parts[1],
                        Boolean.parseBoolean(parts[2]))));
      } else if (k.equals(WATERMARK_ROWTIME)) {
        rowtime = e.getValue();
      } else if (k.equals(WATERMARK_EXPR)) {
        watermark = e.getValue();
      } else if (!k.startsWith(POSITION_PREFIX)) {
        options.put(k, e.getValue());
      }
    }
    extra.sort(
        Comparator.comparingInt((PositionedColumn c) -> c.position).thenComparing(c -> c.name));
    for (PositionedColumn c : extra) {
      ordered.add(Math.min(c.position, ordered.size()), c.adder);
    }
    Schema.Builder builder = Schema.newBuilder();
    ordered.forEach(adder -> adder.accept(builder));
    if (rowtime != null && watermark != null) {
      builder.watermark(rowtime, watermark);
    }
    for (Index index : table.index()) {
      if (index.type() == Index.IndexType.PRIMARY_KEY) {
        List<String> cols = new ArrayList<>();
        for (String[] f : index.fieldNames()) {
          cols.add(f[0]);
        }
        if (index.name() != null) {
          builder.primaryKeyNamed(index.name(), cols);
        } else {
          builder.primaryKey(cols);
        }
      }
    }
    List<String> partitionKeys =
        DefaultPartitionConverter.INSTANCE.toFlinkPartitionKeys(table.partitioning());
    CatalogTable flinkTable =
        newCatalogTable(builder.build(), table.comment(), partitionKeys, options);
    return flinkTable;
  }

  // A table written before positions were stored puts its computed and metadata columns last.
  private static int position(Map<String, String> properties, String column) {
    String value = properties.get(POSITION_PREFIX + column);
    if (value == null) {
      return Integer.MAX_VALUE;
    }
    try {
      return Integer.parseInt(value);
    } catch (NumberFormatException e) {
      return Integer.MAX_VALUE;
    }
  }

  private static final class PositionedColumn {
    private final int position;
    private final String name;
    private final Consumer<Schema.Builder> adder;

    private PositionedColumn(int position, String name, Consumer<Schema.Builder> adder) {
      this.position = position;
      this.name = name;
      this.adder = adder;
    }
  }
}
