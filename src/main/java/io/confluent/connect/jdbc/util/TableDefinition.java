/*
 * Copyright 2018 Confluent Inc.
 *
 * Licensed under the Confluent Community License (the "License"); you may not use
 * this file except in compliance with the License.  You may obtain a copy of the
 * License at
 *
 * http://www.confluent.io/confluent-community-license
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OF ANY KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations under the License.
 */

package io.confluent.connect.jdbc.util;

import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * A description of a table.
 */
public class TableDefinition {
  private final TableId id;
  private final Map<String, ColumnDefinition> columnsByName = new LinkedHashMap<>();
  private final Map<String, String> pkColumnNames = new LinkedHashMap<>();
  private final TableType type;
  private final boolean placeholder;
  private final boolean template;

  /**
   * Create a placeholder TableDefinition that indicates a table exists but metadata
   * has not yet been fetched. Used for cache pre-warming.
   */
  public static TableDefinition placeholder(TableId id) {
    return new TableDefinition(id, true, false);
  }

  /**
   * Private constructor for creating placeholder or template instances.
   */
  private TableDefinition(TableId id, boolean placeholder, boolean template) {
    this.id = id;
    this.type = TableType.TABLE;
    this.placeholder = placeholder;
    this.template = template;
  }

  /**
   * Private constructor for creating template-based instances with columns.
   */
  private TableDefinition(
      TableId id,
      Map<String, ColumnDefinition> columnsByName,
      Map<String, String> pkColumnNames,
      TableType type,
      boolean template
  ) {
    this.id = id;
    this.type = type;
    this.placeholder = false;
    this.template = template;
    this.columnsByName.putAll(columnsByName);
    this.pkColumnNames.putAll(pkColumnNames);
  }

  public TableDefinition(
      TableId id,
      Iterable<ColumnDefinition> columns
  ) {
    this(id, columns, TableType.TABLE);
  }

  public TableDefinition(
      TableId id,
      Iterable<ColumnDefinition> columns,
      TableType type
  ) {
    this.id = id;
    this.type = Objects.requireNonNull(type);
    this.placeholder = false;
    this.template = false;
    for (ColumnDefinition defn : columns) {
      String columnName = defn.id().name();
      columnsByName.put(
          columnName,
          defn.forTable(this.id)
      );
      if (defn.isPrimaryKey()) {
        this.pkColumnNames.put(
            columnName,
            columnName
        );
      }
    }
  }

  /**
   * Returns true if this is a placeholder definition (table exists but full metadata not loaded).
   */
  public boolean isPlaceholder() {
    return placeholder;
  }

  /**
   * Returns true if this is a template-based definition (derived from another schema's table).
   */
  public boolean isTemplate() {
    return template;
  }

  /**
   * Create a new TableDefinition with the same columns but for a different table ID.
   * The resulting definition is marked as template-based.
   * Used when applying a template from one schema to another schema's table.
   *
   * @param newTableId the new table ID to use
   * @return a new TableDefinition with the same columns but different table ID
   */
  public TableDefinition forTableId(TableId newTableId) {
    if (this.id.equals(newTableId)) {
      return this;
    }
    // Create new column definitions with the new table ID
    Map<String, ColumnDefinition> newColumnsByName = new LinkedHashMap<>();
    for (Map.Entry<String, ColumnDefinition> entry : this.columnsByName.entrySet()) {
      ColumnDefinition newColDef = entry.getValue().forTable(newTableId);
      newColumnsByName.put(entry.getKey(), newColDef);
    }
    return new TableDefinition(newTableId, newColumnsByName, this.pkColumnNames, this.type, true);
  }

  public TableId id() {
    return id;
  }

  public TableType type() {
    return type;
  }

  public int columnCount() {
    return columnsByName.size();
  }

  public ColumnDefinition definitionForColumn(String name) {
    return columnsByName.get(name);
  }

  public Collection<ColumnDefinition> definitionsForColumns() {
    return columnsByName.values();
  }

  public Collection<String> primaryKeyColumnNames() {
    return pkColumnNames.values();
  }

  public Set<String> columnNames() {
    return columnsByName.keySet();
  }

  @Override
  public int hashCode() {
    return id.hashCode();
  }

  @Override
  public boolean equals(Object obj) {
    if (obj == null) {
      return true;
    }
    if (obj instanceof TableDefinition) {
      TableDefinition that = (TableDefinition) obj;
      return Objects.equals(this.id(), that.id())
             && Objects.equals(this.type(), that.type())
             && Objects.equals(this.definitionsForColumns(), that.definitionsForColumns());
    }
    return false;
  }

  @Override
  public String toString() {
    return String.format(
        "Table{name='%s', type=%s columns=%s}",
        id,
        type,
        definitionsForColumns()
    );
  }
}
