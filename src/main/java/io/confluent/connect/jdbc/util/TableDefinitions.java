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

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import io.confluent.connect.jdbc.dialect.DatabaseDialect;

/**
 * A cache of {@link TableDefinition} objects that is shared across all task instances
 * within the same JVM. This dramatically reduces database metadata queries when running
 * with many tasks and high-cardinality schemas.
 *
 * <p>The cache is keyed by connector name to allow isolation between different connectors
 * running on the same Kafka Connect worker.
 *
 * <p>Supports template-based caching where column definitions are fetched once per unique
 * table name and reused across all schemas with the same table name.
 */
public class TableDefinitions {

  private static final Logger log = LoggerFactory.getLogger(TableDefinitions.class);

  // STATIC shared cache across all task instances, keyed by connector name
  private static final Map<String, ConcurrentHashMap<TableId, TableDefinition>> connectorCaches =
      new ConcurrentHashMap<>();

  // Template definitions: one per unique table name, keyed by connector name then table name
  private static final Map<String, ConcurrentHashMap<String, TableDefinition>> connectorTemplates =
      new ConcurrentHashMap<>();

  // Tables needing actual DB fetch (after INSERT failure), keyed by connector name
  private static final Map<String, Set<TableId>> connectorNeedsRefresh =
      new ConcurrentHashMap<>();

  // Track which connectors have been pre-warmed
  private static final Set<String> prewarmedConnectors = ConcurrentHashMap.newKeySet();

  private final DatabaseDialect dialect;
  private final String connectorName;
  private final ConcurrentHashMap<TableId, TableDefinition> cache;
  private final ConcurrentHashMap<String, TableDefinition> templates;
  private final Set<TableId> needsRefresh;

  /**
   * Create an instance that uses the specified database dialect with cache isolation
   * by connector name.
   *
   * @param dialect       the database dialect; may not be null
   * @param connectorName the connector name for cache isolation; may be null (uses "default")
   */
  public TableDefinitions(DatabaseDialect dialect, String connectorName) {
    this.dialect = dialect;
    this.connectorName = connectorName != null && !connectorName.isEmpty() ? connectorName : "default";
    this.cache = connectorCaches.computeIfAbsent(this.connectorName, k -> new ConcurrentHashMap<>());
    this.templates = connectorTemplates.computeIfAbsent(this.connectorName, k -> new ConcurrentHashMap<>());
    this.needsRefresh = connectorNeedsRefresh.computeIfAbsent(this.connectorName, k -> ConcurrentHashMap.newKeySet());
    log.info("TableDefinitions using shared cache for connector '{}', cache size: {}, templates: {}",
             this.connectorName, cache.size(), templates.size());
  }

  /**
   * Create an instance that uses the specified database dialect.
   * Uses "default" as the connector name for backward compatibility.
   *
   * @param dialect the database dialect; may not be null
   */
  public TableDefinitions(DatabaseDialect dialect) {
    this(dialect, "default");
  }

  /**
   * Pre-warm the cache by querying all existing tables matching the schema prefix.
   * This is called once per connector on first task startup to avoid repeated
   * metadata queries across tasks.
   *
   * @param connection   the JDBC connection to use
   * @param schemaPrefix the schema name prefix to filter (e.g., "v1_" or "v2_"); may be null
   * @param catalogName  the catalog name; may be null
   */
  public void prewarmCache(Connection connection, String schemaPrefix, String catalogName) {
    if (prewarmedConnectors.contains(connectorName)) {
      log.debug("Cache already pre-warmed for connector '{}', skipping", connectorName);
      return;
    }

    synchronized (prewarmedConnectors) {
      if (prewarmedConnectors.contains(connectorName)) {
        return;
      }

      log.info("Pre-warming table cache for connector '{}' with schema prefix '{}'",
               connectorName, schemaPrefix);

      String sql = buildPrewarmQuery(schemaPrefix, catalogName);
      int count = 0;

      try (Statement stmt = connection.createStatement();
           ResultSet rs = stmt.executeQuery(sql)) {

        while (rs.next()) {
          String schema = rs.getString("table_schema");
          String table = rs.getString("table_name");
          TableId tableId = new TableId(catalogName, schema, table);

          // Add a placeholder that marks the table as "exists but not fully described"
          // Full metadata will be fetched on first actual access
          cache.putIfAbsent(tableId, TableDefinition.placeholder(tableId));
          count++;
        }

        prewarmedConnectors.add(connectorName);
        log.info("Pre-warmed cache for connector '{}' with {} tables", connectorName, count);

      } catch (SQLException e) {
        log.warn("Failed to pre-warm cache for connector '{}': {}. "
                 + "Tables will be discovered on first access.", connectorName, e.getMessage());
      }
    }
  }

  /**
   * Build the SQL query for pre-warming the cache.
   */
  private String buildPrewarmQuery(String schemaPrefix, String catalogName) {
    StringBuilder sql = new StringBuilder();
    sql.append("SELECT table_schema, table_name FROM information_schema.tables ");
    sql.append("WHERE table_type = 'BASE TABLE' ");

    if (schemaPrefix != null && !schemaPrefix.isEmpty()) {
      // Escape single quotes to prevent SQL injection
      String escapedPrefix = schemaPrefix.replace("'", "''");
      sql.append("AND table_schema LIKE '").append(escapedPrefix).append("%' ");
    }

    if (catalogName != null && !catalogName.isEmpty()) {
      String escapedCatalog = catalogName.replace("'", "''");
      sql.append("AND table_catalog = '").append(escapedCatalog).append("' ");
    }

    return sql.toString();
  }

  /**
   * Pre-warm the template cache by fetching column definitions from a single sample schema.
   * Uses a fast two-step approach:
   * 1. Find one sample schema matching the prefix (LIMIT 1)
   * 2. Fetch all column definitions from just that schema
   *
   * This avoids the expensive CTE that scans all 28k+ schemas.
   *
   * @param connection   the JDBC connection to use
   * @param schemaPrefix the schema name prefix to filter (e.g., "v1_" or "v2_")
   * @param catalogName  the catalog name; may be null
   */
  public void prewarmTemplates(Connection connection, String schemaPrefix, String catalogName) {
    if (templates.size() > 0) {
      log.debug("Templates already loaded for connector '{}', skipping", connectorName);
      return;
    }

    if (schemaPrefix == null || schemaPrefix.isEmpty()) {
      log.debug("No schema prefix configured, skipping template pre-warm");
      return;
    }

    synchronized (templates) {
      if (templates.size() > 0) {
        return;
      }

      log.info("Pre-warming templates for connector '{}' with schema prefix '{}'",
               connectorName, schemaPrefix);

      try (Statement stmt = connection.createStatement()) {
        // Set statement timeout for safety (30 seconds)
        stmt.execute("SET statement_timeout = '30s'");

        try {
          // Step 1: Find one sample schema matching the prefix
          String sampleSchema = findSampleSchema(stmt, schemaPrefix, catalogName);
          if (sampleSchema == null) {
            log.warn("No schemas found with prefix '{}' for connector '{}'", 
                     schemaPrefix, connectorName);
            return;
          }
          log.info("Using sample schema '{}' for template definitions (connector: {})",
                   sampleSchema, connectorName);

          // Step 2: Fetch all column definitions from that schema
          int tableCount = fetchTemplatesFromSchema(stmt, sampleSchema, catalogName);
          log.info("Pre-warmed {} templates for connector '{}'", tableCount, connectorName);

        } finally {
          // Reset statement timeout
          try {
            stmt.execute("SET statement_timeout = 0");
          } catch (SQLException e) {
            log.debug("Failed to reset statement_timeout: {}", e.getMessage());
          }
        }

      } catch (SQLException e) {
        log.warn("Failed to pre-warm templates for connector '{}': {}. "
                 + "Will fall back to individual metadata queries.", connectorName, e.getMessage());
      }
    }
  }

  /**
   * Find one sample schema matching the prefix.
   */
  private String findSampleSchema(Statement stmt, String schemaPrefix, String catalogName) 
      throws SQLException {
    String escapedPrefix = schemaPrefix.replace("'", "''");
    StringBuilder sql = new StringBuilder();
    sql.append("SELECT table_schema FROM information_schema.tables ");
    sql.append("WHERE table_type = 'BASE TABLE' ");
    sql.append("AND table_schema LIKE '").append(escapedPrefix).append("%' ");
    if (catalogName != null && !catalogName.isEmpty()) {
      String escapedCatalog = catalogName.replace("'", "''");
      sql.append("AND table_catalog = '").append(escapedCatalog).append("' ");
    }
    sql.append("LIMIT 1");

    try (ResultSet rs = stmt.executeQuery(sql.toString())) {
      if (rs.next()) {
        return rs.getString("table_schema");
      }
    }
    return null;
  }

  /**
   * Fetch all column definitions from a single schema and save as templates.
   */
  private int fetchTemplatesFromSchema(Statement stmt, String sampleSchema, String catalogName) 
      throws SQLException {
    String escapedSchema = sampleSchema.replace("'", "''");
    StringBuilder sql = new StringBuilder();
    sql.append("SELECT table_name, column_name, ordinal_position, ");
    sql.append("udt_name, data_type, is_nullable, ");
    sql.append("character_maximum_length, numeric_precision, numeric_scale, ");
    sql.append("COALESCE(is_identity, 'NO') as is_identity ");
    sql.append("FROM information_schema.columns ");
    sql.append("WHERE table_schema = '").append(escapedSchema).append("' ");
    sql.append("ORDER BY table_name, ordinal_position");

    int tableCount = 0;
    String currentTableName = null;
    List<ColumnDefinition> currentColumns = new ArrayList<>();

    try (ResultSet rs = stmt.executeQuery(sql.toString())) {
      while (rs.next()) {
        String tableName = rs.getString("table_name");
        String columnName = rs.getString("column_name");
        String udtName = rs.getString("udt_name");
        String dataType = rs.getString("data_type");
        String isNullable = rs.getString("is_nullable");
        int charMaxLength = rs.getInt("character_maximum_length");
        int numericPrecision = rs.getInt("numeric_precision");
        int numericScale = rs.getInt("numeric_scale");
        String isIdentity = rs.getString("is_identity");

        // Check if we've moved to a new table
        if (currentTableName != null && !tableName.equals(currentTableName)) {
          // Save the previous table's template
          saveTemplate(catalogName, sampleSchema, currentTableName, currentColumns);
          tableCount++;
          currentColumns = new ArrayList<>();
        }

        currentTableName = tableName;

        // Build column definition
        TableId tempTableId = new TableId(catalogName, sampleSchema, tableName);
        ColumnId columnId = new ColumnId(tempTableId, columnName, null);
        int jdbcType = mapPostgreSqlTypeToJdbc(udtName, dataType);
        ColumnDefinition.Nullability nullability = "YES".equalsIgnoreCase(isNullable)
            ? ColumnDefinition.Nullability.NULL
            : ColumnDefinition.Nullability.NOT_NULL;
        boolean autoIncrement = "YES".equalsIgnoreCase(isIdentity);

        ColumnDefinition colDef = new ColumnDefinition(
            columnId,
            jdbcType,
            udtName,
            null, // classNameForType
            nullability,
            ColumnDefinition.Mutability.WRITABLE,
            numericPrecision > 0 ? numericPrecision : charMaxLength,
            numericScale,
            isNumericType(jdbcType), // signedNumbers
            charMaxLength > 0 ? charMaxLength : numericPrecision, // displaySize
            autoIncrement,
            true, // caseSensitive
            true, // searchable
            false, // currency
            false  // isPrimaryKey - we'll handle this separately if needed
        );
        currentColumns.add(colDef);
      }

      // Save the last table's template
      if (currentTableName != null && !currentColumns.isEmpty()) {
        saveTemplate(catalogName, sampleSchema, currentTableName, currentColumns);
        tableCount++;
      }
    }

    return tableCount;
  }

  /**
   * Save a template for the given table name.
   */
  private void saveTemplate(String catalogName, String schema, String tableName, 
                            List<ColumnDefinition> columns) {
    TableId templateTableId = new TableId(catalogName, schema, tableName);
    TableDefinition template = new TableDefinition(templateTableId, columns, TableType.TABLE);
    templates.put(tableName, template);
    log.debug("Saved template for table '{}' with {} columns", tableName, columns.size());
  }

  /**
   * Map PostgreSQL udt_name to JDBC Types constant.
   */
  private int mapPostgreSqlTypeToJdbc(String udtName, String dataType) {
    if (udtName == null) {
      return Types.OTHER;
    }
    switch (udtName.toLowerCase()) {
      case "int2":
      case "smallint":
        return Types.SMALLINT;
      case "int4":
      case "integer":
      case "serial":
        return Types.INTEGER;
      case "int8":
      case "bigint":
      case "bigserial":
        return Types.BIGINT;
      case "float4":
      case "real":
        return Types.REAL;
      case "float8":
      case "double precision":
        return Types.DOUBLE;
      case "numeric":
      case "decimal":
        return Types.NUMERIC;
      case "bool":
      case "boolean":
        return Types.BOOLEAN;
      case "text":
      case "varchar":
      case "character varying":
      case "char":
      case "character":
      case "bpchar":
      case "name":
        return Types.VARCHAR;
      case "bytea":
        return Types.BINARY;
      case "date":
        return Types.DATE;
      case "time":
      case "timetz":
        return Types.TIME;
      case "timestamp":
      case "timestamptz":
        return Types.TIMESTAMP;
      case "uuid":
        return Types.OTHER;
      case "json":
      case "jsonb":
        return Types.OTHER;
      case "_int4":
      case "_int8":
      case "_text":
      case "_varchar":
        return Types.ARRAY;
      default:
        // For unknown types, try to infer from data_type
        if (dataType != null) {
          if (dataType.toLowerCase().contains("int")) {
            return Types.INTEGER;
          } else if (dataType.toLowerCase().contains("char") 
                     || dataType.toLowerCase().contains("text")) {
            return Types.VARCHAR;
          }
        }
        return Types.OTHER;
    }
  }

  /**
   * Check if the JDBC type is a numeric type that can be signed.
   */
  private boolean isNumericType(int jdbcType) {
    return jdbcType == Types.SMALLINT || jdbcType == Types.INTEGER || jdbcType == Types.BIGINT
        || jdbcType == Types.REAL || jdbcType == Types.DOUBLE || jdbcType == Types.NUMERIC
        || jdbcType == Types.DECIMAL || jdbcType == Types.FLOAT;
  }

  /**
   * Get the {@link TableDefinition} for the given table.
   *
   * <p>This method supports template-based caching: if a template exists for
   * the table name, it will be used instead of querying the database. If the
   * table was marked for refresh (e.g., after an INSERT failure due to stale
   * template metadata), the actual definition will be fetched from the DB.
   *
   * <p>Safety note: if a template turns out to be stale (columns differ from
   * the actual table), the INSERT will fail and the exception will propagate
   * up to {@code JdbcSinkTask.put()}, which retries ALL records. The table is
   * marked for refresh so the retry uses real metadata. No data is lost.
   *
   * @param connection the JDBC connection to use; may not be null
   * @param tableId    the table identifier; may not be null
   * @return the cached {@link TableDefinition}, or null if there is no such table
   * @throws SQLException if there is any problem using the connection
   */
  public TableDefinition get(
      Connection connection,
      final TableId tableId
  ) throws SQLException {
    // 1. If marked for refresh, fetch actual from DB
    if (needsRefresh.remove(tableId)) {
      log.info(
          "Fetching actual metadata for {} (marked for refresh, connector: {})",
          tableId, connectorName
      );
      TableDefinition actual = dialect.describeTable(connection, tableId);
      if (actual != null) {
        log.info("Refreshed metadata for table {} with {} columns",
                 tableId, actual.columnCount());
        cache.put(tableId, actual);
      }
      return actual;
    }

    TableDefinition dbTable = cache.get(tableId);

    // 2. Full (non-placeholder, non-template) definition — return it
    if (dbTable != null && !dbTable.isPlaceholder()
        && !dbTable.isTemplate()) {
      log.trace("Cache HIT (full) for table {} (connector: {})",
                tableId, connectorName);
      return dbTable;
    }

    // 3. Placeholder or template — table is known to exist
    if (dbTable != null
        && (dbTable.isPlaceholder() || dbTable.isTemplate())) {
      // Try to use template for this table name
      String tableName = tableId.tableName();
      TableDefinition template = templates.get(tableName);
      if (template != null) {
        log.info("Using template for table {} (connector: {})",
                 tableId, connectorName);
        TableDefinition templateBased = template.forTableId(tableId);
        cache.put(tableId, templateBased);
        return templateBased;
      }

      // No template available, fetch actual metadata
      log.info(
          "No template for table {}, fetching actual metadata "
          + "(connector: {})",
          tableId, connectorName
      );
      dbTable = dialect.describeTable(connection, tableId);
      if (dbTable != null) {
        log.info(
            "Cached full metadata for table {} with {} columns "
            + "(connector: {})",
            tableId, dbTable.columnCount(), connectorName
        );
        cache.put(tableId, dbTable);
      }
      return dbTable;
    }

    // 4. No cache entry — check if table exists
    boolean tableExists = dialect.tableExists(connection, tableId);

    if (tableExists) {
      // Try template first
      String tableName = tableId.tableName();
      TableDefinition template = templates.get(tableName);
      if (template != null) {
        log.info("Table {} exists, using template (connector: {})",
                 tableId, connectorName);
        TableDefinition templateBased = template.forTableId(tableId);
        cache.put(tableId, templateBased);
        return templateBased;
      }

      // No template, fetch actual
      log.info("Cache MISS for table {}, fetching metadata "
               + "(connector: {})", tableId, connectorName);
      dbTable = dialect.describeTable(connection, tableId);
      if (dbTable != null) {
        log.info(
            "Cached full metadata for table {} with {} columns "
            + "(connector: {})",
            tableId, dbTable.columnCount(), connectorName
        );
        cache.put(tableId, dbTable);
      }
      return dbTable;
    }

    // 5. Table doesn't exist
    log.info("Cache MISS for table {}, table does not exist "
             + "(connector: {})", tableId, connectorName);
    return null;
  }

  /**
   * Mark a table for refresh on next access. This is called when an INSERT/UPDATE
   * fails due to column mismatch (e.g., template had more columns than actual table).
   * The next call to {@link #get} for this table will fetch the actual definition
   * from the database.
   *
   * @param tableId the table identifier to mark for refresh
   */
  public void markNeedsRefresh(TableId tableId) {
    needsRefresh.add(tableId);
    log.info("Marked table {} for metadata refresh (connector: {})", tableId, connectorName);
  }

  /**
   * Refresh the cached {@link TableDefinition} for the given table.
   * Used after ALTER TABLE operations to update the cached schema.
   *
   * @param connection the JDBC connection to use; may not be null
   * @param tableId    the table identifier; may not be null
   * @return the refreshed {@link TableDefinition}, or null if there is no such table
   * @throws SQLException if there is any problem using the connection
   */
  public TableDefinition refresh(
      Connection connection,
      TableId tableId
  ) throws SQLException {
    TableDefinition dbTable = dialect.describeTable(connection, tableId);
    if (dbTable != null) {
      log.debug("Refreshing metadata for table {} (connector: {})", tableId, connectorName);
      cache.put(dbTable.id(), dbTable);
    } else {
      log.warn("Failed to refresh metadata for table {}", tableId);
    }
    return dbTable;
  }

  /**
   * Check if a table exists in the cache (either as placeholder or full definition).
   * Can be used to skip tableExists() database calls.
   *
   * @param tableId the table identifier
   * @return true if the table is in the cache
   */
  public boolean existsInCache(TableId tableId) {
    return cache.containsKey(tableId);
  }

  /**
   * Get the current size of the cache for this connector.
   *
   * @return the number of cached table definitions
   */
  public int cacheSize() {
    return cache.size();
  }

  /**
   * Get the connector name this instance is associated with.
   *
   * @return the connector name
   */
  public String getConnectorName() {
    return connectorName;
  }

  /**
   * Get the current number of templates loaded for this connector.
   *
   * @return the number of templates
   */
  public int templateCount() {
    return templates.size();
  }

  /**
   * Check if templates are available for this connector.
   *
   * @return true if templates have been loaded
   */
  public boolean hasTemplates() {
    return !templates.isEmpty();
  }
}
