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

package io.confluent.connect.jdbc.sink;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import io.confluent.connect.jdbc.dialect.DatabaseDialect;
import io.confluent.connect.jdbc.sink.metadata.FieldsMetadata;
import io.confluent.connect.jdbc.sink.metadata.SinkRecordField;
import io.confluent.connect.jdbc.util.TableDefinition;
import io.confluent.connect.jdbc.util.TableDefinitions;
import io.confluent.connect.jdbc.util.TableId;
import io.confluent.connect.jdbc.util.TableType;

public class DbStructure {
  private static final Logger log = LoggerFactory.getLogger(DbStructure.class);

  private final DatabaseDialect dbDialect;
  private final TableDefinitions tableDefns;

  /**
   * Create a DbStructure with connector name for cache isolation.
   * All tasks for the same connector will share the same table metadata cache.
   *
   * @param dbDialect     the database dialect
   * @param connectorName the connector name for cache isolation
   */
  public DbStructure(DatabaseDialect dbDialect, String connectorName) {
    this.dbDialect = dbDialect;
    this.tableDefns = new TableDefinitions(dbDialect, connectorName);
  }

  /**
   * Create a DbStructure with default cache isolation.
   * For backward compatibility.
   *
   * @param dbDialect the database dialect
   */
  public DbStructure(DatabaseDialect dbDialect) {
    this(dbDialect, "default");
  }

  /**
   * Pre-warm the table cache by querying all existing tables matching the schema prefix.
   * This should be called once on connector startup to avoid repeated metadata queries.
   *
   * @param connection   the JDBC connection to use
   * @param schemaPrefix the schema name prefix to filter (e.g., "v1_" or "v2_")
   * @param catalogName  the catalog name (database name)
   */
  public void prewarmTableCache(Connection connection, String schemaPrefix, String catalogName) {
    tableDefns.prewarmCache(connection, schemaPrefix, catalogName);
    // Also pre-warm templates for efficient column metadata reuse
    tableDefns.prewarmTemplates(connection, schemaPrefix, catalogName);
  }

  /**
   * Get the current size of the table cache.
   *
   * @return the number of cached table definitions
   */
  public int getTableCacheSize() {
    return tableDefns.cacheSize();
  }

  /**
   * Get the current number of templates loaded.
   *
   * @return the number of templates
   */
  public int getTemplateCacheSize() {
    return tableDefns.templateCount();
  }

  /**
   * Mark a table for metadata refresh on next access. This is called when an INSERT/UPDATE
   * fails due to column mismatch between template and actual table structure.
   *
   * @param tableId the table identifier to mark for refresh
   */
  public void markTableForRefresh(TableId tableId) {
    tableDefns.markNeedsRefresh(tableId);
  }

  /**
   * Create or amend table.
   *
   * @param config the connector configuration
   * @param connection the database connection handle
   * @param tableId the table ID
   * @param fieldsMetadata the fields metadata
   * @return whether a DDL operation was performed
   * @throws SQLException if a DDL operation was deemed necessary but failed
   */
  public boolean createOrAmendIfNecessary(
      final JdbcSinkConfig config,
      final Connection connection,
      final TableId tableId,
      final FieldsMetadata fieldsMetadata
  ) throws SQLException, TableAlterOrCreateException {
    if (tableDefns.get(connection, tableId) == null) {
      // Table does not yet exist, so attempt to create it ...
      // With PostgreSQL dialect, this uses "CREATE TABLE IF NOT EXISTS"
      // which is idempotent and won't fail if table already exists
      try {
        create(config, connection, tableId, fieldsMetadata);
        // After CREATE TABLE IF NOT EXISTS, refresh cache to get actual definition
        // (The table may have been created by us or already existed from another task)
        log.info("Table {} created (or already existed), refreshing cache", tableId);
        tableDefns.refresh(connection, tableId);
      } catch (SQLException sqle) {
        String sqlState = sqle.getSQLState();
        String errorMsg = sqle.getMessage();
        
        // Handle race condition: table already exists (created by another task)
        // PostgreSQL: 42P07 = duplicate_table
        // This should not happen with IF NOT EXISTS, but handle it just in case
        if ("42P07".equals(sqlState)) {
          log.info("Table {} already exists (race condition), refreshing cache", tableId);
          tableDefns.refresh(connection, tableId);
          // Continue to amendIfNecessary to check if columns need to be added
        } else if ("23505".equals(sqlState) && errorMsg != null 
                   && errorMsg.contains("pg_type_typname_nsp_index")) {
          // Handle PostgreSQL race condition during CREATE TABLE:
          // When two tasks try to create the same table simultaneously, the type creation
          // can fail even with IF NOT EXISTS because PostgreSQL creates a composite type
          // for each table, and that type creation doesn't have IF NOT EXISTS semantics.
          // Error: duplicate key value violates unique constraint "pg_type_typname_nsp_index"
          log.info("Table {} type already exists (concurrent CREATE TABLE race condition), "
                   + "rolling back and refreshing cache", tableId);
          
          // IMPORTANT: PostgreSQL aborts the entire transaction on error.
          // We must rollback before any other commands will work.
          try {
            connection.rollback();
            log.debug("Rolled back aborted transaction for table {}", tableId);
          } catch (SQLException rollbackEx) {
            log.warn("Failed to rollback after pg_type race condition: {}", 
                     rollbackEx.getMessage());
            // If rollback fails, we can't continue - re-throw original exception
            throw sqle;
          }
          
          // After rollback, the table should exist (created by the winning task).
          // Refresh cache to get its definition.
          TableDefinition newDefn = tableDefns.refresh(connection, tableId);
          if (newDefn == null) {
            log.warn("Table {} not found after pg_type race condition rollback", tableId);
            throw sqle;
          }
          log.info("Successfully recovered from pg_type race condition for table {}", tableId);
          // Continue to amendIfNecessary to check if columns need to be added
        } else {
          log.warn("Create failed (SQLState: {}), will attempt amend if table already exists", 
                   sqlState, sqle);
          try {
            TableDefinition newDefn = tableDefns.refresh(connection, tableId);
            if (newDefn == null) {
              throw sqle;
            }
          } catch (SQLException e) {
            throw sqle;
          } catch (TableAlterOrCreateException te) {
            log.warn(te.getMessage());
            throw te;
          }
        }
      }
    }
    return amendIfNecessary(config, connection, tableId, fieldsMetadata, config.maxRetries);
  }

  /**
   * Get the definition for the table with the given ID. This returns a cached definition if
   * there is one; otherwise, it reads the definition from the database
   *
   * @param connection the connection that may be used to fetch the table definition if not
   *                   already known; may not be null
   * @param tableId    the ID of the table; may not be null
   * @return the table definition; or null if the table does not exist
   * @throws SQLException if there is an error getting the definition from the database
   */
  public TableDefinition tableDefinition(
      Connection connection,
      TableId tableId
  ) throws SQLException {
    TableDefinition defn = tableDefns.get(connection, tableId);
    if (defn != null) {
      return defn;
    }
    return tableDefns.refresh(connection, tableId);
  }

  /**
   * @throws SQLException if CREATE failed
   */
  void create(
      final JdbcSinkConfig config,
      final Connection connection,
      final TableId tableId,
      final FieldsMetadata fieldsMetadata
  ) throws SQLException, TableAlterOrCreateException {
    if (!config.autoCreate) {
      throw new TableAlterOrCreateException(
          String.format("Table %s is missing and auto-creation is disabled", tableId)
      );
    }
    String sql = dbDialect.buildCreateTableStatement(tableId, fieldsMetadata.allFields.values());
    log.info("Creating table with sql: {}", sql);
    dbDialect.applyDdlStatements(connection, Collections.singletonList(sql));
  }

  /**
   * @return whether an ALTER was successfully performed
   * @throws SQLException if ALTER was deemed necessary but failed
   */
  boolean amendIfNecessary(
      final JdbcSinkConfig config,
      final Connection connection,
      final TableId tableId,
      final FieldsMetadata fieldsMetadata,
      final int maxRetries
  ) throws SQLException, TableAlterOrCreateException {
    // NOTE:
    //   The table might have extra columns defined (hopefully with default values), which is not
    //   a case we check for here.
    //   We also don't check if the data types for columns that do line-up are compatible.

    final TableDefinition tableDefn = tableDefns.get(connection, tableId);

    // FIXME: SQLite JDBC driver seems to not always return the PK column names?
    //    if (!tableMetadata.getPrimaryKeyColumnNames().equals(fieldsMetadata.keyFieldNames)) {
    //      throw new ConnectException(String.format(
    //          "Table %s has different primary key columns - database (%s), desired (%s)",
    //          tableName, tableMetadata.getPrimaryKeyColumnNames(), fieldsMetadata.keyFieldNames
    //      ));
    //    }

    final Set<SinkRecordField> missingFields = missingFields(
        fieldsMetadata.allFields.values(),
        tableDefn.columnNames()
    );

    if (missingFields.isEmpty()) {
      return false;
    }

    // At this point there are missing fields
    TableType type = tableDefn.type();
    switch (type) {
      case TABLE:
        // Rather than embed the logic and change lots of lines, just break out
        break;
      case VIEW:
      default:
        throw new TableAlterOrCreateException(
            String.format(
                "%s %s is missing fields (%s) and ALTER %s is unsupported",
                type.capitalized(),
                tableId,
                missingFields,
                type.jdbcName()
            )
        );
    }

    for (SinkRecordField missingField: missingFields) {
      if (!missingField.isOptional() && missingField.defaultValue() == null) {
        // PATCHED: Log warning instead of throwing exception.
        // This allows recovery from tombstone-first scenarios where table was
        // initially created with only PK columns. Columns will be added as NULLABLE.
        log.warn(
            "Adding non-optional field '{}' to {} {}.",
            missingField.name(),
            type.jdbcName(),
            tableId
        );
      }
    }

    if (!config.autoEvolve) {
      throw new TableAlterOrCreateException(String.format(
          "%s %s is missing fields (%s) and auto-evolution is disabled",
          type.capitalized(),
          tableId,
          missingFields
      ));
    }

    final List<String> amendTableQueries = dbDialect.buildAlterTable(tableId, missingFields);
    log.info(
        "Amending {} to add missing fields:{} maxRetries:{} with SQL: {}",
        type,
        missingFields,
        maxRetries,
        amendTableQueries
    );
    try {
      dbDialect.applyDdlStatements(connection, amendTableQueries);
    } catch (SQLException sqle) {
      String sqlState = sqle.getSQLState();
      
      // For PostgreSQL with "ADD COLUMN IF NOT EXISTS", column already exists errors
      // should not occur. But handle gracefully just in case.
      if ("42701".equals(sqlState)) {
        log.info("Column already exists for table {} (SQLState: 42701). " +
                 "This should not happen with IF NOT EXISTS syntax. " +
                 "Refreshing cache and continuing.", tableId);
        // Try to refresh cache and continue - column exists so we're good
        try {
          tableDefns.refresh(connection, tableId);
          return false;
        } catch (SQLException refreshEx) {
          log.warn("Failed to refresh cache after column exists error", refreshEx);
          throw sqle;
        }
      }
      
      if (maxRetries <= 0) {
        throw new TableAlterOrCreateException(
            String.format(
                "Failed to amend %s '%s' to add missing fields: %s (SQLState: %s)",
                type,
                tableId,
                missingFields,
                sqlState
            ),
            sqle
        );
      }
      log.warn("Amend failed (SQLState: {}), re-attempting", sqlState, sqle);
      tableDefns.refresh(connection, tableId);
      // Perhaps there was a race with other tasks to add the columns
      return amendIfNecessary(
          config,
          connection,
          tableId,
          fieldsMetadata,
          maxRetries - 1
      );
    }

    tableDefns.refresh(connection, tableId);
    return true;
  }

  Set<SinkRecordField> missingFields(
      Collection<SinkRecordField> fields,
      Set<String> dbColumnNames
  ) {
    final Set<SinkRecordField> missingFields = new HashSet<>();
    for (SinkRecordField field : fields) {
      if (!dbColumnNames.contains(field.name())) {
        log.debug("Found missing field: {}", field);
        missingFields.add(field);
      }
    }

    if (missingFields.isEmpty()) {
      return missingFields;
    }

    // check if the missing fields can be located by ignoring case
    Set<String> columnNamesLowerCase = new HashSet<>();
    for (String columnName: dbColumnNames) {
      columnNamesLowerCase.add(columnName.toLowerCase());
    }

    if (columnNamesLowerCase.size() != dbColumnNames.size()) {
      log.warn(
          "Table has column names that differ only by case. Original columns={}",
          dbColumnNames
      );
    }

    final Set<SinkRecordField> missingFieldsIgnoreCase = new HashSet<>();
    for (SinkRecordField missing: missingFields) {
      if (!columnNamesLowerCase.contains(missing.name().toLowerCase())) {
        missingFieldsIgnoreCase.add(missing);
      }
    }

    if (missingFieldsIgnoreCase.size() > 0) {
      log.info(
          "Unable to find fields {} among column names {}",
          missingFieldsIgnoreCase,
          dbColumnNames
      );
    }

    return missingFieldsIgnoreCase;
  }
}
