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

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.sink.SinkRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.BatchUpdateException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Objects;
import java.util.stream.Collectors;

import io.confluent.connect.jdbc.dialect.DatabaseDialect;
import io.confluent.connect.jdbc.dialect.DatabaseDialect.StatementBinder;
import io.confluent.connect.jdbc.sink.metadata.FieldsMetadata;
import io.confluent.connect.jdbc.sink.metadata.SchemaPair;
import io.confluent.connect.jdbc.util.ColumnId;
import io.confluent.connect.jdbc.util.TableId;

import static java.util.Objects.isNull;
import static java.util.Objects.nonNull;

public class BufferedRecords {
  private static final Logger log = LoggerFactory.getLogger(BufferedRecords.class);

  private final TableId tableId;
  private final JdbcSinkConfig config;
  private final DatabaseDialect dbDialect;
  private final DbStructure dbStructure;
  private final Connection connection;

  private List<SinkRecord> records = new ArrayList<>();
  private Schema keySchema;
  private Schema valueSchema;
  private RecordValidator recordValidator;
  private FieldsMetadata fieldsMetadata;
  private PreparedStatement updatePreparedStatement;
  private PreparedStatement deletePreparedStatement;
  private StatementBinder updateStatementBinder;
  private StatementBinder deleteStatementBinder;
  private boolean deletesInBatch = false;

  public BufferedRecords(
      JdbcSinkConfig config,
      TableId tableId,
      DatabaseDialect dbDialect,
      DbStructure dbStructure,
      Connection connection
  ) {
    this.tableId = tableId;
    this.config = config;
    this.dbDialect = dbDialect;
    this.dbStructure = dbStructure;
    this.connection = connection;
    this.recordValidator = RecordValidator.create(config);
  }

  public List<SinkRecord> add(SinkRecord record) throws SQLException, TableAlterOrCreateException {
    recordValidator.validate(record);
    final List<SinkRecord> flushed = new ArrayList<>();

    boolean schemaChanged = false;
    if (!Objects.equals(keySchema, record.keySchema())) {
      keySchema = record.keySchema();
      schemaChanged = true;
    }
    if (isNull(record.valueSchema())) {
      // For deletes, value and optionally value schema come in as null.
      // We don't want to treat this as a schema change if key schemas is the same
      // otherwise we flush unnecessarily.
      if (config.deleteEnabled) {
        deletesInBatch = true;
      }
    } else if (Objects.equals(valueSchema, record.valueSchema())) {
      if (config.deleteEnabled && deletesInBatch) {
        // flush so an insert after a delete of same record isn't lost
        flushed.addAll(flush());
      }
    } else {
      // value schema is not null and has changed. This is a real schema change.
      valueSchema = record.valueSchema();
      schemaChanged = true;
    }
    if (schemaChanged || updateStatementBinder == null) {
      // Each batch needs to have the same schemas, so get the buffered records out
      flushed.addAll(flush());

      // re-initialize everything that depends on the record schema
      final SchemaPair schemaPair = new SchemaPair(
          record.keySchema(),
          record.valueSchema()
      );
      fieldsMetadata = FieldsMetadata.extract(
          tableId.tableName(),
          config.pkMode,
          config.pkFields,
          config.fieldsWhitelist,
          schemaPair
      );
      dbStructure.createOrAmendIfNecessary(
          config,
          connection,
          tableId,
          fieldsMetadata
      );
      final String insertSql = getInsertSql();
      final String deleteSql = getDeleteSql();
      log.debug(
          "{} sql: {} deleteSql: {} meta: {}",
          config.insertMode,
          insertSql,
          deleteSql,
          fieldsMetadata
      );
      close();
      updatePreparedStatement = dbDialect.createPreparedStatement(connection, insertSql);
      updateStatementBinder = dbDialect.statementBinder(
          updatePreparedStatement,
          config.pkMode,
          schemaPair,
          fieldsMetadata,
          dbStructure.tableDefinition(connection, tableId),
          config.insertMode
      );
      if (config.deleteEnabled && nonNull(deleteSql)) {
        deletePreparedStatement = dbDialect.createPreparedStatement(connection, deleteSql);
        deleteStatementBinder = dbDialect.statementBinder(
            deletePreparedStatement,
            config.pkMode,
            schemaPair,
            fieldsMetadata,
            dbStructure.tableDefinition(connection, tableId),
            config.insertMode
        );
      }
    }
    
    // set deletesInBatch if schema value is not null
    if (isNull(record.value()) && config.deleteEnabled) {
      deletesInBatch = true;
    }

    records.add(record);

    if (records.size() >= config.batchSize) {
      flushed.addAll(flush());
    }
    return flushed;
  }

  public List<SinkRecord> flush() throws SQLException {
    if (records.isEmpty()) {
      log.debug("Records is empty");
      return new ArrayList<>();
    }
    log.debug("Flushing {} buffered records", records.size());
    for (SinkRecord record : records) {
      if (isNull(record.value()) && nonNull(deleteStatementBinder)) {
        deleteStatementBinder.bindRecord(record);
      } else {
        updateStatementBinder.bindRecord(record);
      }
    }
    executeUpdates();
    executeDeletes();

    final List<SinkRecord> flushedRecords = records;
    records = new ArrayList<>();
    deletesInBatch = false;
    return flushedRecords;
  }

  private void executeUpdates() throws SQLException {
    executeUpdatesWithRetry(0);
  }

  private static final int MAX_SCHEMA_MISMATCH_RETRIES = 3;

  private void executeUpdatesWithRetry(int attempt) throws SQLException {
    try {
      int[] batchStatus = updatePreparedStatement.executeBatch();
      for (int updateCount : batchStatus) {
        if (updateCount == Statement.EXECUTE_FAILED) {
          throw new BatchUpdateException(
                  "Execution failed for part of the batch update", batchStatus);
        }
      }
    } catch (SQLException sqle) {
      // Check for column/table mismatch errors that indicate template cache is stale
      // PostgreSQL: 42703 = undefined_column (column doesn't exist)
      // PostgreSQL: 42P01 = undefined_table (table doesn't exist)
      String sqlState = findSqlStateInChain(sqle);
      boolean isColumnMissing = "42703".equals(sqlState) || "42P01".equals(sqlState);
      
      // Fallback: check error message if SQLState wasn't found
      if (!isColumnMissing) {
        String errorMessage = getFullErrorMessage(sqle);
        if (errorMessage != null && errorMessage.contains("does not exist")) {
          isColumnMissing = true;
          log.info("Detected column/table mismatch via error message (SQLState was: {})", sqlState);
        }
      }
      
      if (isColumnMissing && attempt < MAX_SCHEMA_MISMATCH_RETRIES) {
        log.info("Schema mismatch detected for table {} (SQLState: {}, attempt {}/{}). "
                 + "Will rollback, alter table, and retry INSERT.",
                 tableId, sqlState, attempt + 1, MAX_SCHEMA_MISMATCH_RETRIES);
        
        try {
          // Step 1: Rollback the failed transaction
          connection.rollback();
          log.debug("Rolled back failed transaction for table {}", tableId);
          
          // Step 2: Mark table for refresh and let createOrAmendIfNecessary handle it
          dbStructure.markTableForRefresh(tableId);
          
          // Step 3: Re-run createOrAmendIfNecessary to fetch actual schema and add missing columns
          dbStructure.createOrAmendIfNecessary(config, connection, tableId, fieldsMetadata);
          log.info("Successfully amended table {} with missing columns", tableId);
          
          // Step 4: Rebuild the prepared statement with the updated table definition
          String insertSql = rebuildInsertSql();
          close();
          updatePreparedStatement = dbDialect.createPreparedStatement(connection, insertSql);
          updateStatementBinder = dbDialect.statementBinder(
              updatePreparedStatement,
              config.pkMode,
              new SchemaPair(keySchema, valueSchema),
              fieldsMetadata,
              dbStructure.tableDefinition(connection, tableId),
              config.insertMode
          );
          log.debug("Rebuilt prepared statement for table {}", tableId);
          
          // Step 5: Re-bind all records and retry
          for (SinkRecord record : records) {
            if (record.value() != null) {
              updateStatementBinder.bindRecord(record);
            }
          }
          log.info("Re-bound {} records for table {}, retrying INSERT", records.size(), tableId);
          
          // Step 6: Retry the batch
          executeUpdatesWithRetry(attempt + 1);
          return;
          
        } catch (SQLException retryEx) {
          log.warn("Failed to recover from schema mismatch for table {}: {}", 
                   tableId, retryEx.getMessage());
          // Still mark for refresh so next top-level retry has a chance
          dbStructure.markTableForRefresh(tableId);
          throw sqle; // Throw original exception
        } catch (TableAlterOrCreateException tace) {
          log.warn("Failed to alter table {} during recovery: {}", tableId, tace.getMessage());
          dbStructure.markTableForRefresh(tableId);
          throw sqle;
        }
      } else {
        if (isColumnMissing) {
          log.warn("Schema mismatch for table {} after {} attempts, giving up", 
                   tableId, attempt);
        }
        dbStructure.markTableForRefresh(tableId);
        throw sqle;
      }
    }
  }

  private String rebuildInsertSql() throws SQLException {
    switch (config.insertMode) {
      case INSERT:
        return dbDialect.buildInsertStatement(
            tableId,
            asColumns(fieldsMetadata.keyFieldNames),
            asColumns(fieldsMetadata.nonKeyFieldNames),
            dbStructure.tableDefinition(connection, tableId)
        );
      case UPSERT:
        return dbDialect.buildUpsertQueryStatement(
            tableId,
            asColumns(fieldsMetadata.keyFieldNames),
            asColumns(fieldsMetadata.nonKeyFieldNames),
            dbStructure.tableDefinition(connection, tableId)
        );
      case UPDATE:
        return dbDialect.buildUpdateStatement(
            tableId,
            asColumns(fieldsMetadata.keyFieldNames),
            asColumns(fieldsMetadata.nonKeyFieldNames),
            dbStructure.tableDefinition(connection, tableId)
        );
      default:
        throw new ConnectException("Invalid insert mode");
    }
  }

  /**
   * Find the SQLState by traversing the exception chain.
   * This is necessary because BatchUpdateException wraps the actual PostgreSQL exception,
   * and getSQLState() on the BatchUpdateException may return null.
   */
  private String findSqlStateInChain(SQLException sqle) {
    // First check the main exception
    String sqlState = sqle.getSQLState();
    if (sqlState != null && !sqlState.isEmpty()) {
      log.trace("Found SQLState {} on main exception", sqlState);
      return sqlState;
    }
    
    // Check chained SQL exceptions (getNextException)
    SQLException next = sqle.getNextException();
    while (next != null) {
      sqlState = next.getSQLState();
      if (sqlState != null && !sqlState.isEmpty()) {
        log.trace("Found SQLState {} via getNextException chain", sqlState);
        return sqlState;
      }
      next = next.getNextException();
    }
    
    // Check cause chain (getCause)
    Throwable cause = sqle.getCause();
    while (cause != null) {
      if (cause instanceof SQLException) {
        sqlState = ((SQLException) cause).getSQLState();
        if (sqlState != null && !sqlState.isEmpty()) {
          log.trace("Found SQLState {} via getCause chain", sqlState);
          return sqlState;
        }
      }
      cause = cause.getCause();
    }
    
    log.debug("Could not find SQLState in exception chain for: {}", sqle.getClass().getName());
    return null;
  }

  /**
   * Get the full error message by traversing the exception chain.
   */
  private String getFullErrorMessage(SQLException sqle) {
    StringBuilder sb = new StringBuilder();
    if (sqle.getMessage() != null) {
      sb.append(sqle.getMessage());
    }
    
    SQLException next = sqle.getNextException();
    while (next != null) {
      if (next.getMessage() != null) {
        sb.append(" ").append(next.getMessage());
      }
      next = next.getNextException();
    }
    
    Throwable cause = sqle.getCause();
    while (cause != null) {
      if (cause.getMessage() != null) {
        sb.append(" ").append(cause.getMessage());
      }
      cause = cause.getCause();
    }
    
    return sb.toString();
  }

  private void executeDeletes() throws SQLException {
    if (nonNull(deletePreparedStatement)) {
      int[] batchStatus = deletePreparedStatement.executeBatch();
      for (int updateCount : batchStatus) {
        if (updateCount == Statement.EXECUTE_FAILED) {
          throw new BatchUpdateException(
                  "Execution failed for part of the batch delete", batchStatus);
        }
      }
    }
  }

  public void close() throws SQLException {
    log.debug(
        "Closing BufferedRecords with updatePreparedStatement: {} deletePreparedStatement: {}",
        updatePreparedStatement,
        deletePreparedStatement
    );
    if (nonNull(updatePreparedStatement)) {
      updatePreparedStatement.close();
      updatePreparedStatement = null;
    }
    if (nonNull(deletePreparedStatement)) {
      deletePreparedStatement.close();
      deletePreparedStatement = null;
    }
  }

  private String getInsertSql() throws SQLException {
    switch (config.insertMode) {
      case INSERT:
        return dbDialect.buildInsertStatement(
            tableId,
            asColumns(fieldsMetadata.keyFieldNames),
            asColumns(fieldsMetadata.nonKeyFieldNames),
            dbStructure.tableDefinition(connection, tableId)
        );
      case UPSERT:
        if (fieldsMetadata.keyFieldNames.isEmpty()) {
          throw new ConnectException(String.format(
              "Write to table '%s' in UPSERT mode requires key field names to be known, check the"
                  + " primary key configuration",
              tableId
          ));
        }
        try {
          return dbDialect.buildUpsertQueryStatement(
              tableId,
              asColumns(fieldsMetadata.keyFieldNames),
              asColumns(fieldsMetadata.nonKeyFieldNames),
              dbStructure.tableDefinition(connection, tableId)
          );
        } catch (UnsupportedOperationException e) {
          throw new ConnectException(String.format(
              "Write to table '%s' in UPSERT mode is not supported with the %s dialect.",
              tableId,
              dbDialect.name()
          ));
        }
      case UPDATE:
        return dbDialect.buildUpdateStatement(
            tableId,
            asColumns(fieldsMetadata.keyFieldNames),
            asColumns(fieldsMetadata.nonKeyFieldNames),
            dbStructure.tableDefinition(connection, tableId)
        );
      default:
        throw new ConnectException("Invalid insert mode");
    }
  }

  private String getDeleteSql() {
    String sql = null;
    if (config.deleteEnabled) {
      switch (config.pkMode) {
        case RECORD_KEY:
          if (fieldsMetadata.keyFieldNames.isEmpty()) {
            throw new ConnectException("Require primary keys to support delete");
          }
          try {
            sql = dbDialect.buildDeleteStatement(
                tableId,
                asColumns(fieldsMetadata.keyFieldNames)
            );
          } catch (UnsupportedOperationException e) {
            throw new ConnectException(String.format(
                "Deletes to table '%s' are not supported with the %s dialect.",
                tableId,
                dbDialect.name()
            ));
          }
          break;

        default:
          throw new ConnectException("Deletes are only supported for pk.mode record_key");
      }
    }
    return sql;
  }

  private Collection<ColumnId> asColumns(Collection<String> names) {
    return names.stream()
        .map(name -> new ColumnId(tableId, name))
        .collect(Collectors.toList());
  }
}
