package org.folio.dao;

import io.vertx.core.Future;
import io.vertx.sqlclient.Row;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.folio.dao.util.executor.PgPoolQueryExecutor;
import org.folio.rest.jaxrs.model.AsyncMigrationJob;
import org.folio.dao.sql.ColumnValues;
import org.folio.dao.sql.Sql;
import org.folio.dao.sql.SqlCondition;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Repository;

import javax.ws.rs.NotFoundException;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.Date;
import java.util.Optional;
import java.util.UUID;

import static java.lang.String.format;
import static org.folio.dao.table.AsyncMigrationJobsTable.COMPLETED_DATE;
import static org.folio.dao.table.AsyncMigrationJobsTable.ERROR;
import static org.folio.dao.table.AsyncMigrationJobsTable.ID;
import static org.folio.dao.table.AsyncMigrationJobsTable.MIGRATIONS;
import static org.folio.dao.table.AsyncMigrationJobsTable.STARTED_DATE;
import static org.folio.dao.table.AsyncMigrationJobsTable.STATUS;
import static org.folio.dao.table.AsyncMigrationJobsTable.STATUS_TYPE;
import static org.folio.dao.table.AsyncMigrationJobsTable.TABLE;

@Repository
public class AsyncMigrationJobDaoImpl implements AsyncMigrationJobDao {

  private static final Logger LOG = LogManager.getLogger();
  private static final String SELECT_ALL = "SELECT * FROM " + TABLE;
  private static final String JOB_NOT_FOUND_MSG = "Async migration job was not found by id: '%s'";

  private final PostgresClientFactory postgresClientFactory;

  @Autowired
  public AsyncMigrationJobDaoImpl(PostgresClientFactory postgresClientFactory) {
    this.postgresClientFactory = postgresClientFactory;
  }

  @Override
  public Future<Void> save(AsyncMigrationJob migrationJob, String tenantId) {
    LOG.trace("save:: Saving async migration job with id {} for tenant {}", migrationJob.getId(), tenantId);
    return getQueryExecutor(tenantId)
      .execute(toColumnValues(migrationJob).toInsert(TABLE))
      .mapEmpty();
  }

  @Override
  public Future<Optional<AsyncMigrationJob>> getById(String id, String tenantId) {
    LOG.trace("getById:: Searching async migration job by id {} for tenant {}", id, tenantId);
    return getQueryExecutor(tenantId).execute(Sql.of(SELECT_ALL + " WHERE " + ID + " = ?", UUID.fromString(id)))
      .map(rows -> rows.size() > 0
        ? Optional.of(mapRowToAsyncMigrationJob(rows.iterator().next())) : Optional.empty());
  }

  @Override
  public Future<AsyncMigrationJob> update(AsyncMigrationJob migrationJob, String tenantId) {
    LOG.trace("update:: Updating async migration job by id {} for tenant {}", migrationJob.getId(), tenantId);
    SqlCondition byId = SqlCondition.of(ID + " = ?", UUID.fromString(migrationJob.getId()));
    return getQueryExecutor(tenantId).execute(toColumnValues(migrationJob).toUpdate(TABLE, byId).append(" RETURNING *"))
      .compose(rows -> rows.rowCount() > 0 ? Future.succeededFuture(migrationJob)
        : Future.failedFuture(new NotFoundException(format(JOB_NOT_FOUND_MSG, migrationJob.getId()))));
  }

  @Override
  public Future<Optional<AsyncMigrationJob>> getJobInProgress(String tenantId) {
    LOG.trace("getJobInProgress:: Searching async migration job  status for tenant {}", tenantId);
    return getQueryExecutor(tenantId).execute(Sql.of(SELECT_ALL + " WHERE " + STATUS + " = ?::" + STATUS_TYPE,
        AsyncMigrationJob.Status.IN_PROGRESS.value()))
      .map(rows -> rows.size() > 0
        ? Optional.of(mapRowToAsyncMigrationJob(rows.iterator().next())) : Optional.empty());
  }

  private PgPoolQueryExecutor getQueryExecutor(String tenantId) {
    return postgresClientFactory.getQueryExecutor(tenantId);
  }

  /**
   * The columns of the properties that are set, so that the others are not overwritten.
   */
  private ColumnValues toColumnValues(AsyncMigrationJob migrationJob) {
    return ColumnValues.skippingNulls()
      .set(ID, migrationJob.getId() != null ? UUID.fromString(migrationJob.getId()) : null)
      .set(MIGRATIONS, migrationJob.getMigrations().toArray(new String[0]))
      .set(STATUS, migrationJob.getStatus() != null ? migrationJob.getStatus().value() : null, STATUS_TYPE)
      .set(STARTED_DATE, migrationJob.getStartedDate() != null
        ? migrationJob.getStartedDate().toInstant().atOffset(ZoneOffset.UTC) : null)
      .set(COMPLETED_DATE, migrationJob.getCompletedDate() != null
        ? migrationJob.getCompletedDate().toInstant().atOffset(ZoneOffset.UTC) : null)
      .set(ERROR, migrationJob.getErrorMessage());
  }

  private AsyncMigrationJob mapRowToAsyncMigrationJob(Row row) {
    AsyncMigrationJob asyncMigrationJob = new AsyncMigrationJob()
      .withId(row.getUUID(ID).toString())
      .withMigrations(Arrays.asList(row.getArrayOfStrings(MIGRATIONS)))
      .withErrorMessage(row.getString(ERROR))
      .withStatus(Arrays.stream(AsyncMigrationJob.Status.values())
        .filter(s -> s.value().equals(row.getString(STATUS)))
        .findFirst()
        .orElse(null));

    if (row.getOffsetDateTime(STARTED_DATE) != null) {
      asyncMigrationJob.withStartedDate(
        Date.from(row.getOffsetDateTime(STARTED_DATE).toInstant()));
    }
    if (row.getOffsetDateTime(COMPLETED_DATE) != null) {
      asyncMigrationJob.withCompletedDate(
        Date.from(row.getOffsetDateTime(COMPLETED_DATE).toInstant()));
    }
    return asyncMigrationJob;
  }

}
