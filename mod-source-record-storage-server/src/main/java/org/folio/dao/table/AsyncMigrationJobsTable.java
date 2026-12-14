package org.folio.dao.table;

/**
 * Names of the {@code async_migration_jobs} table and its columns.
 */
public final class AsyncMigrationJobsTable {

  public static final String TABLE = "async_migration_jobs";

  public static final String ID = "id";
  /**
   * text[]
   */
  public static final String MIGRATIONS = "migrations";
  public static final String STATUS = "status";
  public static final String STARTED_DATE = "started_date";
  public static final String COMPLETED_DATE = "completed_date";
  public static final String ERROR = "error";

  /**
   * PostgreSQL enum type of the {@link #STATUS} column.
   */
  public static final String STATUS_TYPE = "migration_job_status";

  private AsyncMigrationJobsTable() {
  }
}
