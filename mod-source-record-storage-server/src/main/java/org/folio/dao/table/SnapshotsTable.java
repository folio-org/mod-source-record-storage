package org.folio.dao.table;

import java.util.List;
import java.util.Set;

/**
 * Names of the {@code snapshots_lb} table and its columns.
 */
public final class SnapshotsTable {

  public static final String TABLE = "snapshots_lb";

  public static final String ID = "id";
  public static final String STATUS = "status";
  public static final String PROCESSING_STARTED_DATE = "processing_started_date";
  public static final String CREATED_BY_USER_ID = "created_by_user_id";
  public static final String CREATED_DATE = "created_date";
  public static final String UPDATED_BY_USER_ID = "updated_by_user_id";
  public static final String UPDATED_DATE = "updated_date";

  /**
   * All columns, in table order.
   */
  public static final List<String> COLUMNS = List.of(
    ID, STATUS, PROCESSING_STARTED_DATE, CREATED_BY_USER_ID, CREATED_DATE, UPDATED_BY_USER_ID, UPDATED_DATE);

  public static final Set<String> COLUMN_SET = Set.copyOf(COLUMNS);

  /**
   * PostgreSQL enum type of the {@link #STATUS} column.
   */
  public static final String STATUS_TYPE = "job_execution_status";

  private SnapshotsTable() {
  }
}
