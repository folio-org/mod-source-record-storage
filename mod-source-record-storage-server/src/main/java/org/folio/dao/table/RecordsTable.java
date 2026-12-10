package org.folio.dao.table;

import static org.folio.dao.sql.ColumnValues.quote;

import java.util.List;
import java.util.Set;

/**
 * Names of the {@code records_lb} table and its columns.
 */
public final class RecordsTable {

  public static final String TABLE = "records_lb";

  public static final String ID = "id";
  public static final String SNAPSHOT_ID = "snapshot_id";
  public static final String MATCHED_ID = "matched_id";
  public static final String GENERATION = "generation";
  public static final String RECORD_TYPE = "record_type";
  public static final String EXTERNAL_ID = "external_id";
  public static final String STATE = "state";
  public static final String LEADER_RECORD_STATUS = "leader_record_status";
  /**
   * A keyword: quote it in SQL text, {@code "order"}.
   */
  public static final String ORDER = "order";
  public static final String SUPPRESS_DISCOVERY = "suppress_discovery";
  public static final String CREATED_BY_USER_ID = "created_by_user_id";
  public static final String CREATED_DATE = "created_date";
  public static final String UPDATED_BY_USER_ID = "updated_by_user_id";
  public static final String UPDATED_DATE = "updated_date";
  public static final String EXTERNAL_HRID = "external_hrid";

  /**
   * All columns, in table order.
   */
  public static final List<String> COLUMNS = List.of(
    ID, SNAPSHOT_ID, MATCHED_ID, GENERATION, RECORD_TYPE, EXTERNAL_ID, STATE, LEADER_RECORD_STATUS, ORDER,
    SUPPRESS_DISCOVERY, CREATED_BY_USER_ID, CREATED_DATE, UPDATED_BY_USER_ID, UPDATED_DATE, EXTERNAL_HRID);

  public static final Set<String> COLUMN_SET = Set.copyOf(COLUMNS);

  /**
   * PostgreSQL enum type of the {@link #RECORD_TYPE} column.
   */
  public static final String RECORD_TYPE_TYPE = "record_type";
  /**
   * PostgreSQL enum type of the {@link #STATE} column.
   */
  public static final String STATE_TYPE = "record_state";

  private RecordsTable() {
  }

  /**
   * @return the column qualified with the table name, {@code "records_lb"."column"}, as needed in joins
   */
  public static String qualified(String column) {
    return quote(TABLE) + "." + quote(column);
  }
}
