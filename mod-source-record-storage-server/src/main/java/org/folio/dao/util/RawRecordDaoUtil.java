package org.folio.dao.util;

import static org.folio.dao.table.RawRecordsTable.CONTENT;
import static org.folio.dao.table.RawRecordsTable.ID;
import static org.folio.dao.table.RawRecordsTable.TABLE;

import io.vertx.core.Future;
import io.vertx.sqlclient.Row;
import io.vertx.sqlclient.RowSet;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import org.apache.commons.lang3.StringUtils;
import org.folio.dao.sql.ColumnValues;
import org.folio.dao.sql.Sql;
import org.folio.dao.util.executor.QueryExecutor;
import org.folio.rest.jaxrs.model.RawRecord;

/**
 * Utility class for managing {@link RawRecord}
 */
public final class RawRecordDaoUtil {

  public static final String RAW_RECORD_CONTENT = "raw_record_content";

  private RawRecordDaoUtil() { }

  /**
   * Searches for {@link RawRecord} by id using {@link QueryExecutor}
   *
   * @param queryExecutor query executor
   * @param id            id
   * @return future with optional RawRecord
   */
  public static Future<Optional<RawRecord>> findById(QueryExecutor queryExecutor, String id) {
    return queryExecutor.execute(Sql.of("SELECT * FROM " + TABLE + " WHERE " + ID + " = ?", UUID.fromString(id)))
      .map(RawRecordDaoUtil::toSingleOptionalRawRecord);
  }

  /**
   * Saves {@link RawRecord} to the db using {@link QueryExecutor}
   *
   * @param queryExecutor query executor
   * @param rawRecord     raw record
   * @return future with updated RawRecord
   */
  public static Future<RawRecord> save(QueryExecutor queryExecutor, RawRecord rawRecord) {
    return queryExecutor.execute(toUpsert(rawRecord).append(" RETURNING *"))
      .map(RawRecordDaoUtil::toSingleRawRecord);
  }

  /**
   * Statement that inserts the raw record, or updates its content when a raw record with its id exists.
   * The SQL is the same for every raw record, so a list of them can be sent as one batch.
   *
   * @param rawRecord raw record
   * @return upsert statement
   */
  public static Sql toUpsert(RawRecord rawRecord) {
    return ColumnValues.withNulls()
      .set(ID, StringUtils.isNotEmpty(rawRecord.getId()) ? UUID.fromString(rawRecord.getId()) : null)
      .set(CONTENT, rawRecord.getContent())
      .toUpsert(TABLE, ID);
  }

  /**
   * Convert database query result {@link Row} to {@link RawRecord}
   *
   * @param row query result row
   * @return RawRecord
   */
  public static RawRecord toRawRecord(Row row) {
    return new RawRecord()
      .withId(row.getUUID(ID).toString())
      .withContent(row.getString(CONTENT));
  }

  /**
   * Convert database query result {@link Row} to {@link RawRecord}
   *
   * @param row query result row
   * @return RawRecord
   */
  public static RawRecord toJoinedRawRecord(Row row) {
    RawRecord rawRecord = new RawRecord();
    UUID id = row.getUUID(ID);
    if (Objects.nonNull(id)) {
      rawRecord.withId(id.toString());
    }
    return rawRecord
      .withContent(row.getString(RAW_RECORD_CONTENT));
  }

  /**
   * Convert database query result {@link Row} to {@link Optional} {@link RawRecord}
   *
   * @param rowSet query row set
   * @return optional RawRecord
   */
  public static Optional<RawRecord> toSingleOptionalRawRecord(RowSet<Row> rowSet) {
    return rowSet.size() == 0 ? Optional.empty() : Optional.of(toRawRecord(rowSet.iterator().next()));
  }

  private static RawRecord toSingleRawRecord(RowSet<Row> rows) {
    return toRawRecord(rows.iterator().next());
  }
}
