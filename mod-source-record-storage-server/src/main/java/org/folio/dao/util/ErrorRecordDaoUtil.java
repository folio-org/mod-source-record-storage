package org.folio.dao.util;

import static org.folio.dao.table.ErrorRecordsTable.CONTENT;
import static org.folio.dao.table.ErrorRecordsTable.DESCRIPTION;
import static org.folio.dao.table.ErrorRecordsTable.ID;
import static org.folio.dao.table.ErrorRecordsTable.TABLE;

import io.vertx.core.Future;
import io.vertx.core.json.JsonObject;
import io.vertx.sqlclient.Row;
import io.vertx.sqlclient.RowSet;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import org.apache.commons.lang3.StringUtils;
import org.folio.dao.sql.ColumnValues;
import org.folio.dao.sql.Sql;
import org.folio.dao.util.executor.QueryExecutor;
import org.folio.rest.jaxrs.model.ErrorRecord;

/**
 * Utility class for managing {@link ErrorRecord}
 */
public final class ErrorRecordDaoUtil {

  public static final String ERROR_RECORD_CONTENT = "error_record_content";

  private ErrorRecordDaoUtil() { }

  /**
   * Searches for {@link ErrorRecord} by id using {@link QueryExecutor}
   *
   * @param queryExecutor query executor
   * @param id            id
   * @return future with optional ErrorRecord
   */
  public static Future<Optional<ErrorRecord>> findById(QueryExecutor queryExecutor, String id) {
    return queryExecutor.execute(Sql.of("SELECT * FROM " + TABLE + " WHERE " + ID + " = ?", UUID.fromString(id)))
      .map(ErrorRecordDaoUtil::toSingleOptionalErrorRecord);
  }

  /**
   * Saves {@link ErrorRecord} to the db using {@link QueryExecutor}
   *
   * @param queryExecutor query executor
   * @param errorRecord   error record
   * @return future with updated ErrorRecord
   */
  public static Future<ErrorRecord> save(QueryExecutor queryExecutor, ErrorRecord errorRecord) {
    return queryExecutor.execute(toColumnValues(errorRecord, false).toUpsert(TABLE, ID).append(" RETURNING *"))
      .map(ErrorRecordDaoUtil::toSingleErrorRecord);
  }

  /**
   * Statement that inserts the error record, or updates its content and description when an error record
   * with its id exists. The SQL is the same for every error record, so a list of them can be sent as one batch.
   *
   * @param errorRecord error record
   * @return upsert statement
   */
  public static Sql toUpsert(ErrorRecord errorRecord) {
    return toColumnValues(errorRecord, true).toUpsert(TABLE, ID);
  }

  /**
   * @param withNullContent whether a null content is written; when it is not, a conflicting error record
   *                        keeps its content
   */
  private static ColumnValues toColumnValues(ErrorRecord errorRecord, boolean withNullContent) {
    ColumnValues values = ColumnValues.withNulls()
      .set(ID, StringUtils.isNotEmpty(errorRecord.getId()) ? UUID.fromString(errorRecord.getId()) : null);
    String content = toContent(errorRecord.getContent());
    if (withNullContent || content != null) {
      values.set(CONTENT, content);
    }
    return values.set(DESCRIPTION, errorRecord.getDescription());
  }

  /**
   * Convert database query result {@link Row} to {@link ErrorRecord}
   *
   * @param row query result row
   * @return ErrorRecord
   */
  public static ErrorRecord toErrorRecord(Row row) {
    return new ErrorRecord()
      .withId(row.getUUID(ID).toString())
      .withContent(row.getString(CONTENT))
      .withDescription(row.getString(DESCRIPTION));
  }

  /**
   * Convert database query result {@link Row} to {@link ErrorRecord}
   *
   * @param row query result row
   * @return ErrorRecord
   */
  public static ErrorRecord toJoinedErrorRecord(Row row) {
    ErrorRecord errorRecord = new ErrorRecord();
    UUID id = row.getUUID(ID);
    if (Objects.nonNull(id)) {
      errorRecord.withId(id.toString());
    }
    return errorRecord
      .withContent(row.getString(ERROR_RECORD_CONTENT))
      .withDescription(row.getString(DESCRIPTION));
  }

  /**
   * Convert database query result {@link Row} to {@link Optional} {@link ErrorRecord}
   *
   * @param rowSet query row set
   * @return optional ErrorRecord
   */
  public static Optional<ErrorRecord> toSingleOptionalErrorRecord(RowSet<Row> rowSet) {
    return rowSet.size() == 0 ? Optional.empty() : Optional.of(toErrorRecord(rowSet.iterator().next()));
  }

  private static String toContent(Object content) {
    if (Objects.isNull(content)) {
      return null;
    }
    return content instanceof String contentString ? contentString : JsonObject.mapFrom(content).encode();
  }

  private static ErrorRecord toSingleErrorRecord(RowSet<Row> rows) {
    return toErrorRecord(rows.iterator().next());
  }
}
