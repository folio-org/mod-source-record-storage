package org.folio.dao.util;

import static java.lang.String.format;
import static java.util.stream.Collectors.joining;
import static org.folio.dao.table.SnapshotsTable.COLUMNS;
import static org.folio.dao.table.SnapshotsTable.COLUMN_SET;
import static org.folio.dao.table.SnapshotsTable.CREATED_BY_USER_ID;
import static org.folio.dao.table.SnapshotsTable.CREATED_DATE;
import static org.folio.dao.table.SnapshotsTable.ID;
import static org.folio.dao.table.SnapshotsTable.PROCESSING_STARTED_DATE;
import static org.folio.dao.table.SnapshotsTable.STATUS;
import static org.folio.dao.table.SnapshotsTable.STATUS_TYPE;
import static org.folio.dao.table.SnapshotsTable.TABLE;
import static org.folio.dao.table.SnapshotsTable.UPDATED_BY_USER_ID;
import static org.folio.dao.table.SnapshotsTable.UPDATED_DATE;

import io.vertx.core.Future;
import io.vertx.sqlclient.Row;
import io.vertx.sqlclient.RowSet;
import io.vertx.sqlclient.SqlResult;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import javax.ws.rs.BadRequestException;
import javax.ws.rs.NotFoundException;
import org.apache.commons.lang3.StringUtils;
import org.folio.dao.sql.OrderBy;
import org.folio.dao.sql.Sql;
import org.folio.dao.sql.SqlCondition;
import org.folio.dao.util.executor.QueryExecutor;
import org.folio.rest.jaxrs.model.Metadata;
import org.folio.rest.jaxrs.model.Snapshot;
import org.folio.rest.jaxrs.model.Snapshot.Status;

/**
 * Utility class for managing {@link Snapshot}
 */
public final class SnapshotDaoUtil {

  public static final String SNAPSHOT_NOT_STARTED_MESSAGE_TEMPLATE = "Date when processing started is not set, expected snapshot status is PARSING_IN_PROGRESS, actual - %s";
  public static final String SNAPSHOT_NOT_FOUND_TEMPLATE = "Snapshot with id '%s' was not found";

  private static final String SELECT_ALL = "SELECT * FROM " + TABLE;

  private SnapshotDaoUtil() { }

  /**
   * Searches for {@link Snapshot} by {@link SqlCondition} and ordered by {@link OrderBy} with offset and limit
   * using {@link QueryExecutor}
   *
   * @param queryExecutor query executor
   * @param condition     condition
   * @param orderBy       order
   * @param offset        offset
   * @param limit         limit
   * @return future with {@link List} of {@link Snapshot}
   */
  public static Future<List<Snapshot>> findByCondition(QueryExecutor queryExecutor, SqlCondition condition,
                                                       OrderBy orderBy, int offset, int limit) {
    return queryExecutor.execute(Sql.of(SELECT_ALL)
        .append(condition.toWhere())
        .append(orderBy.toSql())
        .append(" OFFSET ? LIMIT ?", offset, limit))
      .map(SnapshotDaoUtil::toSnapshots);
  }

  /**
   * Count query by {@link SqlCondition}
   *
   * @param queryExecutor query executor
   * @param condition     condition
   * @return future with count
   */
  public static Future<Integer> countByCondition(QueryExecutor queryExecutor, SqlCondition condition) {
    return queryExecutor.execute(Sql.of("SELECT count(*) FROM " + TABLE).append(condition.toWhere()))
      .map(rows -> rows.iterator().next().getInteger(0));
  }

  /**
   * Searches for {@link Snapshot} by id using {@link QueryExecutor}
   *
   * @param queryExecutor query executor
   * @param id            id
   * @return future with optional Snapshot
   */
  public static Future<Optional<Snapshot>> findById(QueryExecutor queryExecutor, String id) {
    return queryExecutor.execute(Sql.of(SELECT_ALL + " WHERE " + ID + " = ?", UUID.fromString(id)))
      .map(SnapshotDaoUtil::toSingleOptionalSnapshot);
  }

  /**
   * Saves {@link Snapshot} to the db using {@link QueryExecutor}, updating it when a snapshot with its id exists.
   * Only the properties that are set are written.
   *
   * @param queryExecutor query executor
   * @param snapshot      snapshot
   * @return future with updated Snapshot
   */
  public static Future<Snapshot> save(QueryExecutor queryExecutor, Snapshot snapshot) {
    Map<String, Object> values = toColumnValues(setProcessingStartedDate(snapshot));
    String columns = String.join(", ", values.keySet());
    String updates = values.keySet().stream()
      .map(column -> column + " = EXCLUDED." + column)
      .collect(joining(", "));
    return queryExecutor.execute(Sql.of("INSERT INTO " + TABLE + " (" + columns + ") VALUES ")
        .append(toValuesRow(values))
        .append(" ON CONFLICT (" + ID + ") DO UPDATE SET " + updates + " RETURNING *"))
      .map(SnapshotDaoUtil::toSingleSnapshot);
  }

  /**
   * Saves {@link List} of {@link Snapshot} to the db using {@link QueryExecutor}
   *
   * @param queryExecutor query executor
   * @param snapshots     list of snapshots
   * @return future with saved List of Snapshot
   */
  public static Future<List<Snapshot>> save(QueryExecutor queryExecutor, List<Snapshot> snapshots) {
    if (snapshots.isEmpty()) {
      return Future.succeededFuture(List.of());
    }
    List<Sql> rows = snapshots.stream()
      .map(snapshot -> toValuesRow(toAllColumnValues(setProcessingStartedDate(snapshot))))
      .toList();
    return queryExecutor.execute(Sql.of("INSERT INTO " + TABLE + " (" + String.join(", ", COLUMNS) + ") VALUES ")
        .append(Sql.join(", ", rows))
        .append(" RETURNING *"))
      .map(SnapshotDaoUtil::toSnapshots);
  }

  /**
   * Updates {@link Snapshot} in the db using {@link QueryExecutor}. Only the properties that are set are written.
   *
   * @param queryExecutor query executor
   * @param snapshot      snapshot to update
   * @return future of updated Snapshot
   */
  public static Future<Snapshot> update(QueryExecutor queryExecutor, Snapshot snapshot) {
    Map<String, Object> values = toColumnValues(setProcessingStartedDate(snapshot));
    List<Sql> assignments = values.entrySet().stream()
      .map(entry -> Sql.of(entry.getKey() + " = ").append(toPlaceholder(entry.getKey(), entry.getValue())))
      .toList();
    return queryExecutor.execute(Sql.of("UPDATE " + TABLE + " SET ")
        .append(Sql.join(", ", assignments))
        .append(" WHERE " + ID + " = ? RETURNING *", UUID.fromString(snapshot.getJobExecutionId())))
      .map(SnapshotDaoUtil::toSingleOptionalSnapshot)
      .map(optionalSnapshot -> optionalSnapshot.orElseThrow(
        () -> new NotFoundException(format(SNAPSHOT_NOT_FOUND_TEMPLATE, snapshot.getJobExecutionId()))));
  }

  /**
   * Deletes {@link Snapshot} by id using {@link QueryExecutor}
   *
   * @param queryExecutor query executor
   * @param id            id
   * @return future with boolean whether Snapshot deleted
   */
  public static Future<Boolean> delete(QueryExecutor queryExecutor, String id) {
    return queryExecutor.execute(Sql.of("DELETE FROM " + TABLE + " WHERE " + ID + " = ?", UUID.fromString(id)))
      .map(rowSet -> rowSet.rowCount() == 1);
  }

  /**
   * Deletes all {@link Snapshot} using {@link QueryExecutor}
   *
   * @param queryExecutor query executor
   * @return future of number of Snapshot deleted
   */
  public static Future<Integer> deleteAll(QueryExecutor queryExecutor) {
    return queryExecutor.execute(Sql.of("DELETE FROM " + TABLE))
      .map(SqlResult::rowCount);
  }

  /**
   * Convert database query result {@link Row} to {@link Snapshot}
   *
   * @param row query result row
   * @return Snapshot
   */
  public static Snapshot toSnapshot(Row row) {
    Snapshot snapshot = new Snapshot()
      .withJobExecutionId(row.getValue(ID).toString())
      .withStatus(Arrays.stream(Status.values())
        .filter(s -> s.value().equals(row.getString(STATUS)))
        .findFirst().orElse(null));

    if (Objects.nonNull(row.getOffsetDateTime(PROCESSING_STARTED_DATE))) {
      snapshot.withProcessingStartedDate(Date.from(row.getOffsetDateTime(PROCESSING_STARTED_DATE).toInstant()));
    }
    Metadata metadata = new Metadata();
    if (Objects.nonNull(row.getValue(CREATED_BY_USER_ID))) {
      metadata.withCreatedByUserId(row.getValue(CREATED_BY_USER_ID).toString());
    }
    if (Objects.nonNull(row.getOffsetDateTime(CREATED_DATE))) {
      metadata.withCreatedDate(Date.from(row.getOffsetDateTime(CREATED_DATE).toInstant()));
    }
    if (Objects.nonNull(row.getValue(UPDATED_BY_USER_ID))) {
      metadata.withUpdatedByUserId(row.getValue(UPDATED_BY_USER_ID).toString());
    }
    if (Objects.nonNull(row.getOffsetDateTime(UPDATED_DATE))) {
      metadata.withUpdatedDate(Date.from(row.getOffsetDateTime(UPDATED_DATE).toInstant()));
    }
    return snapshot.withMetadata(metadata);
  }

  /**
   * Get {@link SqlCondition} to filter by snapshot status
   *
   * @param status snapshot status
   * @return condition
   * @throws BadRequestException when the status is unknown
   */
  public static SqlCondition filterSnapshotByStatus(String status) {
    if (StringUtils.isNotEmpty(status)) {
      try {
        return SqlCondition.of(STATUS + " = ?::" + STATUS_TYPE, Status.valueOf(status).value());
      } catch (Exception e) {
        throw new BadRequestException(format("Unknown job execution status %s", status));
      }
    }
    return SqlCondition.none();
  }

  /**
   * Convert {@link List} of {@link String} to {@link OrderBy}
   *
   * Relies on strong convention between dto property name and database column name.
   * Property name being lower camel case and column name being lower snake case of the property name.
   *
   * @param orderBy   list of order strings i.e. 'order,ASC' or 'state'
   * @param forOffset flag to ensure an order is applied
   * @return order
   * @throws BadRequestException when a property is not a snapshot column, or a direction is unknown
   */
  public static OrderBy toSnapshotOrderBy(List<String> orderBy, boolean forOffset) {
    return OrderBy.parse(orderBy, COLUMN_SET, forOffset, ID);
  }

  /**
   * The values of the properties that are set, by column, in table order.
   */
  private static Map<String, Object> toColumnValues(Snapshot snapshot) {
    Map<String, Object> values = new LinkedHashMap<>();
    toAllColumnValues(snapshot).forEach((column, value) -> {
      if (value != null) {
        values.put(column, value);
      }
    });
    return values;
  }

  /**
   * The values of all the columns, null when not set, in table order.
   */
  private static Map<String, Object> toAllColumnValues(Snapshot snapshot) {
    Map<String, Object> values = new LinkedHashMap<>();
    values.put(ID, StringUtils.isNotEmpty(snapshot.getJobExecutionId()) ? UUID.fromString(snapshot.getJobExecutionId()) : null);
    values.put(STATUS, Objects.nonNull(snapshot.getStatus()) ? snapshot.getStatus().value() : null);
    values.put(PROCESSING_STARTED_DATE, toOffsetDateTime(snapshot.getProcessingStartedDate()));
    Metadata metadata = snapshot.getMetadata();
    values.put(CREATED_BY_USER_ID, metadata != null ? toUuid(metadata.getCreatedByUserId()) : null);
    values.put(CREATED_DATE, metadata != null ? toOffsetDateTime(metadata.getCreatedDate()) : null);
    values.put(UPDATED_BY_USER_ID, metadata != null ? toUuid(metadata.getUpdatedByUserId()) : null);
    values.put(UPDATED_DATE, metadata != null ? toOffsetDateTime(metadata.getUpdatedDate()) : null);
    return values;
  }

  /**
   * {@code (?, ?::job_execution_status, ...)} with the values bound.
   */
  private static Sql toValuesRow(Map<String, Object> values) {
    List<Sql> placeholders = new ArrayList<>();
    values.forEach((column, value) -> placeholders.add(toPlaceholder(column, value)));
    return Sql.of("(").append(Sql.join(", ", placeholders)).append(")");
  }

  private static Sql toPlaceholder(String column, Object value) {
    return Sql.of(STATUS.equals(column) ? "?::" + STATUS_TYPE : "?", value);
  }

  private static UUID toUuid(String value) {
    return value != null ? UUID.fromString(value) : null;
  }

  private static OffsetDateTime toOffsetDateTime(Date date) {
    return date != null ? date.toInstant().atOffset(ZoneOffset.UTC) : null;
  }

  private static Snapshot toSingleSnapshot(RowSet<Row> rows) {
    return toSnapshot(rows.iterator().next());
  }

  private static Optional<Snapshot> toSingleOptionalSnapshot(RowSet<Row> rows) {
    return rows.rowCount() == 1 ? Optional.of(toSnapshot(rows.iterator().next())) : Optional.empty();
  }

  private static List<Snapshot> toSnapshots(RowSet<Row> rows) {
    return rows.stream()
      .map(SnapshotDaoUtil::toSnapshot)
      .toList();
  }

  private static Snapshot setProcessingStartedDate(Snapshot snapshot) {
    if (Snapshot.Status.PARSING_IN_PROGRESS.equals(snapshot.getStatus())) {
      snapshot.setProcessingStartedDate(new Date());
    }
    return snapshot;
  }

}
