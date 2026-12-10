package org.folio.dao.util;

import static com.google.common.base.CaseFormat.LOWER_CAMEL;
import static com.google.common.base.CaseFormat.LOWER_UNDERSCORE;
import static java.lang.String.format;

import static org.folio.dao.table.RecordsTable.COLUMN_SET;
import static org.folio.dao.table.RecordsTable.CREATED_BY_USER_ID;
import static org.folio.dao.table.RecordsTable.CREATED_DATE;
import static org.folio.dao.table.RecordsTable.EXTERNAL_HRID;
import static org.folio.dao.table.RecordsTable.EXTERNAL_ID;
import static org.folio.dao.table.RecordsTable.GENERATION;
import static org.folio.dao.table.RecordsTable.ID;
import static org.folio.dao.table.RecordsTable.LEADER_RECORD_STATUS;
import static org.folio.dao.table.RecordsTable.MATCHED_ID;
import static org.folio.dao.table.RecordsTable.ORDER;
import static org.folio.dao.table.RecordsTable.RECORD_TYPE;
import static org.folio.dao.table.RecordsTable.RECORD_TYPE_TYPE;
import static org.folio.dao.table.RecordsTable.SNAPSHOT_ID;
import static org.folio.dao.table.RecordsTable.STATE;
import static org.folio.dao.table.RecordsTable.STATE_TYPE;
import static org.folio.dao.table.RecordsTable.SUPPRESS_DISCOVERY;
import static org.folio.dao.table.RecordsTable.TABLE;
import static org.folio.dao.table.RecordsTable.UPDATED_BY_USER_ID;
import static org.folio.dao.table.RecordsTable.UPDATED_DATE;
import static org.folio.dao.table.RecordsTable.qualified;

import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.Date;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Function;
import javax.ws.rs.BadRequestException;
import javax.ws.rs.NotFoundException;

import io.vertx.core.Future;
import io.vertx.sqlclient.Row;
import io.vertx.sqlclient.RowSet;
import org.apache.commons.lang3.ObjectUtils;
import org.apache.commons.lang3.StringUtils;
import org.folio.dao.sql.ColumnValues;
import org.folio.dao.sql.OrderBy;
import org.folio.dao.sql.Sql;
import org.folio.dao.sql.SqlCondition;
import org.folio.dao.util.executor.QueryExecutor;
import org.folio.rest.jaxrs.model.StrippedParsedRecord;

import org.folio.rest.jaxrs.model.AdditionalInfo;
import org.folio.rest.jaxrs.model.ExternalIdsHolder;
import org.folio.rest.jaxrs.model.Metadata;
import org.folio.rest.jaxrs.model.Record;
import org.folio.rest.jaxrs.model.Record.State;
import org.folio.rest.jaxrs.model.SourceRecord;

/**
 * Utility class for managing {@link Record}
 */
public final class RecordDaoUtil {

  public static final String RECORD_NOT_FOUND_TEMPLATE = "Record with id '%s' was not found";

  private static final String SELECT_ALL = "SELECT * FROM " + TABLE;
  private static final String LIKE_OPERATOR = "%";
  private static final List<String> DELETED_LEADER_RECORD_STATUS = Arrays.asList("d", "s", "x");

  private RecordDaoUtil() {}

  /**
   * Get {@link SqlCondition} for provided external id and {@link IdType}
   *
   * @param externalId external id
   * @param idType     external id type
   * @return condition
   */
  public static SqlCondition getExternalIdCondition(String externalId, IdType idType) {
    return getIdCondition(idType, column -> SqlCondition.of(column + " = ?", toUUID(externalId)));
  }


  /**
   * Get {@link SqlCondition} where in external list ids and {@link IdType}
   *
   * @param externalIds list of external id
   * @param idType      external id type
   * @return condition
   */
  public static SqlCondition getExternalIdsCondition(List<String> externalIds, IdType idType) {
    return getIdCondition(idType, column -> SqlCondition.of(column + " = ANY(?)", (Object) toUUIDs(externalIds)));
  }


  /**
   * Get {@link SqlCondition} where in external list ids and {@link IdType} and match by qualifier value
   *
   * @param externalIds list of external id
   * @param idType      external id type
   * @param qualifier qualifier type and value
   * @return condition
   */
  public static SqlCondition getExternalIdsConditionWithQualifier(List<String> externalIds, IdType idType,
                                                                  MatchField.QualifierMatch qualifier) {
    // unlike the conditions without qualifier, it also filters by the record type of the id type;
    // the id columns are uuid: the qualifier matches their text
    Record.RecordType recordType = getRecordType(idType);
    SqlCondition condition = getIdCondition(idType,
      column -> SqlCondition.of(column + " = ANY(?)", (Object) toUUIDs(externalIds))
        .and(buildQualifierCondition("CAST(" + column + " AS varchar)", qualifier)));
    return recordType == null ? condition : condition.and(filterRecordByType(recordType));
  }


  /**
   * Count query by {@link SqlCondition}
   *
   * @param queryExecutor query executor
   * @param condition     condition
   * @return future with count
   */
  public static Future<Integer> countByCondition(QueryExecutor queryExecutor, SqlCondition condition) {
    return queryExecutor.execute(Sql.of("SELECT COUNT(*) FROM " + TABLE).append(condition.toWhere()))
      .map(rowSet -> rowSet.iterator().next().getInteger(0));
  }


  /**
   * Searches for {@link Record} by {@link SqlCondition} using {@link QueryExecutor}
   *
   * @param queryExecutor query executor
   * @param condition     condition
   * @return future with optional Record
   */
  public static Future<Optional<Record>> findByCondition(QueryExecutor queryExecutor, SqlCondition condition) {
    return queryExecutor.execute(Sql.of(SELECT_ALL)
        .append(condition.toWhere())
        .append(" ORDER BY " + qualified(STATE) + " ASC LIMIT 1"))
      .map(RecordDaoUtil::toSingleOptionalRecord);
  }


  /**
   * Searches for {@link Record} by id using {@link QueryExecutor}
   *
   * @param queryExecutor query executor
   * @param id            id
   * @return future with optional Record
   */
  public static Future<Optional<Record>> findById(QueryExecutor queryExecutor, String id) {
    return queryExecutor.execute(Sql.of(SELECT_ALL + " WHERE " + qualified(ID) + " = ?", toUUID(id)))
      .map(RecordDaoUtil::toSingleOptionalRecord);
  }


  /**
   * Saves {@link Record} to the db using {@link QueryExecutor}
   *
   * @param queryExecutor query executor
   * @param record        record
   * @return future with updated Record
   */
  public static Future<Record> save(QueryExecutor queryExecutor, Record record) {
    return queryExecutor.execute(toColumnValues(record, false, record.getGeneration())
        .toUpsert(TABLE, ID)
        .append(" RETURNING *"))
      .map(RecordDaoUtil::toSingleRecord);
  }


  /**
   * Updates {@link Record} to the db using {@link QueryExecutor}
   *
   * @param queryExecutor query executor
   * @param record        record to update
   * @return future of updated Record
   */
  public static Future<Record> update(QueryExecutor queryExecutor, Record record) {
    SqlCondition byId = SqlCondition.of(qualified(ID) + " = ?", toUUID(record.getId()));
    return queryExecutor.execute(toColumnValues(record, false, record.getGeneration())
        .toUpdate(TABLE, byId)
        .append(" RETURNING *"))
      .map(RecordDaoUtil::toSingleOptionalRecord)
      .map(optionalRecord -> {
        if (optionalRecord.isPresent()) {
          return optionalRecord.get();
        }
        throw new NotFoundException(format(RECORD_NOT_FOUND_TEMPLATE, record.getId()));
      });
  }


  /**
   * Make sure record has id.
   *
   * @param record record
   * @return record with id
   */
  public static Record ensureRecordHasId(Record record) {
    if (Objects.isNull(record.getId())) {
      record.setId(UUID.randomUUID().toString());
    }
    return record;
  }

  /**
   * Make sure record has matched id.
   *
   * @param record record
   * @return record with matched id
   */
  public static Record ensureRecordHasMatchedId(Record record) {
    if (Objects.isNull(record.getMatchedId())) {
      record.setMatchedId(UUID.randomUUID().toString());
    }
    return record;
  }

  /**
   * Make sure record has additional info suppress discovery.
   *
   * @param record record
   * @return record with additional info suppress discovery
   */
  public static Record ensureRecordHasSuppressDiscovery(Record record) {
    if (Objects.isNull(record.getAdditionalInfo()) || Objects.isNull(record.getAdditionalInfo().getSuppressDiscovery())) {
      record.setAdditionalInfo(new AdditionalInfo().withSuppressDiscovery(false));
    }
    return record;
  }

  /**
   * Make sure all associated records have record id for foreign key.
   *
   * @param record record
   * @return record with all foreign keys set
   */
  public static Record ensureRecordForeignKeys(Record record) {
    if (Objects.nonNull(record.getRawRecord())) {
      record.getRawRecord().setId(record.getId());
    }
    if (Objects.nonNull(record.getParsedRecord())) {
      record.getParsedRecord().setId(record.getId());
    }
    if (Objects.nonNull(record.getErrorRecord())) {
      record.getErrorRecord().setId(record.getId());
    }
    return record;
  }

  /**
   * Convert database query result {@link Row} to {@link SourceRecord}
   *
   * @param row query result row
   * @return SourceRecord
   */
  public static SourceRecord toSourceRecord(Row row) {
    SourceRecord sourceRecord = new SourceRecord();
    if (Objects.nonNull(row.getUUID(ID))) {
      sourceRecord.withRecordId(row.getUUID(ID).toString());
    }
    if (Objects.nonNull(row.getUUID(SNAPSHOT_ID))) {
      sourceRecord.withSnapshotId(row.getUUID(SNAPSHOT_ID).toString());
    }
    if (Objects.nonNull(row.getValue(RECORD_TYPE))) {
      sourceRecord.withRecordType(row.get(SourceRecord.RecordType.class, RECORD_TYPE));
    }

    String leaderStatus = row.getString(LEADER_RECORD_STATUS);
    State recordState = Arrays.stream(State.values())
      .filter(s -> s.value().equals(row.getString(STATE)))
      .findFirst()
      .orElse(null);

    sourceRecord.withOrder(row.getInteger(ORDER))
      .withDeleted((State.DELETED.equals(recordState)) || DELETED_LEADER_RECORD_STATUS.contains(leaderStatus));

    return sourceRecord
      .withAdditionalInfo(toAdditionalInfo(row))
      .withExternalIdsHolder(toExternalIdsHolder(row))
      .withMetadata(toMetadata(row));
  }

  /**
   * Convert {@link Record} to {@link SourceRecord}
   *
   * @param record Record
   * @return SourceRecord
   */
  public static SourceRecord toSourceRecord(Record record) {
    SourceRecord sourceRecord = new SourceRecord()
      .withRecordId(record.getMatchedId())
      .withSnapshotId(record.getSnapshotId())
      .withGeneration(record.getGeneration());
    if (Objects.nonNull(record.getRecordType())) {
      sourceRecord.withRecordType(SourceRecord.RecordType.valueOf(record.getRecordType().toString()));
    }
    if (Objects.nonNull(record.getState())) {
      sourceRecord.withDeleted(record.getState().equals(State.DELETED));
    }
    return sourceRecord
      .withOrder(record.getOrder())
      .withParsedRecord(record.getParsedRecord())
      .withAdditionalInfo(record.getAdditionalInfo())
      .withExternalIdsHolder(record.getExternalIdsHolder())
      .withMetadata(record.getMetadata());
  }

  /**
   * Convert database query result {@link Row} to {@link Record}
   *
   * @param row query result row
   * @return Record
   */
  public static Record toRecord(Row row) {
    Record recordDto = new Record();
    if (Objects.nonNull(row.getUUID(ID))) {
      recordDto.withId(row.getUUID(ID).toString());
    }
    if (Objects.nonNull(row.getUUID(SNAPSHOT_ID))) {
      recordDto.withSnapshotId(row.getUUID(SNAPSHOT_ID).toString());
    }
    if (Objects.nonNull(row.getUUID(MATCHED_ID))) {
      recordDto.withMatchedId(row.getUUID(MATCHED_ID).toString());
    }
    if (Objects.nonNull(row.getString(RECORD_TYPE))) {
      recordDto.withRecordType(row.get(Record.RecordType.class, RECORD_TYPE));
    }
    if (Objects.nonNull(row.getString(STATE))) {
      recordDto.withState(row.get(Record.State.class, STATE));
    }

    recordDto
      .withOrder(row.getInteger(ORDER))
      .withGeneration(row.getInteger(GENERATION))
      .withLeaderRecordStatus(row.getString(LEADER_RECORD_STATUS))
      .withDeleted(recordDto.getState().equals(State.DELETED)
        || DELETED_LEADER_RECORD_STATUS.contains(recordDto.getLeaderRecordStatus()));

    return recordDto
      .withAdditionalInfo(toAdditionalInfo(row))
      .withExternalIdsHolder(toExternalIdsHolder(row))
      .withMetadata(toMetadata(row));
  }

  public static StrippedParsedRecord toStrippedParsedRecord(Row row) {
    return new StrippedParsedRecord()
      .withId(row.getUUID(ID).toString())
      .withRecordType(StrippedParsedRecord.RecordType.valueOf(row.getString(RECORD_TYPE)))
      .withRecordState(StrippedParsedRecord.RecordState.valueOf(row.getString(STATE)))
      // the stripped records have the external id only, not the external hrid
      .withExternalIdsHolder(toExternalIdsHolder(Record.RecordType.valueOf(row.getString(RECORD_TYPE)),
        row.getUUID(EXTERNAL_ID), null));
  }


  public static String getExternalId(ExternalIdsHolder externalIdsHolder, Record.RecordType recordType) {
    if (Objects.isNull(externalIdsHolder)) {
      return null;
    }
    if (Record.RecordType.MARC_BIB == recordType) {
      return externalIdsHolder.getInstanceId();
    } else if (Record.RecordType.MARC_HOLDING == recordType) {
      return externalIdsHolder.getHoldingsId();
    } else if (Record.RecordType.MARC_AUTHORITY == recordType) {
      return externalIdsHolder.getAuthorityId();
    }
    return null;
  }

  public static IdType getExternalIdType(Record.RecordType recordType) {
    if (Record.RecordType.MARC_BIB == recordType) {
      return IdType.INSTANCE;
    } else if (Record.RecordType.MARC_HOLDING == recordType) {
      return IdType.HOLDINGS;
    } else if (Record.RecordType.MARC_AUTHORITY == recordType) {
      return IdType.AUTHORITY;
    }
    return null;
  }

  public static String getExternalHrid(ExternalIdsHolder externalIdsHolder, Record.RecordType recordType) {
    if (Objects.isNull(externalIdsHolder)) {
      return null;
    }
    if (Record.RecordType.MARC_BIB == recordType) {
      return externalIdsHolder.getInstanceHrid();
    } else if (Record.RecordType.MARC_HOLDING == recordType) {
      return externalIdsHolder.getHoldingsHrid();
    } else if (Record.RecordType.MARC_AUTHORITY == recordType) {
      return externalIdsHolder.getAuthorityHrid();
    }
    return null;
  }

  /**
   * Statement that inserts the record, with the given generation. Every column is written, also when null,
   * so the SQL is the same for every record and a list of them can be sent as one batch.
   *
   * @param record     record
   * @param generation generation to write, in place of the generation of the record
   * @return insert statement
   */
  public static Sql toInsert(Record record, Integer generation) {
    return toColumnValues(record, true, generation).toInsert(TABLE);
  }

  /**
   * The column values of a record.
   *
   * @param allColumns true: every column, null when the record has no value for it;
   *                   false: the columns that jOOQ's {@code set(record)} wrote, so that the others are not
   *                   overwritten: the order, generation and leader record status always, the others only when
   *                   the record has a value for them
   */
  private static ColumnValues toColumnValues(Record record, boolean allColumns, Integer generation) {
    var recordType = record.getRecordType();
    var additionalInfo = record.getAdditionalInfo();
    var metadata = Objects.requireNonNullElseGet(record.getMetadata(), Metadata::new);
    var externalId = getExternalId(record.getExternalIdsHolder(), recordType);
    var externalHrid = getExternalHrid(record.getExternalIdsHolder(), recordType);
    return ColumnValues.withNulls()
      .setIf(allColumns || StringUtils.isNotEmpty(record.getId()), ID, toUUIDOrNull(record.getId()))
      .setIf(allColumns || StringUtils.isNotEmpty(record.getSnapshotId()), SNAPSHOT_ID,
        toUUIDOrNull(record.getSnapshotId()))
      .setIf(allColumns || StringUtils.isNotEmpty(record.getMatchedId()), MATCHED_ID,
        toUUIDOrNull(record.getMatchedId()))
      .set(GENERATION, generation)
      .setIf(allColumns || Objects.nonNull(recordType), RECORD_TYPE,
        Objects.nonNull(recordType) ? recordType.value() : null, RECORD_TYPE_TYPE)
      .setIf(allColumns || StringUtils.isNotEmpty(externalId), EXTERNAL_ID, toUUIDOrNull(externalId))
      .setIf(allColumns || Objects.nonNull(record.getState()), STATE,
        Objects.nonNull(record.getState()) ? record.getState().value() : null, STATE_TYPE)
      .set(LEADER_RECORD_STATUS, record.getLeaderRecordStatus())
      .set(ORDER, record.getOrder())
      .setIf(allColumns || Objects.nonNull(additionalInfo), SUPPRESS_DISCOVERY,
        Objects.nonNull(additionalInfo) ? additionalInfo.getSuppressDiscovery() : null)
      .setIf(allColumns || StringUtils.isNotEmpty(metadata.getCreatedByUserId()), CREATED_BY_USER_ID,
        toUUIDOrNull(metadata.getCreatedByUserId()))
      .setIf(allColumns || Objects.nonNull(metadata.getCreatedDate()), CREATED_DATE,
        toOffsetDateTime(metadata.getCreatedDate()))
      .setIf(allColumns || StringUtils.isNotEmpty(metadata.getUpdatedByUserId()), UPDATED_BY_USER_ID,
        toUUIDOrNull(metadata.getUpdatedByUserId()))
      .setIf(allColumns || Objects.nonNull(metadata.getUpdatedDate()), UPDATED_DATE,
        toOffsetDateTime(metadata.getUpdatedDate()))
      .setIf(allColumns || StringUtils.isNotEmpty(externalHrid), EXTERNAL_HRID,
        StringUtils.isNotEmpty(externalHrid) ? externalHrid : null);
  }


  /**
   * Get {@link SqlCondition} to filter by record id
   *
   * @param recordId record id to equal
   * @return condition
   */
  public static SqlCondition filterRecordByRecordId(String recordId) {
    if (StringUtils.isNotEmpty(recordId)) {
      return SqlCondition.of(qualified(MATCHED_ID) + " = ?", toUUID(recordId));
    }
    return SqlCondition.none();
  }


  /**
   * Get {@link SqlCondition} to filter by instance id
   *
   * @param externalId instance id to equal
   * @return condition
   */
  public static SqlCondition filterRecordByExternalId(String externalId) {
    if (StringUtils.isNotEmpty(externalId)) {
      return SqlCondition.of(qualified(EXTERNAL_ID) + " = ?", toUUID(externalId));
    }
    return SqlCondition.none();
  }


  /**
   * Get {@link SqlCondition} to filter by external entity hrid
   *
   * @param externalHrid external entity hrid to equal
   * @return condition
   */
  public static SqlCondition filterRecordByExternalHrid(String externalHrid) {
    if (StringUtils.isNotEmpty(externalHrid)) {
      return SqlCondition.of(qualified(EXTERNAL_HRID) + " = ?", externalHrid);
    }
    return SqlCondition.none();
  }


  /**
   * Get {@link SqlCondition} to filter by external entity hrid using specified values
   *
   * @param externalHridValues external entity hrid values to equal
   * @return condition
   */
  public static SqlCondition filterRecordByExternalHridValues(List<String> externalHridValues) {
    return SqlCondition.of(qualified(EXTERNAL_HRID) + " = ANY(?)", (Object) externalHridValues.toArray(new String[0]));
  }


  /**
   * Get {@link SqlCondition} to filter by external entity hrid using specified values and match by qualifier value
   *
   * @param externalHridValues external entity hrid values to equal
   * @param qualifier qualifier type and value
   * @return condition
   */
  public static SqlCondition filterRecordByExternalHridValuesWithQualifier(List<String> externalHridValues, MatchField.QualifierMatch qualifier) {
    return filterRecordByExternalHridValues(externalHridValues)
      .and(buildQualifierCondition(qualified(EXTERNAL_HRID), qualifier));
  }


  /**
   * Get {@link SqlCondition} to filter by snapshotId id
   *
   * @param snapshotId snapshot id to equal
   * @return condition
   */
  public static SqlCondition filterRecordBySnapshotId(String snapshotId) {
    if (StringUtils.isNotEmpty(snapshotId)) {
      return SqlCondition.of(qualified(SNAPSHOT_ID) + " = ?", toUUID(snapshotId));
    }
    return SqlCondition.none();
  }


  /**
   * Get {@link SqlCondition} to filter by type
   *
   * @param type type to equal
   * @return condition
   */
  public static SqlCondition filterRecordByType(String type) {
    if (StringUtils.isNotEmpty(type)) {
      return filterRecordByType(toRecordType(type));
    }
    return SqlCondition.none();
  }


  /**
   * Get {@link SqlCondition} to filter by type
   *
   * @param recordType type to equal
   * @return condition
   */
  public static SqlCondition filterRecordByType(Record.RecordType recordType) {
    return SqlCondition.of(qualified(RECORD_TYPE) + " = ?::" + RECORD_TYPE_TYPE, recordType.value());
  }

  /**
   * Get {@link SqlCondition} to filter by state
   *
   * @param state state to equal
   * @return condition
   */
  public static SqlCondition filterRecordByState(State state) {
    return SqlCondition.of(qualified(STATE) + " = ?::" + STATE_TYPE, state.value());
  }


  /**
   * Get {@link SqlCondition} to filter by state
   *
   * @param state state to equal
   * @return condition
   */
  public static SqlCondition filterRecordByState(String state) {
    if (StringUtils.isNotEmpty(state)) {
      return filterRecordByState(toRecordState(state));
    }
    return SqlCondition.none();
  }


  /**
   * Get {@link SqlCondition} to filter by multiple entity ids values
   *
   * @param multipleRecordIds entity ids values to equal
   * @return condition
   */
  public static SqlCondition filterRecordByMultipleIds(List<String> multipleRecordIds) {
    if (ObjectUtils.isNotEmpty(multipleRecordIds)) {
      return SqlCondition.of(qualified(ID) + " = ANY(?)", (Object) toUUIDs(multipleRecordIds));
    }
    return SqlCondition.none();
  }


  /**
   * Get {@link SqlCondition} to filter by suppressFromDiscovery
   *
   * @param suppressFromDiscovery suppressFromDiscovery to equal
   * @return condition
   */
  public static SqlCondition filterRecordBySuppressFromDiscovery(Boolean suppressFromDiscovery) {
    if (Objects.nonNull(suppressFromDiscovery)) {
      return SqlCondition.of(qualified(SUPPRESS_DISCOVERY) + " = ?", suppressFromDiscovery);
    }
    return SqlCondition.none();
  }


  /**
   * Get {@link SqlCondition} to filter by leader record status
   *
   * @param leaderRecordStatus leader record status to equal
   * @return condition
   */
  public static SqlCondition filterRecordByLeaderRecordStatus(String leaderRecordStatus) {
    if (StringUtils.isNotEmpty(leaderRecordStatus)) {
      return SqlCondition.of(qualified(LEADER_RECORD_STATUS) + " = ?", leaderRecordStatus);
    }
    return SqlCondition.none();
  }


  /**
   * Get {@link SqlCondition} to filter by leader record status list
   *
   * @param statuses leader record statuses to equal
   * @return condition
   */
  public static SqlCondition filterRecordByLeaderRecordStatus(List<String> statuses) {
    if (ObjectUtils.isNotEmpty(statuses)) {
      return SqlCondition.of(qualified(LEADER_RECORD_STATUS) + " = ANY(?)", (Object) statuses.toArray(new String[0]));
    }
    return SqlCondition.none();
  }


  /**
   * Get {@link SqlCondition} to filter by range of updated date
   *
   * @param updatedAfter  updated after to be greater than or equal
   * @param updatedBefore updated before to be less than or equal
   * @return condition
   */
  public static SqlCondition filterRecordByUpdatedDateRange(Date updatedAfter, Date updatedBefore) {
    SqlCondition condition = SqlCondition.none();
    if (Objects.nonNull(updatedAfter)) {
      condition = SqlCondition.of(qualified(UPDATED_DATE) + " >= ?", toOffsetDateTime(updatedAfter));
    }
    if (Objects.nonNull(updatedBefore)) {
      condition = condition.and(SqlCondition.of(qualified(UPDATED_DATE) + " <= ?", toOffsetDateTime(updatedBefore)));
    }
    return condition;
  }


  /**
   * Get {@link SqlCondition} to filter by state ACTUAL or DELETED or ACTUAL and leader record status d, s, or x
   *
   * @param deleted deleted flag
   * @return condition
   */
  public static SqlCondition filterRecordByDeleted(Boolean deleted) {
    if (deleted == null) {
      return filterRecordByState(State.ACTUAL).or(filterRecordByState(State.DELETED));
    }
    SqlCondition condition = filterRecordByState(State.ACTUAL);
    if (deleted) {
      condition = condition.or(filterRecordByState(State.DELETED))
        .or(filterRecordByState(State.ACTUAL).and(filterRecordByLeaderRecordStatus(DELETED_LEADER_RECORD_STATUS)));
    }
    return condition;
  }


  /**
   * Get {@link SqlCondition} to filter by not snapshot id
   *
   * @param snapshotId snapshot id to not equal
   * @return condition
   */
  public static SqlCondition filterRecordByNotSnapshotId(String snapshotId) {
    if (StringUtils.isNotEmpty(snapshotId)) {
      return SqlCondition.of(qualified(SNAPSHOT_ID) + " <> ?", toUUID(snapshotId));
    }
    return SqlCondition.none();
  }


  public static SqlCondition filterRecordByExternalIdNonNull() {
    return SqlCondition.of(qualified(EXTERNAL_ID) + " IS NOT NULL");
  }


  /**
   * Convert {@link List} of {@link String} to {@link List} or {@link OrderField}
   * <p>
   * Relies on strong convention between dto property name and database column name.
   * Property name being lower camel case and column name being lower snake case of the property name.
   *
   * @param orderBy   list of order strings i.e. 'order,ASC' or 'state'
   * @param forOffset flag to ensure an order is applied
   * @return list of sort fields
   */
  public static OrderBy toRecordOrderBy(List<String> orderBy, boolean forOffset) {
    return OrderBy.parse(orderBy, COLUMN_SET, forOffset, ID, TABLE);
  }


  private static Record toSingleRecord(RowSet<Row> rows) {
    return toRecord(rows.iterator().next());
  }

  private static Optional<Record> toSingleOptionalRecord(RowSet<Row> rows) {
    return rows.rowCount() == 1 ? Optional.of(toRecord(rows.iterator().next())) : Optional.empty();
  }

  private static UUID toUUID(String uuid) {
    try {
      return UUID.fromString(uuid);
    } catch (Exception e) {
      throw new BadRequestException(format("Invalid UUID %s", uuid));
    }
  }

  private static UUID[] toUUIDs(List<String> uuids) {
    return uuids.stream().map(RecordDaoUtil::toUUID).toArray(UUID[]::new);
  }

  private static UUID toUUIDOrNull(String uuid) {
    return StringUtils.isNotEmpty(uuid) ? UUID.fromString(uuid) : null;
  }

  private static OffsetDateTime toOffsetDateTime(Date date) {
    return Objects.nonNull(date) ? date.toInstant().atOffset(ZoneOffset.UTC) : null;
  }


  private static Record.RecordType toRecordType(String type) {
    try {
      return Record.RecordType.valueOf(type);
    } catch (Exception e) {
      throw new BadRequestException(format("Unknown record type %s", type));
    }
  }


  private static State toRecordState(String state) {
    try {
      return State.valueOf(state);
    } catch (Exception e) {
      throw new BadRequestException(format("Unknown record state %s", state));
    }
  }



  private static AdditionalInfo toAdditionalInfo(Row row) {
    AdditionalInfo additionalInfo = new AdditionalInfo();
    if (Objects.nonNull(row.getBoolean(SUPPRESS_DISCOVERY))) {
      additionalInfo.withSuppressDiscovery(row.getBoolean(SUPPRESS_DISCOVERY));
    }
    return additionalInfo;
  }


  private static ExternalIdsHolder toExternalIdsHolder(Row row) {
    Record.RecordType recordType = Arrays.stream(Record.RecordType.values())
      .filter(t -> t.value().equals(row.getString(RECORD_TYPE)))
      .findFirst()
      .orElse(null);
    return toExternalIdsHolder(recordType, row.getUUID(EXTERNAL_ID), row.getString(EXTERNAL_HRID));
  }

  private static ExternalIdsHolder toExternalIdsHolder(Record.RecordType recordType, UUID externalId,
                                                       String externalHrid) {
    ExternalIdsHolder externalIdsHolder = new ExternalIdsHolder();
    var externalIdOptional = Optional.ofNullable(externalId).map(UUID::toString);
    var externalHridOptional = Optional.ofNullable(externalHrid);
    if (Record.RecordType.MARC_BIB == recordType) {
      externalIdOptional.ifPresent(externalIdsHolder::setInstanceId);
      externalHridOptional.ifPresent(externalIdsHolder::setInstanceHrid);
    } else if (Record.RecordType.MARC_HOLDING == recordType) {
      externalIdOptional.ifPresent(externalIdsHolder::setHoldingsId);
      externalHridOptional.ifPresent(externalIdsHolder::setHoldingsHrid);
    } else if (Record.RecordType.MARC_AUTHORITY == recordType) {
      externalIdOptional.ifPresent(externalIdsHolder::setAuthorityId);
      externalHridOptional.ifPresent(externalIdsHolder::setAuthorityHrid);
    }
    return externalIdsHolder;
  }



  private static Metadata toMetadata(Row row) {
    Metadata metadata = new Metadata();
    if (Objects.nonNull(row.getUUID(CREATED_BY_USER_ID))) {
      metadata.withCreatedByUserId(row.getUUID(CREATED_BY_USER_ID).toString());
    }
    if (Objects.nonNull(row.getOffsetDateTime(CREATED_DATE))) {
      metadata.withCreatedDate(Date.from(row.getOffsetDateTime(CREATED_DATE).toInstant()));
    }
    if (Objects.nonNull(row.getUUID(UPDATED_BY_USER_ID))) {
      metadata.withUpdatedByUserId(row.getUUID(UPDATED_BY_USER_ID).toString());
    }
    if (Objects.nonNull(row.getOffsetDateTime(UPDATED_DATE))) {
      metadata.withUpdatedDate(Date.from(row.getOffsetDateTime(UPDATED_DATE).toInstant()));
    }
    return metadata;
  }


  /**
   * @param idType          id type; the instance, holdings and authority id types select the external id column
   * @param columnCondition condition on the qualified id column
   */
  private static SqlCondition getIdCondition(IdType idType, Function<String, SqlCondition> columnCondition) {
    IdType idTypeToUse = getIdType(idType);
    return columnCondition.apply(qualified(LOWER_CAMEL.to(LOWER_UNDERSCORE, idTypeToUse.getIdField())));
  }



  /**
   * @param columnText text of the column, cast to text when it is not
   * @return the LIKE condition of the qualifier, none when there is no qualifier
   */
  private static SqlCondition buildQualifierCondition(String columnText, MatchField.QualifierMatch qualifier) {
    if (qualifier == null) {
      return SqlCondition.none();
    }
    var value = qualifier.value();
    String pattern = switch (qualifier.qualifier()) {
      case BEGINS_WITH -> value + LIKE_OPERATOR;
      case ENDS_WITH -> LIKE_OPERATOR + value;
      case CONTAINS -> LIKE_OPERATOR + value + LIKE_OPERATOR;
    };
    return SqlCondition.of(columnText + " LIKE ?", pattern);
  }


  private static Record.RecordType getRecordType(IdType idType) {
    return switch (idType) {
      case HOLDINGS -> Record.RecordType.MARC_HOLDING;
      case INSTANCE -> Record.RecordType.MARC_BIB;
      case AUTHORITY -> Record.RecordType.MARC_AUTHORITY;
      default -> null;
    };
  }


  private static IdType getIdType(IdType idType) {
    return switch (idType) {
      case HOLDINGS, INSTANCE, AUTHORITY -> IdType.EXTERNAL;
      default -> idType;
    };
  }

}
