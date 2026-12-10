package org.folio.dao.util;

import static java.lang.String.format;

import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

import javax.ws.rs.NotFoundException;

import io.vertx.sqlclient.RowSet;
import org.apache.commons.lang3.StringUtils;
import org.folio.dao.sql.ColumnValues;
import org.folio.dao.sql.Sql;
import org.folio.dao.sql.SqlCondition;
import org.folio.dao.util.executor.QueryExecutor;
import org.folio.rest.jaxrs.model.ErrorRecord;
import org.folio.rest.jaxrs.model.ParsedRecord;
import org.folio.rest.jaxrs.model.Record;

import io.vertx.core.Future;
import io.vertx.core.json.Json;
import io.vertx.core.json.JsonObject;
import io.vertx.sqlclient.Row;

/**
 * Utility class for managing {@link ParsedRecord}
 */
public final class ParsedRecordDaoUtil {

  private static final String ID = "id";
  private static final String CONTENT = "content";
  private static final String LEADER = "leader";
  private static final int LEADER_STATUS_SUBFIELD_POSITION = 5;

  /**
   * The content is bound as text and cast to jsonb by the database: a string bound to a jsonb parameter
   * would be written as a JSON string, not as the object it encodes.
   */
  private static final String JSON_TEXT = "text::jsonb";
  public static final String PARSED_RECORD_NOT_FOUND_TEMPLATE = "Parsed Record with id '%s' was not found";

  public static final String PARSED_RECORD_CONTENT = "parsed_record_content";

  private ParsedRecordDaoUtil() { }

  /**
   * Searches for {@link ParsedRecord} by id using {@link QueryExecutor}
   *
   * @param queryExecutor query executor
   * @param id            id
   * @param recordType    record type to find
   * @return future with optional ParsedRecord
   */
  public static Future<Optional<ParsedRecord>> findById(QueryExecutor queryExecutor, String id,
                                                        RecordType recordType) {
    return queryExecutor.execute(Sql.of("SELECT " + ID + ", " + CONTENT + " FROM " + recordType.getTableName()
        + " WHERE " + ID + " = ?", UUID.fromString(id)))
      .map(ParsedRecordDaoUtil::toSingleOptionalParsedRecord);
  }

  /**
   * Saves {@link ParsedRecord} to the db table of its record type using {@link QueryExecutor}
   *
   * @param queryExecutor query executor
   * @param parsedRecord  parsed record
   * @param recordType    record type to save
   * @return future with updated ParsedRecord
   */
  public static Future<ParsedRecord> save(QueryExecutor queryExecutor, ParsedRecord parsedRecord, RecordType recordType) {
    JsonObject content = normalize(parsedRecord.getContent());
    return queryExecutor.execute(toUpsert(recordType, UUID.fromString(parsedRecord.getId()), content.encode()))
      .map(res -> parsedRecord
        .withContent(content.getMap()));
  }

  /**
   * Updates {@link ParsedRecord} in the db table of its record type using {@link QueryExecutor}
   *
   * @param queryExecutor query executor
   * @param parsedRecord  parsed record to update
   * @param recordType    record type to update
   * @return future of updated ParsedRecord
   */
  public static Future<ParsedRecord> update(QueryExecutor queryExecutor,
                                            ParsedRecord parsedRecord, RecordType recordType) {
    UUID id = UUID.fromString(parsedRecord.getId());
    JsonObject content = normalize(parsedRecord.getContent());
    return queryExecutor.execute(toUpdate(recordType, id, content.encode()))
      .map(rowSet -> {
        if (rowSet.rowCount() > 0) {
          return parsedRecord.withContent(content.getMap());
        }
        String message = format(PARSED_RECORD_NOT_FOUND_TEMPLATE, parsedRecord.getId());
        throw new NotFoundException(message);
      });
  }

  /**
   * Statement that updates the content of a parsed record in the table of the record type.
   * The SQL is the same for every parsed record of the type, so a list of them can be sent as one batch.
   *
   * @param recordType record type, which selects the table
   * @param id         parsed record id
   * @param content    parsed record content as JSON text, see {@link #contentAsJson(Object)}
   * @return update statement
   */
  public static Sql toUpdate(RecordType recordType, UUID id, String content) {
    return ColumnValues.withNulls()
      .set(CONTENT, content, JSON_TEXT)
      .toUpdate(recordType.getTableName(), SqlCondition.of(ID + " = ?", id));
  }

  /**
   * Statement that inserts a parsed record into the table of the record type, or updates its content when
   * a parsed record with its id exists. The SQL is the same for every parsed record of the type,
   * so a list of them can be sent as one batch.
   *
   * @param recordType   record type, which selects the table
   * @param parsedRecord parsed record
   * @param content      parsed record content as JSON text, see {@link #contentAsJson(Object)}
   * @return upsert statement
   */
  public static Sql toUpsert(RecordType recordType, ParsedRecord parsedRecord, String content) {
    UUID id = StringUtils.isNotEmpty(parsedRecord.getId()) ? UUID.fromString(parsedRecord.getId()) : null;
    return toUpsert(recordType, id, content);
  }

  private static Sql toUpsert(RecordType recordType, UUID id, String content) {
    return ColumnValues.withNulls()
      .set(ID, id)
      .set(CONTENT, content, JSON_TEXT)
      .toUpsert(recordType.getTableName(), ID);
  }

  /**
   * Convert database query result {@link Row} to {@link ParsedRecord}
   *
   * @param row query result row
   * @return ParsedRecord
   */
  public static ParsedRecord toParsedRecord(Row row) {
    ParsedRecord parsedRecord = new ParsedRecord();
    UUID id = row.getUUID(ID);
    if (Objects.nonNull(id)) {
      parsedRecord.withId(id.toString());
    }
    Object content = row.getValue(CONTENT);
    if (Objects.nonNull(content)) {
      parsedRecord.withContent(normalize(content).getMap());
    }
    return parsedRecord;
  }

  /**
   * Convert database query result {@link Row} to {@link ParsedRecord}
   *
   * @param row query result row
   * @return ParsedRecord
   */
  public static ParsedRecord toJoinedParsedRecord(Row row) {
    UUID id = row.getUUID(ID);
    Object content = row.getValue(PARSED_RECORD_CONTENT);

    return asParsedRecord(id, content);
  }

  /**
   * Convert database query result {@link RowSet} to {@link Optional} {@link ErrorRecord}
   *
   * @param rowSet query result row set
   * @return optional ParsedRecord
   */
  public static Optional<ParsedRecord> toSingleOptionalParsedRecord(RowSet<Row> rowSet) {
    return rowSet.size() == 0 ? Optional.empty() : Optional.of(toParsedRecord(rowSet.iterator().next()));
  }

  /**
   * Normalize parsed record content of {@link ParsedRecord} is type {@link String}
   *
   * @param parsedRecord parsed record
   * @return parsed record normalized content
   */
  public static String normalizeContent(ParsedRecord parsedRecord) {
    return normalize(parsedRecord.getContent()).encode();
  }

  /**
   * Extract MARC Leader status 05 from {@link ParsedRecord} content.
   *
   * @param parsedRecord parsed record
   * @return MARC Leader status 05
   */
  public static String getLeaderStatus(ParsedRecord parsedRecord) {
    if (Objects.nonNull(parsedRecord)) {
      JsonObject marcJson = normalize(parsedRecord.getContent());
      String leader = marcJson.getString(LEADER);
      if (Objects.nonNull(leader) && leader.length() > LEADER_STATUS_SUBFIELD_POSITION) {
        return String.valueOf(leader.charAt(LEADER_STATUS_SUBFIELD_POSITION));
      }
    }
    return null;
  }

  /**
   * Update MARC Leader status 05 for the given {@link ParsedRecord} content
   *
   * @param parsedRecord parsedRecord parsed record
   * @param status new MARC Leader status
   */
  public static void updateLeaderStatus(ParsedRecord parsedRecord, Character status) {
    if (Objects.isNull(parsedRecord) || Objects.isNull(parsedRecord.getContent()) || Objects.isNull(status)) {
      return;
    }

    JsonObject marcJson = normalize(parsedRecord.getContent());
    String leader = marcJson.getString(LEADER);
    if (Objects.nonNull(leader) && leader.length() > LEADER_STATUS_SUBFIELD_POSITION) {
      StringBuilder builder = new StringBuilder(leader);
      builder.setCharAt(LEADER_STATUS_SUBFIELD_POSITION, status);
      marcJson.put(LEADER, builder.toString());
      parsedRecord.setContent(normalize(marcJson));
    }
  }

  /**
   * Convinience method to get {@link RecordType} from {@link Record}
   *
   * @param r record
   * @return record type defaulting to MARC
   */
  public static RecordType toRecordType(Record r) {
    if (Objects.nonNull(r.getRecordType())) {
      return RecordType.valueOf(r.getRecordType().toString());
    }
    return RecordType.MARC_BIB;
  }

  /**
   * The content of a parsed record as JSON text, to check and to write it with one conversion: content that is
   * JSON text already is used as it is, other content is encoded.
   *
   * @param content parsed record content: JSON text, a {@link JsonObject} or a map, may be null
   * @return JSON text, or null when there is no content
   */
  public static String contentAsJson(Object content) {
    if (content == null || content instanceof String) {
      return (String) content;
    }
    return Json.encode(content);
  }

  public static JsonObject normalize(Object content) {
    return (content instanceof String contentAsString)
      ? new JsonObject(contentAsString)
      : JsonObject.mapFrom(content);
  }

  private static ParsedRecord asParsedRecord(UUID id, Object content) {
    ParsedRecord parsedRecord = new ParsedRecord();
    if (Objects.nonNull(id)) {
      parsedRecord.withId(id.toString());
    }
    if (Objects.nonNull(content)) {
      parsedRecord.withContent(normalize(content).getMap());
    }
    return parsedRecord;
  }
}
