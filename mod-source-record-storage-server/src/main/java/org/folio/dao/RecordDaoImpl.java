package org.folio.dao;

import static org.folio.dao.sql.SqlValues.toOffsetDateTime;
import static org.folio.dao.sql.SqlValues.uuidOrNull;
import static java.lang.String.format;
import static java.util.Collections.emptyList;
import static org.folio.dao.util.AdvisoryLockUtil.acquireLock;
import static org.folio.dao.util.ErrorRecordDaoUtil.ERROR_RECORD_CONTENT;
import static org.folio.dao.util.ParsedRecordDaoUtil.PARSED_RECORD_CONTENT;
import static org.folio.dao.util.RawRecordDaoUtil.RAW_RECORD_CONTENT;
import static org.folio.dao.util.RecordDaoUtil.RECORD_NOT_FOUND_TEMPLATE;
import static org.folio.dao.util.RecordDaoUtil.ensureRecordForeignKeys;
import static org.folio.dao.util.RecordDaoUtil.filterRecordByExternalHridValuesWithQualifier;
import static org.folio.dao.util.RecordDaoUtil.filterRecordByMultipleIds;
import static org.folio.dao.util.RecordDaoUtil.filterRecordByExternalIdNonNull;
import static org.folio.dao.util.RecordDaoUtil.filterRecordByState;
import static org.folio.dao.util.RecordDaoUtil.filterRecordByType;
import static org.folio.dao.sql.Sql.column;
import static org.folio.dao.sql.Sql.quote;
import static org.folio.dao.table.RecordsTable.qualified;
import static org.folio.dao.util.RecordDaoUtil.getExternalHrid;
import static org.folio.dao.util.RecordDaoUtil.getExternalId;
import static org.folio.dao.util.RecordDaoUtil.getExternalIdType;
import static org.folio.dao.util.RecordDaoUtil.getExternalIdsConditionWithQualifier;
import static org.folio.dao.util.SnapshotDaoUtil.SNAPSHOT_NOT_FOUND_TEMPLATE;
import static org.folio.dao.util.SnapshotDaoUtil.SNAPSHOT_NOT_STARTED_MESSAGE_TEMPLATE;
import static org.folio.rest.jaxrs.model.RecordMatchingDto.LogicalOperator.AND;
import static org.folio.rest.util.QueryParamUtil.toRecordType;

import com.fasterxml.jackson.databind.ObjectMapper;

import io.reactivex.Completable;
import io.reactivex.Flowable;
import io.vertx.core.Context;
import io.vertx.core.Future;
import io.vertx.pgclient.PgException;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import io.vertx.reactivex.sqlclient.Pool;
import io.vertx.reactivex.sqlclient.PreparedStatement;
import io.vertx.reactivex.sqlclient.RowStream;
import io.vertx.reactivex.sqlclient.SqlConnection;
import io.vertx.reactivex.sqlclient.Transaction;
import io.vertx.sqlclient.Row;

import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import java.util.stream.Collectors;
import javax.ws.rs.BadRequestException;
import javax.ws.rs.NotFoundException;

import io.vertx.sqlclient.RowSet;
import net.sf.jsqlparser.JSQLParserException;
import net.sf.jsqlparser.expression.BinaryExpression;
import net.sf.jsqlparser.expression.Expression;
import net.sf.jsqlparser.expression.operators.relational.ParenthesedExpressionList;
import net.sf.jsqlparser.parser.CCJSqlParserUtil;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.folio.dao.sql.ColumnValues;
import org.folio.dao.sql.OrderBy;
import org.folio.dao.sql.Sql;
import org.folio.dao.sql.SqlCondition;
import org.folio.dao.table.ErrorRecordsTable;
import org.folio.dao.table.ParsedRecordsTable;
import org.folio.dao.table.RawRecordsTable;
import org.folio.dao.table.RecordsTable;
import org.folio.dao.table.SnapshotsTable;
import org.folio.dao.util.executor.QueryExecutor;
import org.folio.dao.util.CompositeMatchField;
import org.folio.dao.util.ErrorRecordDaoUtil;
import org.folio.dao.util.IdType;
import org.folio.dao.util.MatchField;
import org.folio.dao.util.FormatRecordException;
import org.folio.dao.util.ParsedRecordDaoUtil;
import org.folio.dao.util.executor.PgPoolQueryExecutor;
import org.folio.dao.util.RawRecordDaoUtil;
import org.folio.dao.util.RecordDaoUtil;
import org.folio.dao.util.RecordType;
import org.folio.dao.util.SnapshotDaoUtil;
import org.folio.dao.util.TenantUtil;
import org.folio.dbschema.ObjectMapperTool;
import org.folio.kafka.exception.DuplicateEventException;
import org.folio.okapi.common.XOkapiHeaders;
import org.folio.processing.value.ListValue;
import org.folio.processing.value.MissingValue;
import org.folio.processing.value.Value;
import org.folio.rest.jaxrs.model.AdditionalInfo;
import org.folio.rest.jaxrs.model.ErrorRecord;
import org.folio.rest.jaxrs.model.ExternalIdsHolder;
import org.folio.rest.jaxrs.model.Filter;
import org.folio.rest.jaxrs.model.MarcBibCollection;
import org.folio.rest.jaxrs.model.Metadata;
import org.folio.rest.jaxrs.model.ParsedRecord;
import org.folio.rest.jaxrs.model.ParsedRecordsBatchResponse;
import org.folio.rest.jaxrs.model.RawRecord;
import org.folio.rest.jaxrs.model.Record;
import org.folio.rest.jaxrs.model.RecordCollection;
import org.folio.rest.jaxrs.model.RecordIdentifiersDto;
import org.folio.rest.jaxrs.model.RecordMatchingDto;
import org.folio.rest.jaxrs.model.RecordsBatchResponse;
import org.folio.rest.jaxrs.model.RecordsIdentifiersCollection;
import org.folio.rest.jaxrs.model.Snapshot;
import org.folio.rest.jaxrs.model.SourceRecord;
import org.folio.rest.jaxrs.model.SourceRecordCollection;
import org.folio.rest.jaxrs.model.StrippedParsedRecord;
import org.folio.rest.jaxrs.model.StrippedParsedRecordCollection;
import org.folio.services.RecordSearchParameters;
import org.folio.services.domainevent.RecordDomainEventPublisher;
import org.folio.services.entities.RecordsModifierOperator;
import org.folio.services.exceptions.RecordUpdateException;
import org.folio.services.util.TypeConnection;
import org.folio.services.util.parser.ParseFieldsResult;
import org.folio.services.util.parser.ParseLeaderResult;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

@Component
public class RecordDaoImpl implements RecordDao {

  private static final Logger LOG = LogManager.getLogger();
  private static final ObjectMapper OBJECT_MAPPER = ObjectMapperTool.getMapper();

  private static final String CTE = "cte";
  private static final String FILTERED_RECORDS = "filtered_records";
  private static final String ID = "id";
  private static final String MARC_ID = "marc_id";
  private static final String VERSION = "version";
  private static final String HRID = "hrid";
  private static final String CONTENT = "content";
  private static final String COUNT = "count";
  private static final String EXTERNAL_ID = "external_id";
  private static final String MARC_INDEXERS_PARTITION_PREFIX = "marc_indexers_";
  public static final String OR = " or ";
  public static final String MARC_INDEXERS = "marc_indexers";
  public static final String CALL_DELETE_OLD_MARC_INDEXERS_VERSIONS_PROCEDURE = "call delete_old_marc_indexers_versions(?)";
  public static final String MARC_INDEXERS_LEADER = "marc_indexers_leader";

  private static final int DEFAULT_LIMIT_FOR_GET_RECORDS = 1;
  private static final String UNIQUE_VIOLATION_SQL_STATE = "23505";
  private static final int RECORDS_LIMIT = Integer.parseInt(System.getProperty("RECORDS_READING_LIMIT", "999"));
  static final int INDEXERS_DELETION_LOCK_NAMESPACE_ID = "delete_marc_indexers".hashCode();

  private static final String RECORD_NOT_FOUND_BY_ID_TYPE = "Record with %s id: %s was not found";
  private static final String INVALID_PARSED_RECORD_MESSAGE_TEMPLATE = "Record %s has invalid parsed record; %s";
  private static final String WILDCARD = "*";
  private static final String PERCENT = "%";
  private static final String HASH = "#";

  private static final String RECORDS = quote(RecordsTable.TABLE);
  private static final String RECORD_ID = qualified(RecordsTable.ID);
  private static final String RECORD_COLUMNS = RecordsTable.COLUMNS.stream()
    .map(RecordsTable::qualified)
    .collect(Collectors.joining(", "));
  private static final String RAW_RECORDS = quote(RawRecordsTable.TABLE);
  private static final String ERROR_RECORDS = quote(ErrorRecordsTable.TABLE);
  private static final String SNAPSHOTS = quote(SnapshotsTable.TABLE);
  private static final String MARC_RECORDS_TABLE = "marc_records_lb";
  private static final String TRACKING_TABLE = "marc_records_tracking";
  private static final String TRACKING = quote(TRACKING_TABLE);
  private static final String TRACKING_MARC_ID = column(TRACKING_TABLE, "marc_id");
  private static final String TRACKING_VERSION = column(TRACKING_TABLE, "version");
  private static final String JOIN_RAW_RECORDS = " LEFT JOIN " + RAW_RECORDS
    + " ON " + RECORD_ID + " = " + column(RawRecordsTable.TABLE, RawRecordsTable.ID);
  private static final String JOIN_ERROR_RECORDS = " LEFT JOIN " + ERROR_RECORDS
    + " ON " + RECORD_ID + " = " + column(ErrorRecordsTable.TABLE, ErrorRecordsTable.ID);
  /**
   * Joins the count of the {@link #CTE} to every row, and to a row of nulls when no row matches.
   */
  private static final String JOIN_CTE_COUNT = " RIGHT JOIN (SELECT * FROM " + CTE + ") AS " + CTE + "_count ON TRUE";

  private final PostgresClientFactory postgresClientFactory;
  private final RecordDomainEventPublisher recordDomainEventPublisher;

  @Autowired
  public RecordDaoImpl(final PostgresClientFactory postgresClientFactory,
                       final RecordDomainEventPublisher recordDomainEventPublisher) {
    this.postgresClientFactory = postgresClientFactory;
    this.recordDomainEventPublisher = recordDomainEventPublisher;
  }

  @Override
  public <T> Future<T> executeInTransaction(Function<QueryExecutor, Future<T>> action, String tenantId) {
    return getQueryExecutor(tenantId).transaction(action);
  }

  @Override
  public Future<RecordCollection> getRecords(RecordFilter filter, RecordType recordType, RecordSort sort, int offset,
                                             int limit, String tenantId) {
    return getRecords(filter, recordType, sort, offset, limit, true, tenantId);
  }

  @Override
  public Future<RecordCollection> getRecords(RecordFilter filter, RecordType recordType, RecordSort sort,
                                             int offset, int limit, boolean returnTotalCount, String tenantId) {
    return getQueryExecutor(tenantId)
      .execute(readRecords(filter.toCondition(), recordType, offset, limit, returnTotalCount, sort.toOrderBy()))
      .map(rowSet -> toRecordCollectionWithLimitCheck(rowSet, limit));
  }

  @Override
  public Future<StrippedParsedRecordCollection> getStrippedParsedRecords(List<String> externalIds, IdType idType, RecordType recordType, Boolean includeDeleted, String tenantId) {
    SqlCondition state = includeDeleted != null && includeDeleted
      ? filterRecordByState(Record.State.ACTUAL).or(filterRecordByState(Record.State.DELETED))
      : filterRecordByState(Record.State.ACTUAL);
    SqlCondition condition = RecordDaoUtil.getExternalIdsCondition(externalIds, idType)
      .and(state)
      .and(recordType.getRecordImplicitCondition());

    return getQueryExecutor(tenantId).execute(countCte(condition)
      .append("SELECT " + quote(COUNT) + ", " + RECORD_ID + ", " + qualified(RecordsTable.EXTERNAL_ID)
        + ", " + qualified(RecordsTable.STATE) + ", " + qualified(RecordsTable.RECORD_TYPE)
        + ", " + parsedRecordColumn(recordType, ParsedRecordsTable.CONTENT) + " AS " + PARSED_RECORD_CONTENT
        + " FROM " + RECORDS + joinParsedRecords("LEFT", recordType) + JOIN_CTE_COUNT)
      .append(condition.toWhere())
    ).map(this::toStrippedParsedRecordCollection);
  }

  @Override
  public Future<List<Record>> getMatchedRecords(List<MatchField> matchFields,
                                                List<String> matchedRecordIds, TypeConnection typeConnection,
                                                boolean externalIdRequired, int offset, int limit, String tenantId) {
    if (matchFields.stream().anyMatch(matchField -> matchField.getValue() instanceof MissingValue)) {
      return Future.succeededFuture(emptyList());
    }

    RecordType recordType = typeConnection.getDbType();
    boolean trackingRequired = recordType.getTableName().equalsIgnoreCase(MARC_RECORDS_TABLE);

    StringBuilder joins = new StringBuilder();
    SqlCondition fieldsCondition = SqlCondition.none();
    boolean trackingJoined = false;
    int aliasIndex = 0;
    for (MatchField matchField : matchFields) {
      if (matchField.isMatchedByRecordColumn()) {
        fieldsCondition = fieldsCondition.and(getDefaultMatchFieldCondition(matchField));
        continue;
      }

      // each criterion gets its own alias, so criteria on the same tag are matched against different index rows
      String alias = "mi_" + aliasIndex++;
      String aliasMarcId = column(alias, MARC_ID);
      String aliasVersion = column(alias, VERSION);
      joins.append(" INNER JOIN ").append(quote(MARC_INDEXERS_PARTITION_PREFIX + matchField.getTag()))
        .append(" AS ").append(quote(alias))
        .append(" ON ").append(RECORD_ID).append(" = ").append(aliasMarcId);
      if (trackingRequired && trackingJoined) {
        joins.append(" AND ").append(TRACKING_VERSION).append(" = ").append(aliasVersion);
      }
      if (trackingRequired && !trackingJoined) {
        joins.append(" INNER JOIN ").append(TRACKING)
          .append(" ON ").append(TRACKING_MARC_ID).append(" = ").append(aliasMarcId)
          .append(" AND ").append(TRACKING_VERSION).append(" = ").append(aliasVersion);
        trackingJoined = true;
      }
      fieldsCondition = fieldsCondition.and(getMatchedFieldCondition(matchField, alias));
    }

    SqlCondition condition = filterRecordByType(typeConnection.getRecordType().value())
      .and(filterRecordByMultipleIds(matchedRecordIds))
      .and(filterRecordByState(Record.State.ACTUAL.value()))
      .and(externalIdRequired ? filterRecordByExternalIdNonNull() : SqlCondition.none())
      .and(fieldsCondition);

    return getQueryExecutor(tenantId).execute(Sql.of("SELECT DISTINCT ON (" + RECORD_ID + ") "
          + allRecordColumns(recordType) + " FROM " + RECORDS
          + joinParsedRecords("LEFT", recordType) + JOIN_RAW_RECORDS + JOIN_ERROR_RECORDS + joins)
        .append(condition.toWhere())
        .append(page(offset, limit > 0 ? limit : DEFAULT_LIMIT_FOR_GET_RECORDS)))
      .map(rowSet -> rowSet.stream()
        .map(this::toRecord)
        .toList());
  }

  /**
   * The condition of a MARC field match on the index rows of the field: the values, the qualifier pattern,
   * the indicators and the subfield code are bound, only the partition and the comparison expression are SQL text.
   * Qualifier and comparison part are independent match profile options: either, both or neither may be set.
   *
   * @param partition alias or name of the {@code marc_indexers_<tag>} partition of the field
   * @return the condition; it matches nothing when the match field has no values
   */
  private SqlCondition getMatchedFieldCondition(MatchField matchedField, String partition) {
    List<String> values = getValuesAsList(matchedField.getValue());
    if (values.isEmpty()) {
      return SqlCondition.alwaysFalse();
    }
    String placeholders = String.join(", ", Collections.nCopies(values.size(), "?"));
    SqlCondition condition = SqlCondition.of(
      getComparisonValue(matchedField.getComparisonPartType(), partition) + " IN (" + placeholders + ")", values);

    if (matchedField.getQualifierMatch() != null) {
      condition = SqlCondition.of(column(partition, "value") + " LIKE ?",
        getSqlQualifier(matchedField.getQualifierMatch())).and(condition);
    }
    if (!matchedField.isControlField()) {
      condition = condition
        .and(SqlCondition.of(column(partition, "ind1") + " LIKE ?", getSqlInd(matchedField.getInd1())))
        .and(SqlCondition.of(column(partition, "ind2") + " LIKE ?", getSqlInd(matchedField.getInd2())))
        .and(SqlCondition.of(column(partition, "subfield_no") + " = ?", matchedField.getSubfield()));
    }
    return condition;
  }

  /*
   * The regular expressions below are indexed by the marc_indexers comparison part expression indexes
   * (liquibase scripts/v-6.1.0/2026-08-27--12-00-create-marc-indexers-comparison-part-indexes.xml for
   * 010 and 035, and 2026-09-16--12-00-create-marc-indexers-001-comparison-part-indexes.xml for 001).
   * Postgres only uses an expression index when the expression in the query is identical to the indexed
   * one, so editing a pattern here without editing the index leaves matching correct but silently
   * degraded to a sequential scan over the whole field partition.
   *
   * Note these follow Postgres character class semantics: \d is [[:digit:]], which is ASCII-only, and
   * \w is [[:alnum:]_], hence the extra |_ to drop underscores. MatchExpressionUtil in
   * data-import-processing-core normalizes the incoming value and is kept aligned with this.
   */
  private static String getComparisonValue(Filter.ComparisonPartType comparisonPartType, String partition) {
    String value = column(partition, "value");
    if (comparisonPartType == null) {
      return value;
    }

    return switch (comparisonPartType) {
      case ALPHANUMERICS_ONLY -> "regexp_replace(" + value + ", '[^\\w]|_', '', 'g')";
      case NUMERICS_ONLY -> "regexp_replace(" + value + ", '[^\\d]', '', 'g')";
      default -> value;
    };
  }

  private String getSqlInd(String ind) {
    if (ind.equals(WILDCARD)) return PERCENT;
    if (ind.isBlank()) return HASH;
    return ind;
  }

  private String getSqlQualifier(MatchField.QualifierMatch qualifierMatch) {
    if (qualifierMatch == null) {
      return null;
    }
    var value = qualifierMatch.value();

    return switch (qualifierMatch.qualifier()) {
      case BEGINS_WITH -> value + PERCENT;
      case ENDS_WITH -> PERCENT + value;
      case CONTAINS -> PERCENT + value + PERCENT;
    };
  }

  @Override
  public Future<Integer> countRecords(RecordFilter filter, String tenantId) {
    return RecordDaoUtil.countByCondition(getQueryExecutor(tenantId), filter.toCondition());
  }

  @Override
  public Flowable<Record> streamRecords(RecordFilter filter, RecordType recordType, RecordSort sort, int offset,
                                        int limit, String tenantId) {
    Sql sql = Sql.of("SELECT " + allRecordColumns(recordType) + " FROM " + RECORDS
        + joinParsedRecords("LEFT", recordType) + JOIN_RAW_RECORDS + JOIN_ERROR_RECORDS)
      .append(filter.toCondition().and(recordType.getRecordImplicitCondition()).toWhere())
      .append(sort.toOrderBy().toSql())
      .append(page(offset, limit));

    return streamInTransaction(tenantId, sql, 1, row -> toRecord(toRow(row)));
  }

  private static void parseExpression(Expression expr, List<Expression> expressions) {
    if (expr instanceof BinaryExpression binExpr) {
      parseExpression(binExpr.getLeftExpression(), expressions);
      parseExpression(binExpr.getRightExpression(), expressions);
    } else if (expr instanceof ParenthesedExpressionList) {
      @SuppressWarnings("unchecked")
      ParenthesedExpressionList<Expression> parenthesis = (ParenthesedExpressionList<Expression>) expr;
      var expression = getExpression(parenthesis);
      if (containsParenthesis(expression)) parseExpression(expression, expressions);
      else expressions.add(parenthesis);
    }
  }

  private static Expression getExpression(ParenthesedExpressionList<Expression> parenthesedExpressionList) {
    return parenthesedExpressionList.isEmpty() ? null : parenthesedExpressionList.getFirst();
  }

  private static boolean containsParenthesis(Expression expr) {
    if (expr instanceof ParenthesedExpressionList) {
      return true;
    } else if (expr instanceof BinaryExpression binExpr) {
      return containsParenthesis(binExpr.getLeftExpression()) || containsParenthesis(binExpr.getRightExpression());
    } else {
      return false;
    }
  }

  @Override
  public Flowable<Row> streamMarcRecordIds(ParseLeaderResult parseLeaderResult, ParseFieldsResult parseFieldsResult,
                                           RecordSearchParameters searchParameters, String tenantId) throws JSQLParserException {
    /* Building a search query */
    Sql searchQuery = Sql.of("SELECT " + quote(EXTERNAL_ID) + " FROM " + FILTERED_RECORDS);
    if (searchParameters.getOffset() != null) {
      searchQuery = searchQuery.append(" OFFSET ?", searchParameters.getOffset());
    }
    if (searchParameters.getLimit() != null) {
      searchQuery = searchQuery.append(" LIMIT ?", searchParameters.getLimit());
    }
    String countQuery = "SELECT COUNT(DISTINCT " + quote(EXTERNAL_ID) + ") FROM " + FILTERED_RECORDS;

    Sql finalSql = Sql.of("WITH " + FILTERED_RECORDS + " AS (")
      .append(buildFilteredRecordsQuery(parseLeaderResult, parseFieldsResult, searchParameters))
      .append(") SELECT * FROM (")
      .append(searchQuery)
      .append(") AS search RIGHT JOIN (" + countQuery + ") AS total ON TRUE");
    LOG.trace("streamMarcRecordIds:: SQL : {}", finalSql);
    return streamInTransaction(tenantId, finalSql, 10000, this::toRow);
  }

  private Sql buildFilteredRecordsQuery(ParseLeaderResult parseLeaderResult, ParseFieldsResult parseFieldsResult,
                                        RecordSearchParameters searchParameters) throws JSQLParserException {
    String externalId = qualified(RecordsTable.EXTERNAL_ID);
    return Sql.of("SELECT " + externalId + " FROM " + RECORDS + getSearchJoins(parseLeaderResult, parseFieldsResult))
      .append(getSearchCondition(parseLeaderResult, parseFieldsResult, searchParameters).toWhere())
      .append(" GROUP BY " + externalId);
  }

  /**
   * The search conditions of the parser name the index tables, {@code marc_indexers_leader} and {@code marc_indexers},
   * without alias.
   */
  private String getSearchJoins(ParseLeaderResult parseLeaderResult, ParseFieldsResult parseFieldsResult) {
    StringBuilder joins = new StringBuilder();
    if (parseLeaderResult.isEnabled() && !parseLeaderResult.isIndexedFieldsCriteriaOnly()) {
      joins.append(" INNER JOIN ").append(quote(MARC_INDEXERS_LEADER))
        .append(" ON ").append(RECORD_ID).append(" = ").append(column(MARC_INDEXERS_LEADER, MARC_ID));
    }
    if (parseFieldsResult.isEnabled()) {
      String marcIndexersMarcId = column(MARC_INDEXERS, MARC_ID);
      joins.append(" INNER JOIN ").append(quote(MARC_INDEXERS))
        .append(" ON ").append(RECORD_ID).append(" = ").append(marcIndexersMarcId)
        .append(" INNER JOIN ").append(TRACKING)
        .append(" ON ").append(TRACKING_MARC_ID).append(" = ").append(marcIndexersMarcId)
        .append(" AND ").append(TRACKING_VERSION).append(" = ").append(column(MARC_INDEXERS, VERSION));
    }
    return joins.toString();
  }

  private SqlCondition getSearchCondition(ParseLeaderResult parseLeaderResult, ParseFieldsResult parseFieldsResult,
                                          RecordSearchParameters searchParameters) throws JSQLParserException {
    SqlCondition recordTypeCondition = RecordDaoUtil.filterRecordByType(searchParameters.getRecordType().value());
    SqlCondition recordStateCondition = RecordDaoUtil.filterRecordByDeleted(searchParameters.isDeleted());
    SqlCondition suppressedFromDiscoveryCondition =
      RecordDaoUtil.filterRecordBySuppressFromDiscovery(searchParameters.isSuppressedFromDiscovery());
    SqlCondition leaderCondition = parseLeaderResult.isEnabled()
      ? SqlCondition.of(parseLeaderResult.getWhereExpression(), parseLeaderResult.getBindingParams())
      : SqlCondition.none();
    SqlCondition parseFieldCondition = parseFieldsResult.isEnabled()
      ? buildParseFieldCondition(parseFieldsResult)
      : SqlCondition.none();

    return parseFieldCondition
      .and(leaderCondition)
      .and(recordStateCondition)
      .and(suppressedFromDiscoveryCondition)
      .and(recordTypeCondition)
      .and(filterRecordByExternalIdNonNull());
  }

  private SqlCondition buildParseFieldCondition(ParseFieldsResult parseFieldsResult) throws JSQLParserException {
    List<Expression> expressions = new ArrayList<>();
    StringBuilder cteWhereCondition = new StringBuilder();

    Expression expr = CCJSqlParserUtil.parseCondExpression(parseFieldsResult.getWhereExpression());
    parseExpression(expr, expressions);
    int i = 1;
    for (Expression expression : expressions) {
      cteWhereCondition.append(expression.toString());
      if (i < expressions.size()) {
        cteWhereCondition.append(OR);
      }
      i++;
    }
    return SqlCondition.of(cteWhereCondition.toString(), parseFieldsResult.getBindingParams());
  }

  @Override
  public Future<RecordsIdentifiersCollection> getMatchedRecordsIdentifiers(CompositeMatchField matchedField, boolean returnTotalRecords,
                                                                           TypeConnection typeConnection, boolean externalIdRequired,
                                                                           int offset, int limit, String tenantId) {
    String joins = getJoinsForSearchByMarcFields(matchedField);
    SqlCondition condition = filterRecordByType(typeConnection.getRecordType().value())
      .and(filterRecordByState(Record.State.ACTUAL).or(filterRecordByState(Record.State.DELETED)))
      .and(externalIdRequired ? filterRecordByExternalIdNonNull() : SqlCondition.none())
      .and(getCompositeMatchedFieldCondition(matchedField));

    Sql countQuery = returnTotalRecords
      ? Sql.of("SELECT COUNT(DISTINCT " + RECORD_ID + ") AS " + quote(COUNT) + " FROM " + RECORDS + joins)
          .append(condition.toWhere())
      : Sql.of("SELECT CAST(NULL AS integer) AS " + quote(COUNT));

    Sql searchQuery = Sql.of("SELECT DISTINCT ON (" + RECORD_ID + ") " + RECORD_ID + ", "
        + qualified(RecordsTable.EXTERNAL_ID) + " FROM " + RECORDS + joins)
      .append(condition.toWhere());

    return getQueryExecutor(tenantId).execute(Sql.of("SELECT * FROM (")
        .append(searchQuery)
        .append(") AS search RIGHT JOIN (")
        .append(countQuery)
        .append(") AS total ON TRUE ORDER BY search." + quote(ID) + " ASC")
        .append(page(offset, limit)))
      .map(result -> toRecordsIdentifiersCollection(result, returnTotalRecords));
  }

  private String getJoinsForSearchByMarcFields(CompositeMatchField compositeMatchField) {
    if (compositeMatchField.isMatchedByRecordColumn()) {
      return "";
    }

    StringBuilder joins = new StringBuilder(" INNER JOIN " + TRACKING + " ON " + RECORD_ID + " = " + TRACKING_MARC_ID);
    Set<String> processedFields = new HashSet<>();
    for (MatchField matchField : compositeMatchField.getMatchFields()) {
      if (!matchField.isMatchedByRecordColumn() && processedFields.add(matchField.getTag())) {
        String partition = MARC_INDEXERS_PARTITION_PREFIX + matchField.getTag();
        joins.append(" INNER JOIN ").append(quote(partition))
          .append(" ON ").append(TRACKING_MARC_ID).append(" = ").append(column(partition, MARC_ID))
          .append(" AND ").append(TRACKING_VERSION).append(" = ").append(column(partition, VERSION));
      }
    }
    return joins.toString();
  }

  private SqlCondition getCompositeMatchedFieldCondition(CompositeMatchField compositeMatchField) {
    SqlCondition condition = SqlCondition.none();
    RecordMatchingDto.LogicalOperator logicalOperator = compositeMatchField.getLogicalOperator();

    for (MatchField matchField : compositeMatchField.getMatchFields()) {
      SqlCondition matchFieldCondition = matchField.isMatchedByRecordColumn()
        ? getDefaultMatchFieldCondition(matchField)
        : getMatchedFieldCondition(matchField, MARC_INDEXERS_PARTITION_PREFIX + matchField.getTag());

      condition = logicalOperator == AND ? condition.and(matchFieldCondition) : condition.or(matchFieldCondition);
    }
    return condition;
  }

  private static List<String> getValuesAsList(Value<?> value) {
    if (Value.ValueType.LIST.equals(value.getType())) {
      return ((ListValue) value).getValue();
    }
    if (Value.ValueType.STRING.equals(value.getType())) {
      return List.of(String.valueOf(value.getValue()));
    }
    return List.of();
  }

  private SqlCondition getDefaultMatchFieldCondition(MatchField matchField) {
    List<String> values = getValuesAsList(matchField.getValue());
    MatchField.QualifierMatch qualifier = matchField.getQualifierMatch();

    // ComparisonPartType is not used in this case because it is illogical to apply filters of this type to UUID values.
    if (matchField.isMatchedId()) {
      return getExternalIdsConditionWithQualifier(values, IdType.RECORD, qualifier);
    } else if (matchField.isExternalId()) {
      return getExternalIdsConditionWithQualifier(values, IdType.EXTERNAL, qualifier);
    } else if (matchField.isExternalHrid()) {
      return filterRecordByExternalHridValuesWithQualifier(values, qualifier);
    }
    return SqlCondition.none();
  }

  private RecordsIdentifiersCollection toRecordsIdentifiersCollection(RowSet<Row> rowSet,
                                                                      boolean returnTotalRecords) {
    Integer countResult = rowSet.size() == 0 ? Integer.valueOf(0) : rowSet.iterator().next().getInteger(COUNT);
    if (returnTotalRecords && (countResult == null || countResult == 0)) {
      return new RecordsIdentifiersCollection().withTotalRecords(0);
    }

    List<RecordIdentifiersDto> identifiers = rowSet.stream()
      .map(row -> new RecordIdentifiersDto()
        .withRecordId(row.getUUID(ID).toString())
        .withExternalId(row.getUUID(RecordsTable.EXTERNAL_ID).toString()))
      .toList();

    return new RecordsIdentifiersCollection()
      .withIdentifiers(identifiers)
      .withTotalRecords(countResult);
  }

  @Override
  public Future<Optional<Record>> getRecordById(String id, String tenantId) {
    return getQueryExecutor(tenantId).transaction(queryExecutor -> getRecordById(queryExecutor, id));
  }

  @Override
  public Future<Optional<Record>> getRecordById(QueryExecutor queryExecutor, String id) {
    SqlCondition condition = SqlCondition.of(RECORD_ID + " = ?", UUID.fromString(id));
    return getRecordByCondition(queryExecutor, condition);
  }

  @Override
  public Future<Optional<Record>> getRecordByMatchedId(String matchedId, String tenantId) {
    return getQueryExecutor(tenantId).transaction(queryExecutor -> getRecordByMatchedId(queryExecutor, matchedId));
  }

  @Override
  public Future<Optional<Record>> getRecordByMatchedId(QueryExecutor queryExecutor, String matchedId) {
    SqlCondition condition = SqlCondition.of(qualified(RecordsTable.MATCHED_ID) + " = ?", UUID.fromString(matchedId))
      .and(filterRecordByState(Record.State.ACTUAL).or(filterRecordByState(Record.State.DELETED)));
    return getRecordByCondition(queryExecutor, condition);
  }

  @Override
  public Future<Optional<Record>> getRecordByCondition(SqlCondition condition, String tenantId) {
    return getQueryExecutor(tenantId).transaction(queryExecutor -> getRecordByCondition(queryExecutor, condition));
  }

  @Override
  public Future<Optional<Record>> getRecordByCondition(QueryExecutor queryExecutor, SqlCondition condition) {
    return RecordDaoUtil.findByCondition(queryExecutor, condition)
      .compose(record -> lookupAssociatedRecords(queryExecutor, record, true));
  }

  @Override
  public Future<Record> saveRecord(Record record, Map<String, String> okapiHeaders) {
    var tenantId = okapiHeaders.get(XOkapiHeaders.TENANT);
    LOG.trace("saveRecord:: Saving {} record {} for tenant {}", record.getRecordType(), record.getId(), tenantId);
    return getQueryExecutor(tenantId).transaction(queryExecutor -> saveRecord(queryExecutor, record, okapiHeaders));
  }

  @Override
  public Future<Record> saveRecord(QueryExecutor queryExecutor, Record recordDto,
                                   Map<String, String> okapiHeaders) {
    LOG.trace("saveRecord:: Saving {} record {}", recordDto.getRecordType(), recordDto.getId());
    return insertOrUpdateRecord(queryExecutor, recordDto)
      .onSuccess(created -> recordDomainEventPublisher.publishRecordCreated(created, okapiHeaders));
  }

  @Override
  public Future<RecordsBatchResponse> saveRecords(RecordCollection recordCollection, Map<String, String> okapiHeaders) {
    var tenantId = okapiHeaders.get(XOkapiHeaders.TENANT);
    logRecordCollection("saveRecords:: Saving", recordCollection, tenantId);
    var firstRecord = recordCollection.getRecords().getFirst();
    var snapshotId = firstRecord.getSnapshotId();
    var recordType = RecordType.valueOf(firstRecord.getRecordType().name());
    Context context = Vertx.currentContext();

    if(context == null) {
      return Future.failedFuture("saveRecords must be executed by a Vertx thread");
    }

    return saveRecords(recordCollection, snapshotId, recordType, tenantId)
      .map(recordsBatchResponse -> {
        LOG.debug("saveRecords:: batch record save was successful");
        recordsBatchResponse.getRecords()
          .forEach(r -> recordDomainEventPublisher.publishRecordCreated(r, okapiHeaders));
        return recordsBatchResponse;
      })
      .onFailure(e -> LOG.warn("saveRecords:: Error during batch record save", e));
  }

  @Override
  public Future<RecordsBatchResponse> saveRecordsByExternalIds(List<String> externalIds,
                                                               RecordType recordType,
                                                               RecordsModifierOperator recordsModifier,
                                                               Map<String, String> okapiHeaders) {
    LOG.debug("saveRecordsByExternalIds:: Starting processing for external IDs: {}", externalIds);
    var condition = RecordDaoUtil.getExternalIdsCondition(externalIds,
        getExternalIdType(Record.RecordType.fromValue(recordType.name())))
      .and(RecordDaoUtil.filterRecordByDeleted(false));

    var tenantId = okapiHeaders.get(XOkapiHeaders.TENANT);
    Context context = Vertx.currentContext();
    if(context == null) {
      return Future.failedFuture("saveRecordsByExternalIds:: operation must be executed by a Vertx thread");
    }

    // Store pre-modification snapshots keyed by matchedId so we can pair them with new records
    // for UPDATE event publication after the transaction commits.
    Map<String, Record> oldRecordsByKey = new HashMap<>();

    return getQueryExecutor(tenantId).transaction(txQE -> {
        // a retry of the transaction starts over with the records of the database
        oldRecordsByKey.clear();
        return txQE.execute(readRecords(condition, recordType, 0, externalIds.size(), false, OrderBy.none()))
          .map(this::toRecords)
          .compose(records -> {
            LOG.debug("saveRecordsByExternalIds:: Fetched {} old records from DB", records.size());
            if (CollectionUtils.isEmpty(records)) {
              LOG.warn("saveRecordsByExternalIds:: No records returned from the fetch query");
              return Future.succeededFuture(new RecordsBatchResponse().withTotalRecords(0));
            }

            // Deep-clone old records via Jackson tree conversion so that later mutations
            // by recordsModifier do not affect the snapshot used for UPDATE events, and
            // index them by matchedId in the same pass for O(1) pairing below.
            // putIfAbsent: on the theoretical duplicate matchedId, the first clone wins.
            for (Record r : records) {
              Record clone = OBJECT_MAPPER.convertValue(r, Record.class);
              oldRecordsByKey.putIfAbsent(recordKey(clone), clone);
            }

            var existingRecordsCollection = new RecordCollection().withRecords(records).withTotalRecords(records.size());
            // the modifier may block, so it must not run on the event loop
            return context.owner().executeBlocking(() -> recordsModifier.apply(existingRecordsCollection), false)
              .compose(modifiedRecords -> saveModifiedRecords(txQE, records, modifiedRecords, condition,
                externalIds.size(), recordType));
          });
      })
      .recover(e -> {
        if (e instanceof DuplicateEventException) {
          LOG.info("saveRecordsByExternalIds:: Skipped saving records due to duplicate event: {}", e.getMessage());
        } else {
          LOG.warn("saveRecordsByExternalIds:: Failed to read and save modified records", e);
        }
        return Future.failedFuture(e);
      })
      .map(response -> {
        LOG.debug("saveRecordsByExternalIds:: batch record save was successful");
        // This method only serves UPDATE flows (see AuthorityLinkChunkKafkaHandler),
        // so every saved record has a pre-modification snapshot in oldRecordsByKey
        // and must be published as an UPDATE event.
        response.getRecords().forEach(newRecord -> {
          String key = recordKey(newRecord);
          Record oldRecord = oldRecordsByKey.get(key);
          if (oldRecord == null) {
            LOG.warn("saveRecordsByExternalIds:: No pre-modification snapshot for new record with key: {}, skipping event publication", key);
            return;
          }
          recordDomainEventPublisher.publishRecordUpdated(oldRecord, newRecord, okapiHeaders);
        });
        return response;
      })
      .onFailure(e -> LOG.warn("saveRecordsByExternalIds:: Error during batch record save", e));
  }

  private Sql readRecords(SqlCondition condition, RecordType recordType, int offset, int limit,
                          boolean returnTotalCount, OrderBy orderBy) {
    var finalCondition = condition.and(recordType.getRecordImplicitCondition());

    Sql countCte = returnTotalCount
      ? countCte(finalCondition)
      : Sql.of("WITH " + CTE + " AS (SELECT CAST(NULL AS integer) AS " + quote(COUNT) + ") ");
    return countCte
      .append("SELECT " + allRecordColumns(recordType) + ", " + quote(COUNT) + " FROM " + RECORDS
        + joinParsedRecords("LEFT", recordType) + JOIN_RAW_RECORDS + JOIN_ERROR_RECORDS + JOIN_CTE_COUNT)
      .append(finalCondition.toWhere())
      .append(orderBy.toSql())
      .append(page(offset, limit > 0 ? limit : DEFAULT_LIMIT_FOR_GET_RECORDS));
  }

  private Future<RecordsBatchResponse> saveModifiedRecords(QueryExecutor txQE, List<Record> oldRecords,
                                                           RecordCollection modifiedRecords, SqlCondition condition,
                                                           int limit, RecordType recordType) {
    // validate snapshot
    var snapshotId = modifiedRecords.getRecords().getFirst().getSnapshotId();
    var snapshotIdsAreDifferent = oldRecords.stream().anyMatch(r -> !Objects.equals(snapshotId, r.getSnapshotId()));
    if (snapshotIdsAreDifferent) {
      return Future.failedFuture(new BadRequestException("Batch record collection only supports single snapshot"));
    }

    // extract db records to save
    Set<UUID> matchedIds = new HashSet<>();
    List<Record> dbRecords = new ArrayList<>();
    List<Sql> dbRawRecords = new ArrayList<>();
    List<Sql> dbParsedRecords = new ArrayList<>();
    List<Sql> dbErrorRecords = new ArrayList<>();

    return validateSnapshot(txQE, UUID.fromString(snapshotId))
      .compose(v -> onWorker(() -> validateAndExtractDatabasePersistRecords(modifiedRecords.getRecords(), recordType,
        matchedIds, dbRecords, dbRawRecords, dbParsedRecords, dbErrorRecords)))
      .compose(errorMessages -> {
        // save records
        LOG.info("saveRecordsByExternalIds:: recordCollection: {}", modifiedRecords.getTotalRecords());
        return persistDatabaseRecords(txQE, recordType, matchedIds, dbRecords, dbRawRecords, dbParsedRecords,
          dbErrorRecords, false)
          // return result
          .compose(persisted -> txQE.execute(readRecords(condition, recordType, 0, limit, false, OrderBy.none())))
          .map(rowSet -> {
            var records = toRecords(rowSet);
            return new RecordsBatchResponse()
              .withRecords(records)
              .withTotalRecords(records.size())
              .withErrorMessages(errorMessages);
          });
      });
  }

  /**
   * Saves the records, raw records, parsed records and error records using the given transaction, so that either
   * all of them or none are saved.
   *
   * @param generationFromLookup {@code true} to set the generation of the records from the latest generation found
   *                             for their matched id (0 if none), {@code false} to increment the generation they have
   */
  private Future<Void> persistDatabaseRecords(QueryExecutor txQE,
                                              RecordType recordType,
                                              Set<UUID> matchedIds,
                                              List<Record> dbRecords,
                                              List<Sql> dbRawRecords,
                                              List<Sql> dbParsedRecords,
                                              List<Sql> dbErrorRecords,
                                              boolean generationFromLookup) {
    LOG.info("persistDatabaseRecords:: dbRecords: {}", dbRecords.size());

    // lookup the latest generation by matched id and committed snapshot updated before current snapshot
    String matchedId = qualified(RecordsTable.MATCHED_ID);
    String generation = qualified(RecordsTable.GENERATION);
    String snapshotStatus = column(SnapshotsTable.TABLE, SnapshotsTable.STATUS);
    String statusType = "?::" + SnapshotsTable.STATUS_TYPE;
    Sql latestGenerations = Sql.of(
        "SELECT DISTINCT ON (" + matchedId + ") " + matchedId + ", " + RECORD_ID + ", " + generation
        + " FROM " + RECORDS + " INNER JOIN " + SNAPSHOTS
        + " ON " + qualified(RecordsTable.SNAPSHOT_ID) + " = " + column(SnapshotsTable.TABLE, SnapshotsTable.ID)
        + " WHERE " + matchedId + " = ANY(?) AND " + snapshotStatus
        + " IN (" + statusType + ", " + statusType + ", " + statusType + ")"
        + " ORDER BY " + matchedId + " ASC, " + generation + " DESC",
      matchedIds.toArray(new UUID[0]),
      Snapshot.Status.COMMITTED.value(), Snapshot.Status.ERROR.value(), Snapshot.Status.CANCELLED.value());

    List<Sql> recordInserts = new ArrayList<>();
    return txQE.execute(latestGenerations)
      .compose(rowSet -> {
        List<UUID> ids = new ArrayList<>();
        Map<UUID, Integer> matchedGenerations = new HashMap<>();
        rowSet.forEach(row -> {
          ids.add(row.getUUID(RecordsTable.ID));
          matchedGenerations.put(row.getUUID(RecordsTable.MATCHED_ID), row.getInteger(RecordsTable.GENERATION));
        });
        LOG.info("persistDatabaseRecords:: dbRecords: {}, matchedGenerations: {}",
          dbRecords.size(), matchedGenerations.size());

        // the generation is written to the database only, the records keep theirs
        recordInserts.clear();
        dbRecords.forEach(dbRecord -> {
          Integer latestGeneration = generationFromLookup
            ? matchedGenerations.get(UUID.fromString(dbRecord.getMatchedId()))
            : dbRecord.getGeneration();
          int newGeneration = Objects.nonNull(latestGeneration) ? latestGeneration + 1 : 0;
          LOG.debug("persistDatabaseRecords:: matchedId: {}, set new generation: {}",
            dbRecord.getMatchedId(), newGeneration);
          recordInserts.add(RecordDaoUtil.toInsert(dbRecord, newGeneration));
        });

        // update matching records state
        if (ids.isEmpty()) {
          return Future.<Void>succeededFuture();
        }
        LOG.debug("persistDatabaseRecords:: set ids: {} state to OLD", ids.size());
        return txQE.execute(Sql.of(
              "UPDATE " + RECORDS + " SET " + quote(RecordsTable.STATE) + " = ?::" + RecordsTable.STATE_TYPE
              + " WHERE " + quote(RecordsTable.ID) + " = ANY(?)",
            Record.State.OLD.value(), ids.toArray(new UUID[0])))
          .mapEmpty();
      })
      // batch insert records
      .compose(v -> txQE.executeAll(recordInserts))
      .recover(RecordDaoImpl::mapUniqueViolation)
      // batch insert raw records
      .compose(v -> txQE.executeAll(dbRawRecords))
      // batch insert parsed records
      .compose(v -> txQE.executeAll(dbParsedRecords))
      // batch insert error records
      .compose(v -> txQE.executeAll(dbErrorRecords))
      .mapEmpty();
  }

  private Future<RecordsBatchResponse> saveRecords(RecordCollection recordCollection, String snapshotId,
                                                   RecordType recordType, String tenantId) {
    Set<UUID> matchedIds = new HashSet<>();
    List<Record> dbRecords = new ArrayList<>();
    List<Sql> dbRawRecords = new ArrayList<>();
    List<Sql> dbParsedRecords = new ArrayList<>();
    List<Sql> dbErrorRecords = new ArrayList<>();

    // the validation failures are reported as a failed future, like the failures of the database
    return onWorker(() -> {
      // make sure only one snapshot id
      var snapshotIdsAreDifferent = recordCollection.getRecords().stream()
        .anyMatch(r -> !Objects.equals(snapshotId, r.getSnapshotId()));
      if (snapshotIdsAreDifferent) {
        throw new BadRequestException("Batch record collection only supports single snapshot");
      }

      return validateAndExtractDatabasePersistRecords(recordCollection.getRecords(), recordType,
        matchedIds, dbRecords, dbRawRecords, dbParsedRecords, dbErrorRecords);
    }).compose(errorMessages -> getQueryExecutor(tenantId)
        .transaction(txQE -> validateSnapshot(txQE, UUID.fromString(snapshotId))
          .compose(r -> persistDatabaseRecords(txQE, recordType, matchedIds, dbRecords, dbRawRecords, dbParsedRecords,
            dbErrorRecords, true)))
        .map(r -> new RecordsBatchResponse()
          .withRecords(recordCollection.getRecords())
          .withTotalRecords(recordCollection.getRecords().size())
          .withErrorMessages(errorMessages))
    ).recover(e -> {
      if (e instanceof DuplicateEventException) {
        LOG.info("saveRecords:: Skipped saving records due to duplicate event: {}", e.getMessage());
        return Future.failedFuture(e);
      }
      if (e instanceof PgException) {
        LOG.warn("saveRecords:: Failed to save records", e);
        return Future.failedFuture(new RecordUpdateException(e));
      }
      return Future.failedFuture(e);
    });
  }

  /**
   * Checks that the parsed record can be read as its record type, before it is written. The record is not
   * formatted: the formatted content is not stored, {@code GET .../formatted} formats the record when it is read.
   * A formatted content that came with the record is removed, so that a stale one is not returned.
   *
   * @return the content of the parsed record as JSON text, to write the content that was checked
   * @throws FormatRecordException when the record cannot be read as its type
   */
  private static String validateParsedRecord(RecordType recordType, Record record) throws FormatRecordException {
    ParsedRecord parsedRecord = record.getParsedRecord();
    parsedRecord.setFormattedContent(null);
    String content = ParsedRecordDaoUtil.contentAsJson(parsedRecord.getContent());
    recordType.validateRecord(record, content);
    return content;
  }

  /**
   * Runs the preparation of a batch, which parses every record, on a worker thread, so that a large batch
   * does not hold the event loop. Runs it on the calling thread when there is no Vert.x context.
   */
  private static <T> Future<T> onWorker(Callable<T> task) {
    Context context = Vertx.currentContext();
    if (context != null) {
      return context.owner().executeBlocking(task, false);
    }
    try {
      return Future.succeededFuture(task.call());
    } catch (Exception e) {
      return Future.failedFuture(e);
    }
  }

  private List<String> validateAndExtractDatabasePersistRecords(List<Record> records,
                                                                RecordType recordType,
                                                                Set<UUID> matchedIds,
                                                                List<Record> dbRecords,
                                                                List<Sql> dbRawRecords,
                                                                List<Sql> dbParsedRecords,
                                                                List<Sql> dbErrorRecords) {
    List<String> errorMessages = new ArrayList<>();
    records.stream()
      .map(RecordDaoUtil::ensureRecordHasId)
      .map(RecordDaoUtil::ensureRecordHasMatchedId)
      .map(RecordDaoUtil::ensureRecordHasSuppressDiscovery)
      .map(RecordDaoUtil::ensureRecordForeignKeys)
      .forEach(record -> {
        // collect unique matched ids to query to determine generation
        matchedIds.add(UUID.fromString(record.getMatchedId()));

        validateRecordType(record, recordType);

        // if record has parsed record, validate it and write the content that was validated
        if (Objects.nonNull(record.getParsedRecord())) {
          try {
            String content = validateParsedRecord(recordType, record);
            dbParsedRecords.add(ParsedRecordDaoUtil.toUpsert(recordType, record.getParsedRecord(), content));
          } catch (Exception e) {
            // create error record and remove from record
            Object content = Optional.ofNullable(record.getParsedRecord())
              .map(ParsedRecord::getContent)
              .orElse(null);
            var errorRecord = new ErrorRecord()
              .withId(record.getId())
              .withDescription(e.getMessage())
              .withContent(content);
            errorMessages.add(format(INVALID_PARSED_RECORD_MESSAGE_TEMPLATE, record.getId(), e.getMessage()));
            record.withErrorRecord(errorRecord)
              .withParsedRecord(null)
              .withLeaderRecordStatus(null);
          }
        }

        if (Objects.nonNull(record.getRawRecord())) {
          dbRawRecords.add(RawRecordDaoUtil.toUpsert(record.getRawRecord()));
        }

        if (Objects.nonNull(record.getErrorRecord())) {
          dbErrorRecords.add(ErrorRecordDaoUtil.toUpsert(record.getErrorRecord()));
        }

        dbRecords.add(record);
      });

    return errorMessages;
  }

  /**
   * A unique constraint violation while saving the records means the same records were saved already, which
   * is reported as {@link DuplicateEventException}. Any other failure is passed on.
   */
  private static Future<int[]> mapUniqueViolation(Throwable error) {
    if (error instanceof PgException pgException && UNIQUE_VIOLATION_SQL_STATE.equals(pgException.getSqlState())) {
      LOG.warn("mapUniqueViolation:: Unique constraint violation: {}", pgException.getMessage());
      return Future.failedFuture(new DuplicateEventException(
        "SQL Unique constraint violation prevented repeatedly saving the record"));
    }
    return Future.failedFuture(error);
  }

  private void validateRecordType(Record recordDto, RecordType recordType) {
    if (recordDto.getRecordType() == null) {
      var error = recordDto.getErrorRecord() != null ? recordDto.getErrorRecord().getDescription() : "";
      throw new BadRequestException(
        StringUtils.defaultIfEmpty(error, String.format("Record with id %s has not record type", recordDto.getId())));
    }

    if (RecordType.valueOf(recordDto.getRecordType().name()) != recordType) {
      throw new BadRequestException("Batch record collection only supports single record type");
    }
  }

  private Future<Void> validateSnapshot(QueryExecutor queryExecutor, UUID snapshotId) {
    return queryExecutor
      .execute(Sql.of("SELECT * FROM " + SNAPSHOTS + " WHERE " + quote(SnapshotsTable.ID) + " = ?", snapshotId))
      .map(rowSet -> {
        if (rowSet.size() == 0) {
          throw new NotFoundException(format(SNAPSHOT_NOT_FOUND_TEMPLATE, snapshotId));
        }
        Row snapshot = rowSet.iterator().next();
        if (Objects.isNull(snapshot.getOffsetDateTime(SnapshotsTable.PROCESSING_STARTED_DATE))) {
          throw new BadRequestException(format(SNAPSHOT_NOT_STARTED_MESSAGE_TEMPLATE,
            snapshot.getString(SnapshotsTable.STATUS)));
        }
        return null;
      });
  }

  @Override
  public Future<Record> updateRecord(Record record, Map<String, String> okapiHeaders) {
    var tenantId = okapiHeaders.get(XOkapiHeaders.TENANT);
    LOG.trace("updateRecord:: Updating {} record {} for tenant {}", record.getRecordType(), record.getId(), tenantId);
    return getQueryExecutor(tenantId).transaction(queryExecutor -> getRecordById(queryExecutor, record.getId())
      .compose(optionalRecord -> optionalRecord
        .map(oldRecord -> insertOrUpdateRecord(queryExecutor, record)
          .onSuccess(updatedRecord -> recordDomainEventPublisher.publishRecordUpdated(oldRecord, updatedRecord, okapiHeaders)))
        .orElse(Future.failedFuture(new NotFoundException(format(RECORD_NOT_FOUND_TEMPLATE, record.getId()))))));
  }

  @Override
  public Future<SourceRecordCollection> getSourceRecords(RecordFilter filter, RecordType recordType, RecordSort sort,
                                                         int offset, int limit, String tenantId) {
    SqlCondition condition = filter.toCondition().and(recordType.getSourceRecordImplicitCondition());
    return getQueryExecutor(tenantId).execute(countCte(condition)
      .append("SELECT " + recordColumns(recordType) + ", " + quote(COUNT) + " FROM " + RECORDS
        + joinParsedRecords("LEFT", recordType) + JOIN_CTE_COUNT)
      .append(condition.toWhere())
      .append(sort.toOrderBy().toSql())
      .append(page(offset, limit))
    ).map(this::toSourceRecordCollection);
  }

  @Override
  public Flowable<SourceRecord> streamSourceRecords(RecordFilter filter, RecordType recordType, RecordSort sort,
                                                    int offset, int limit, String tenantId) {
    Sql sql = Sql.of("SELECT " + recordColumns(recordType)
        + " FROM " + RECORDS + joinParsedRecords("INNER", recordType))
      .append(filter.toCondition().and(recordType.getSourceRecordImplicitCondition()).toWhere())
      .append(sort.toOrderBy().toSql())
      .append(page(offset, limit));

    return streamInTransaction(tenantId, sql, 1, row -> toSourceRecord(toRow(row)));
  }

  @Override
  public Future<SourceRecordCollection> getSourceRecords(List<String> externalIds, IdType idType, RecordType recordType, Boolean deleted, String tenantId) {
    SqlCondition condition = RecordDaoUtil.getExternalIdsCondition(externalIds, idType)
      .and(RecordDaoUtil.filterRecordByDeleted(deleted));
    // the total counts the records, the source records are those with a leader record status
    return getQueryExecutor(tenantId).execute(countCte(condition.and(recordType.getRecordImplicitCondition()))
      .append("SELECT " + recordColumns(recordType) + ", " + quote(COUNT) + " FROM " + RECORDS
        + joinParsedRecords("LEFT", recordType) + JOIN_CTE_COUNT)
      .append(condition.and(recordType.getSourceRecordImplicitCondition()).toWhere())
    ).map(this::toSourceRecordCollection);
  }

  @Override
  public Future<Optional<SourceRecord>> getSourceRecordByExternalId(String externalId, IdType idType,
                                                                    Record.State state, String tenantId) {
    SqlCondition condition = buildConditionBasedOnState(externalId, idType, state);
    return getSourceRecordByCondition(condition, tenantId);
  }

  @Override
  public Future<Optional<SourceRecord>> getSourceRecordByExternalId(QueryExecutor queryExecutor, String externalId,
                                                                    IdType idType, Record.State state) {
    SqlCondition condition = buildConditionBasedOnState(externalId, idType, state);
    return getSourceRecordByCondition(queryExecutor, condition);
  }

  @Override
  public Future<Optional<SourceRecord>> getSourceRecordByCondition(SqlCondition condition, String tenantId) {
    return getQueryExecutor(tenantId)
      .transaction(queryExecutor -> getSourceRecordByCondition(queryExecutor, condition));
  }

  @Override
  public Future<Optional<SourceRecord>> getSourceRecordByCondition(QueryExecutor queryExecutor,
                                                                   SqlCondition condition) {
    return RecordDaoUtil.findByCondition(queryExecutor, condition)
      .compose(optionalRecord -> {
        if (optionalRecord.isEmpty()) {
          return Future.succeededFuture(Optional.empty());
        }
        return lookupAssociatedRecords(queryExecutor, optionalRecord.get(), false)
          .map(RecordDaoUtil::toSourceRecord)
          .map(sourceRecord -> Objects.nonNull(sourceRecord.getParsedRecord())
            ? Optional.of(sourceRecord)
            : Optional.<SourceRecord>empty());
      });
  }

  @Override
  public Future<Integer> calculateGeneration(QueryExecutor queryExecutor, Record record) {
    String snapshotIdColumn = column(SnapshotsTable.TABLE, SnapshotsTable.ID);
    return queryExecutor.execute(Sql.of(
        "SELECT MAX(" + qualified(RecordsTable.GENERATION) + ") AS " + quote(RecordsTable.GENERATION)
          + " FROM " + RECORDS + " INNER JOIN " + SNAPSHOTS
          + " ON " + qualified(RecordsTable.SNAPSHOT_ID) + " = " + snapshotIdColumn
          + " WHERE " + qualified(RecordsTable.MATCHED_ID) + " = ?"
          + " AND " + column(SnapshotsTable.TABLE, SnapshotsTable.UPDATED_DATE)
          + " < (SELECT " + column(SnapshotsTable.TABLE, SnapshotsTable.PROCESSING_STARTED_DATE)
          + " FROM " + SNAPSHOTS + " WHERE " + snapshotIdColumn + " = ?)",
        UUID.fromString(record.getMatchedId()), UUID.fromString(record.getSnapshotId())))
      .map(rowSet -> {
        Integer generation = rowSet.iterator().next().getInteger(RecordsTable.GENERATION);
        return Objects.nonNull(generation) ? ++generation : 0;
      });
  }

  @Override
  public Future<ParsedRecord> updateParsedRecord(Record record, Map<String, String> okapiHeaders) {
    var tenantId = okapiHeaders.get(XOkapiHeaders.TENANT);
    LOG.trace("updateParsedRecord:: Updating {} record {} for tenant {}", record.getRecordType(),
      record.getId(), tenantId);
    return getQueryExecutor(tenantId)
      .transaction(queryExecutor -> getRecordById(queryExecutor, record.getId())
      .compose(optionalRecord -> optionalRecord.map(oldRecord ->
          updateExternalIdsForRecord(queryExecutor, record).compose(updatedRecord ->
            ParsedRecordDaoUtil.update(queryExecutor, record.getParsedRecord(), ParsedRecordDaoUtil.toRecordType(record))
              .onSuccess(v -> recordDomainEventPublisher
                .publishRecordUpdated(oldRecord, updatedRecord.withParsedRecord(record.getParsedRecord()), okapiHeaders))
              .map(v -> record.getParsedRecord()))
        )
        .orElse(Future.failedFuture(new NotFoundException(format(RECORD_NOT_FOUND_TEMPLATE, record.getId()))))));
  }

  @Override
  public Future<ParsedRecordsBatchResponse> updateParsedRecords(RecordCollection recordCollection, Map<String, String> okapiHeaders) {
    var tenantId = okapiHeaders.get(XOkapiHeaders.TENANT);
    logRecordCollection("updateParsedRecords:: Updating", recordCollection, tenantId);
    Context context = Vertx.currentContext();
    if (context == null) return Future.failedFuture("updateParsedRecords must be called by a vertx thread");

    List<Record> recordsUpdated = new ArrayList<>();
    validateRecords(recordCollection.getRecords());

    return getRecordsByIds(recordCollection, tenantId)
      .compose(oldRecords -> updateParsedRecordsInBatch(recordCollection, tenantId, recordsUpdated)
        .onSuccess(response -> {
            Map<String, Record> recordIdToOldRecord = oldRecords.getRecords().stream()
              .collect(Collectors.toMap(
                Record::getId,
                aRecord -> aRecord
              ));

            recordsUpdated.forEach(updated -> {
              if (recordIdToOldRecord.containsKey(updated.getId())) {
                recordDomainEventPublisher.publishRecordUpdated(recordIdToOldRecord.get(updated.getId()), updated, okapiHeaders);
              }
            });
          }
        ));
  }

  private Future<ParsedRecordsBatchResponse> updateParsedRecordsInBatch(RecordCollection recordCollection,
                                                                        String tenantId, List<Record> recordsUpdated) {
    // the statements and the validation errors, prepared once for every attempt of the transaction
    List<Record> records = new ArrayList<>();
    List<Sql> recordUpdates = new ArrayList<>();
    List<Record> parsedRecords = new ArrayList<>();
    List<Sql> parsedRecordUpdates = new ArrayList<>();
    List<String> validationErrors = new ArrayList<>();

    return onWorker(() -> {
      recordCollection.getRecords().forEach(aRecord -> formUpdateConditions(aRecord, records, recordUpdates,
        parsedRecords, parsedRecordUpdates, validationErrors));
      return null;
    }).compose(prepared -> getQueryExecutor(tenantId).transaction(txQE -> {
        // collected for each attempt, so that a retried transaction does not report a record twice
        List<String> errorMessages = new ArrayList<>(validationErrors);
        List<Record> updated = new ArrayList<>();
        return txQE.executeAll(recordUpdates)
          .compose(recordUpdateResults -> {
            for (int i = 0; i < recordUpdateResults.length; i++) {
              if (recordUpdateResults[i] == 0) {
                errorMessages.add(format("Record with id %s was not updated", records.get(i).getId()));
              }
            }
            return txQE.executeAll(parsedRecordUpdates);
          })
          .map(parsedRecordUpdateResults -> {
            for (int i = 0; i < parsedRecordUpdateResults.length; i++) {
              var parsedRecord = parsedRecords.get(i);
              if (parsedRecordUpdateResults[i] == 0) {
                errorMessages.add(format("Parsed Record with id '%s' was not updated",
                  parsedRecord.getParsedRecord().getId()));
              } else {
                updated.add(parsedRecord);
              }
            }
            return new ParsedRecordsUpdate(updated, errorMessages);
          });
      }))
      .map(update -> {
        recordsUpdated.addAll(update.updated());
        return new ParsedRecordsBatchResponse()
          .withErrorMessages(update.errorMessages())
          .withParsedRecords(update.updated().stream().map(Record::getParsedRecord).toList())
          .withTotalRecords(update.updated().size());
      })
      .onSuccess(v -> LOG.debug("updateParsedRecords:: Parsed records update was successful"))
      .onFailure(e -> LOG.warn("updateParsedRecords:: Error during update of parsed records", e));
  }

  /**
   * The records whose parsed records were updated, and the errors of the update.
   */
  private record ParsedRecordsUpdate(List<Record> updated, List<String> errorMessages) {
  }

  /**
   * Adds the update of the record, when it has values to update, and of its parsed record, when it is valid.
   * {@code records} and {@code parsedRecords} are the records of the updates, in the same order.
   */
  private static void formUpdateConditions(Record aRecord, List<Record> records,
                                           List<Sql> recordUpdates,
                                           List<Record> parsedRecords,
                                           List<Sql> parsedRecordUpdates,
                                           List<String> errorMessages) {
    // only the external record properties that are set are updated
    ColumnValues recordValues = ColumnValues.skippingNulls();
    ExternalIdsHolder externalIdsHolder = aRecord.getExternalIdsHolder();
    AdditionalInfo additionalInfo = aRecord.getAdditionalInfo();
    Metadata metadata = aRecord.getMetadata();

    if (Objects.nonNull(externalIdsHolder)) {
      var recordType = aRecord.getRecordType();
      String externalId = getExternalId(externalIdsHolder, recordType);
      String externalHrid = getExternalHrid(externalIdsHolder, recordType);
      recordValues
        .set(RecordsTable.EXTERNAL_ID, uuidOrNull(externalId))
        .set(RecordsTable.EXTERNAL_HRID, StringUtils.isNotEmpty(externalHrid) ? externalHrid : null);
    }

    if (Objects.nonNull(additionalInfo)) {
      recordValues.set(RecordsTable.SUPPRESS_DISCOVERY, additionalInfo.getSuppressDiscovery());
    }

    if (Objects.nonNull(metadata)) {
      recordValues
        .set(RecordsTable.CREATED_BY_USER_ID, uuidOrNull(metadata.getCreatedByUserId()))
        .set(RecordsTable.CREATED_DATE, toOffsetDateTime(metadata.getCreatedDate()))
        .set(RecordsTable.UPDATED_BY_USER_ID, uuidOrNull(metadata.getUpdatedByUserId()))
        .set(RecordsTable.UPDATED_DATE, toOffsetDateTime(metadata.getUpdatedDate()));
    }

    // only attempt update if has id and external values to update
    if (!recordValues.isEmpty() && Objects.nonNull(aRecord.getId())) {
      records.add(aRecord);
      recordUpdates.add(recordValues.toUpdate(RecordsTable.TABLE,
        SqlCondition.of(RecordsTable.ID + " = ?", UUID.fromString(aRecord.getId()))));
    }

    try {
      RecordType recordType = toRecordType(aRecord.getRecordType().name());
      String content = validateParsedRecord(recordType, aRecord);
      UUID parsedRecordId = UUID.fromString(aRecord.getParsedRecord().getId());
      parsedRecordUpdates.add(ParsedRecordDaoUtil.toUpdate(recordType, parsedRecordId, content));
      parsedRecords.add(aRecord);

    } catch (Exception e) {
      errorMessages.add(format(INVALID_PARSED_RECORD_MESSAGE_TEMPLATE, aRecord.getId(), e.getMessage()));
      // if invalid parsed record, set id to null to filter out
      aRecord.getParsedRecord()
        .setId(null);
    }
  }

  @Override
  public Future<Optional<Record>> getRecordByExternalId(String externalId, IdType idType,
                                                        String tenantId) {
    return getQueryExecutor(tenantId)
      .transaction(queryExecutor -> getRecordByExternalId(queryExecutor, externalId, idType));
  }

  @Override
  public Future<Optional<Record>> getRecordByExternalId(QueryExecutor queryExecutor, String externalId, IdType idType) {
    SqlCondition condition = RecordDaoUtil.getExternalIdCondition(externalId, idType)
      .and(filterRecordByState(Record.State.ACTUAL).or(filterRecordByState(Record.State.DELETED)));

    return queryExecutor.execute(Sql.of("SELECT * FROM " + RECORDS)
        .append(condition.toWhere())
        .append(" ORDER BY " + qualified(RecordsTable.GENERATION) + " DESC LIMIT 1"))
      .map(rowSet -> rowSet.size() == 0
        ? Optional.<Record>empty() : Optional.of(RecordDaoUtil.toRecord(rowSet.iterator().next())))
      .compose(optionalRecord -> optionalRecord
        .map(aRecord -> lookupAssociatedRecords(queryExecutor, aRecord, false).map(Optional::of))
        .orElse(Future.failedFuture(new NotFoundException(format(RECORD_NOT_FOUND_BY_ID_TYPE, idType, externalId)))));
  }

  @Override
  public Future<MarcBibCollection> verifyMarcBibRecords(List<String> marcBibIds, String tenantId) {
    if (marcBibIds.isEmpty()) {
      return Future.succeededFuture(new MarcBibCollection());
    }
    String externalHrid = qualified(RecordsTable.EXTERNAL_HRID);
    Sql sql = Sql.of("SELECT DISTINCT marc." + HRID + " FROM (SELECT unnest(?::text[]) AS " + HRID + ") AS marc"
        + " LEFT JOIN " + RECORDS + " ON " + externalHrid + " = marc." + HRID
        + " AND " + qualified(RecordsTable.RECORD_TYPE) + " = ?::" + RecordsTable.RECORD_TYPE_TYPE
        + " WHERE " + externalHrid + " IS NULL",
      marcBibIds.toArray(new String[0]), Record.RecordType.MARC_BIB.value());

    return getQueryExecutor(tenantId).transaction(queryExecutor -> queryExecutor.execute(sql))
      .map(this::toMarcBibCollection);
  }

  private MarcBibCollection toMarcBibCollection(RowSet<Row> rowSet) {
    MarcBibCollection marcBibCollection = new MarcBibCollection();
    List<String> ids = rowSet.stream()
      .map(row -> row.getString(HRID))
      .toList();

    if (!ids.isEmpty()) {
      marcBibCollection.withInvalidMarcBibIds(ids);
    }
    return marcBibCollection;
  }

  @Override
  public Future<Record> saveUpdatedRecord(QueryExecutor queryExecutor, Record newRecord, Record oldRecord, Map<String, String> okapiHeaders) {
    LOG.trace("saveUpdatedRecord:: Saving updated record {}", newRecord.getId());
    return getRecordById(queryExecutor, oldRecord.getId())
      .compose(optionalRecord -> optionalRecord
        .map(existingRecord -> insertOrUpdateRecord(queryExecutor, oldRecord)
          .compose(r -> insertOrUpdateRecord(queryExecutor, newRecord))
          .onSuccess(updatedRecord ->
            recordDomainEventPublisher.publishRecordUpdated(existingRecord, updatedRecord, okapiHeaders)))
        .orElse(Future.failedFuture(new NotFoundException(format(RECORD_NOT_FOUND_TEMPLATE, oldRecord.getId())))));
  }

  @Override
  public Future<Boolean> updateSuppressFromDiscoveryForRecord(String id, IdType idType, Boolean suppress, String tenantId) {
    LOG.trace("updateSuppressFromDiscoveryForRecord:: Updating suppress from discovery with value {} for record with {} {} for tenant {}", suppress, idType, id, tenantId);
    return getQueryExecutor(tenantId)
      .transaction(queryExecutor -> getRecordByExternalId(queryExecutor, id, idType)
        .compose(optionalRecord -> optionalRecord
          .map(record -> RecordDaoUtil.update(queryExecutor, record.withAdditionalInfo(record.getAdditionalInfo().withSuppressDiscovery(suppress))))
          .orElse(Future.failedFuture(new NotFoundException(format(RECORD_NOT_FOUND_BY_ID_TYPE, idType, id))))))
      .map(u -> true);
  }

  @Override
  public Future<Boolean> deleteRecordsBySnapshotId(String snapshotId, String tenantId) {
    LOG.trace("deleteRecordsBySnapshotId:: Deleting records by snapshotId {} for tenant {}", snapshotId, tenantId);
    return SnapshotDaoUtil.delete(getQueryExecutor(tenantId), snapshotId);
  }

  @Override
  public Future<Boolean> deleteRecordsByExternalId(String externalId, Map<String, String> okapiHeaders) {
    var idType = IdType.EXTERNAL;
    var tenantId = okapiHeaders.get(XOkapiHeaders.TENANT);
    LOG.trace("deleteRecordsByExternalId:: Deleting records by externalId {} for tenant {}", externalId, tenantId);
    var externalUuid = UUID.fromString(externalId);
    return getQueryExecutor(tenantId).transaction(queryExecutor -> getRecordByExternalId(queryExecutor, externalId, idType)
      .compose(optionalRecord -> optionalRecord.map(aRecord -> queryExecutor
        .execute(Sql.of("DELETE FROM " + quote(MARC_RECORDS_TABLE) + " USING " + RECORDS
          + " WHERE " + column(MARC_RECORDS_TABLE, ParsedRecordsTable.ID) + " = " + RECORD_ID
          + " AND " + qualified(RecordsTable.EXTERNAL_ID) + " = ?", externalUuid))
        .compose(rowSet -> queryExecutor.execute(Sql.of("DELETE FROM " + RECORDS
              + " WHERE " + quote(RecordsTable.EXTERNAL_ID) + " = ?", externalUuid))
          .onSuccess(updatedRecord -> recordDomainEventPublisher.publishRecordDeleted(aRecord, okapiHeaders)))
      ).orElse(Future.failedFuture(new NotFoundException(format(RECORD_NOT_FOUND_BY_ID_TYPE, idType, externalId))))).map(v -> true));
  }

  @Override
  public Future<Void> deleteRecords(int lastUpdatedDays, int limit, String tenantId) {
    LOG.trace("deleteRecords:: Deleting record by last {} days for tenant {}", lastUpdatedDays, tenantId);
    Promise<Void> promise = Promise.promise();
    Sql selectIdsForDeleteQuery = Sql.of("SELECT " + RECORD_ID + " FROM " + RECORDS
        + " WHERE " + qualified(RecordsTable.STATE) + " = ?::" + RecordsTable.STATE_TYPE
        + " AND " + qualified(RecordsTable.UPDATED_DATE) + " <= ?"
        + " ORDER BY " + qualified(RecordsTable.CREATED_DATE) + " ASC",
      Record.State.DELETED.value(), OffsetDateTime.now().minusDays(lastUpdatedDays));
    if (limit > 0) {
      selectIdsForDeleteQuery = selectIdsForDeleteQuery.append(" LIMIT ?", limit);
    }
    getQueryExecutor(tenantId).execute(Sql.of("DELETE FROM " + RECORDS + " WHERE " + RECORD_ID + " IN (")
        .append(selectIdsForDeleteQuery)
        .append(")"))
      .onSuccess(succeededAr -> promise.complete())
      .onFailure(promise::fail);
    return promise.future();
  }

  /**
   * Deletes old versions of Marc Indexers based on tenant ID.
   *
   * @param tenantId The ID of the tenant for which the Marc Indexers are being deleted.
   * @return A Future of Boolean that completes successfully with a value of 'true' if the deletion was successful,
   * or 'false' if it was not.
   */
  @Override
  public Future<Boolean> deleteMarcIndexersOldVersions(String tenantId, Integer oneTimeLimit) {
    return executeInTransaction(txQE -> acquireLock(txQE, INDEXERS_DELETION_LOCK_NAMESPACE_ID, tenantId.hashCode())
      .compose(isLockAcquired -> {
        if (Boolean.FALSE.equals(isLockAcquired)) {
          LOG.info("deleteMarcIndexersOldVersions:: Previous marc_indexers old version deletion still ongoing, tenantId: '{}'", tenantId);
          return Future.succeededFuture(false);
        }
        return deleteMarcIndexersOldVersions(txQE, tenantId, oneTimeLimit);
      }), tenantId);
  }

  private Future<Boolean> deleteMarcIndexersOldVersions(QueryExecutor queryExecutor, String tenantId, Integer oneTimeLimit) {
    LOG.trace("deleteMarcIndexersOldVersions:: Deleting old marc indexers versions tenantId={}", tenantId);
    long startTime = System.nanoTime();

    return queryExecutor
      .execute(Sql.of(CALL_DELETE_OLD_MARC_INDEXERS_VERSIONS_PROCEDURE, oneTimeLimit))
      .onFailure(th -> LOG.error("Something happened while deleting old marc_indexers versions tenantId={}", tenantId, th))
      .map(res -> {
        double durationSeconds = TenantUtil.calculateDurationSeconds(startTime);
        LOG.info("deleteMarcIndexersOldVersions:: Completed successfully for tenantId={}. Duration= {}s", tenantId, durationSeconds);
        return true;
      })
      .recover(th -> {
        double durationSeconds = TenantUtil.calculateDurationSeconds(startTime);
        LOG.error("deleteMarcIndexersOldVersions:: Failed for tenantId={}. Duration= {}s", tenantId, durationSeconds, th);
        return Future.succeededFuture(false);
      });
  }

  @Override
  public Future<Void> updateRecordsState(String matchedId, Record.State state, RecordType recordType, String tenantId) {
    LOG.trace("updateRecordsState:: Updating records state with value {} by matchedId {} for tenant {}", state, matchedId, tenantId);
    if (recordType == RecordType.MARC_AUTHORITY && state == Record.State.DELETED) {
      return updateMarcAuthorityRecordsStateAsDeleted(matchedId, tenantId);
    }

    Promise<Void> promise = Promise.promise();
    getQueryExecutor(tenantId).execute(ColumnValues.withNulls()
        .set(RecordsTable.STATE, state.value(), RecordsTable.STATE_TYPE)
        .toUpdate(RECORDS, SqlCondition.of(qualified(RecordsTable.MATCHED_ID) + " = ?", UUID.fromString(matchedId))))
      .onSuccess(succeededAr -> promise.complete())
      .onFailure(promise::fail);
    return promise.future();
  }

  private Future<Void> updateMarcAuthorityRecordsStateAsDeleted(String matchedId, String tenantId) {
    RecordFilter filter = RecordFilter.all().withRecordId(matchedId);
    return getQueryExecutor(tenantId).transaction(queryExecutor -> getRecords(filter, RecordType.MARC_AUTHORITY,
        RecordSort.unsorted(), 0, RECORDS_LIMIT, tenantId)
      .compose(recordCollection -> {
        List<Future<Record>> futures = recordCollection.getRecords().stream()
          .map(recordToUpdate -> updateMarcAuthorityRecordWithDeletedState(queryExecutor, ensureRecordForeignKeys(recordToUpdate)))
          .toList();

        Promise<Void> result = Promise.promise();
        Future.all(futures).onComplete(ar -> {
          if (ar.succeeded()) {
            result.complete();
          } else {
            result.fail(ar.cause());
            LOG.warn("Error during update records state to DELETED", ar.cause());
          }
        });
        return result.future();
      }));
  }

  private Future<Record> updateMarcAuthorityRecordWithDeletedState(QueryExecutor queryExecutor, Record record) {
    record.withState(Record.State.DELETED);
    if (Objects.nonNull(record.getParsedRecord())) {
      record.getParsedRecord().setId(record.getId());
      ParsedRecordDaoUtil.updateLeaderStatus(record.getParsedRecord(), 'd');
      return ParsedRecordDaoUtil.update(queryExecutor, record.getParsedRecord(), ParsedRecordDaoUtil.toRecordType(record))
        .compose(parsedRecord -> {
          record.withLeaderRecordStatus(ParsedRecordDaoUtil.getLeaderStatus(record.getParsedRecord()));
          return RecordDaoUtil.update(queryExecutor, record);
        });
    }
    return RecordDaoUtil.update(queryExecutor, record);
  }

  private static String parsedRecordColumn(RecordType recordType, String column) {
    return column(recordType.getTableName(), column);
  }

  /**
   * @param joinType {@code LEFT} or {@code INNER}
   */
  private static String joinParsedRecords(String joinType, RecordType recordType) {
    return " " + joinType + " JOIN " + quote(recordType.getTableName())
      + " ON " + RECORD_ID + " = " + parsedRecordColumn(recordType, ParsedRecordsTable.ID);
  }

  /**
   * The record columns and the content of the parsed record, as {@code content}.
   */
  private static String recordColumns(RecordType recordType) {
    return RECORD_COLUMNS + ", " + parsedRecordColumn(recordType, ParsedRecordsTable.CONTENT);
  }

  /**
   * The record columns and the contents of its parsed, raw and error records.
   */
  private static String allRecordColumns(RecordType recordType) {
    return RECORD_COLUMNS
      + ", " + parsedRecordColumn(recordType, ParsedRecordsTable.CONTENT) + " AS " + PARSED_RECORD_CONTENT
      + ", " + column(RawRecordsTable.TABLE, RawRecordsTable.CONTENT) + " AS " + RAW_RECORD_CONTENT
      + ", " + column(ErrorRecordsTable.TABLE, ErrorRecordsTable.CONTENT) + " AS " + ERROR_RECORD_CONTENT
      + ", " + column(ErrorRecordsTable.TABLE, ErrorRecordsTable.DESCRIPTION);
  }

  /**
   * @return {@code WITH cte AS (SELECT COUNT(*) FROM records_lb WHERE ...) }
   */
  private static Sql countCte(SqlCondition condition) {
    return Sql.of("WITH " + CTE + " AS (SELECT COUNT(*) FROM " + RECORDS).append(condition.toWhere()).append(") ");
  }

  private static Sql page(int offset, int limit) {
    return Sql.of(" OFFSET ? LIMIT ?", offset, limit);
  }

  private PgPoolQueryExecutor getQueryExecutor(String tenantId) {
    return postgresClientFactory.getQueryExecutor(tenantId);
  }

  private Pool getCachedPool(String tenantId) {
    return postgresClientFactory.getCachedPool(tenantId);
  }

  private <T> Flowable<T> streamInTransaction(String tenantId, Sql sql, int fetchSize,
                                              Function<io.vertx.reactivex.sqlclient.Row, T> mapper) {
    return getCachedPool(tenantId)
      .rxGetConnection()
      .flatMapPublisher(conn -> conn.rxBegin()
        .flatMapPublisher(tx -> conn.rxPrepare(sql.toPostgres())
          .flatMapPublisher(stmt -> createStreamContext(conn, tx, stmt, fetchSize, sql.toTuple())
            .flatMap(context -> context.flowable(mapper)))
          // Handles prepare() failures directly, plus errors rethrown after createStreamContext()
          // or StreamContext have already performed cleanup. Duplicate rollback/close attempts are
          // tolerated because rollback/close errors are suppressed.
          .onErrorResumeNext((Throwable error) -> rollbackTransactionAndClose(conn, tx)
            .andThen(Flowable.error(error))))
        // Catches begin failures (no transaction exists) and re-propagated errors from the
        // inner chain (already cleaned up; close here is idempotent via onErrorComplete).
        .onErrorResumeNext((Throwable error) -> conn.rxClose()
          .onErrorComplete()
          .andThen(Flowable.error(error))));
  }

  private Flowable<StreamContext> createStreamContext(SqlConnection conn, Transaction tx, PreparedStatement stmt,
                                                      int fetchSize, io.vertx.sqlclient.Tuple params) {
    try {
      return Flowable.just(new StreamContext(conn, tx, stmt,
        stmt.createStream(fetchSize, io.vertx.reactivex.sqlclient.Tuple.newInstance(params))));
    } catch (RuntimeException error) {
      return stmt.rxClose()
        .onErrorComplete()
        .andThen(rollbackTransactionAndClose(conn, tx))
        .andThen(Flowable.<StreamContext>error(error));
    }
  }

  private Completable rollbackTransactionAndClose(SqlConnection conn, Transaction tx) {
    return tx.rxRollback()
      .onErrorComplete()
      .andThen(conn.rxClose().onErrorComplete());
  }

  private Row toRow(io.vertx.reactivex.sqlclient.Row row) {
    return row.getDelegate();
  }

  private static final class StreamContext {

    private static final Logger LOG = LogManager.getLogger();

    private final SqlConnection connection;
    private final Transaction transaction;
    private final PreparedStatement statement;
    private final RowStream<io.vertx.reactivex.sqlclient.Row> stream;
    private final AtomicBoolean finished = new AtomicBoolean();

    private StreamContext(SqlConnection connection, Transaction transaction, PreparedStatement statement,
                          RowStream<io.vertx.reactivex.sqlclient.Row> stream) {
      this.connection = connection;
      this.transaction = transaction;
      this.statement = statement;
      this.stream = stream;
    }

    private <T> Flowable<T> flowable(Function<io.vertx.reactivex.sqlclient.Row, T> mapper) {
      return stream.toFlowable()
        .map(mapper::apply)
        .concatWith(commitAndCloseOnce().andThen(Flowable.empty()))
        .onErrorResumeNext((Throwable error) -> rollbackAndCloseOnce().andThen(Flowable.<T>error(error)))
        .doOnCancel(() -> rollbackAndCloseOnce()
          .subscribe(() -> {}, error -> LOG.warn("Error during cancel cleanup", error)));
    }

    private Completable commitAndCloseOnce() {
      return Completable.defer(() -> {
        if (!finished.compareAndSet(false, true)) {
          return Completable.complete();
        }
        // Close on both paths — only one executes: error branch or success branch.
        return transaction.rxCommit()
          .onErrorResumeNext(error -> closeResources()
            .andThen(Completable.error(error)))
          .andThen(closeResources());
      });
    }

    private Completable rollbackAndCloseOnce() {
      return Completable.defer(() -> {
        if (!finished.compareAndSet(false, true)) {
          return Completable.complete();
        }
        // Stream close before rollback: the cursor must be quiesced before the
        // owning transaction is rolled back. Cannot delegate to closeResources()
        // because the rollback must be interleaved between stream and statement close.
        return stream.rxClose()
          .onErrorComplete()
          .andThen(transaction.rxRollback().onErrorComplete())
          .andThen(statement.rxClose().onErrorComplete())
          .andThen(connection.rxClose().onErrorComplete());
      });
    }

    private Completable closeResources() {
      return stream.rxClose()
        .onErrorComplete()
        .andThen(statement.rxClose().onErrorComplete())
        .andThen(connection.rxClose().onErrorComplete());
    }
  }

  private Future<Optional<Record>> lookupAssociatedRecords(QueryExecutor queryExecutor, Optional<Record> record,
                                                           boolean includeErrorRecord) {
    if (record.isPresent()) {
      return lookupAssociatedRecords(queryExecutor, record.get(), includeErrorRecord).map(Optional::of);
    }
    return Future.succeededFuture(record);
  }

  private Future<Record> lookupAssociatedRecords(QueryExecutor queryExecutor, Record record, boolean includeErrorRecord) {
    List<Future<Record>> futures = new ArrayList<>();
    futures.add(RawRecordDaoUtil.findById(queryExecutor, record.getId()).map(rr -> {
      rr.ifPresent(record::withRawRecord);
      return record;
    }));
    futures.add(ParsedRecordDaoUtil.findById(queryExecutor, record.getId(), ParsedRecordDaoUtil.toRecordType(record)).map(pr -> {
      pr.ifPresent(record::withParsedRecord);
      return record;
    }));
    if (includeErrorRecord) {
      futures.add(ErrorRecordDaoUtil.findById(queryExecutor, record.getId()).map(er -> {
        er.ifPresent(record::withErrorRecord);
        return record;
      }));
    }
    return Future.all(futures).map(res -> record);
  }

  private Future<Record> insertOrUpdateRecord(QueryExecutor queryExecutor, Record record) {
    return RawRecordDaoUtil.save(queryExecutor, record.getRawRecord())
      .compose(rawRecord -> {
        if (Objects.nonNull(record.getParsedRecord())) {
          return insertOrUpdateParsedRecord(queryExecutor, record);
        }
        return Future.succeededFuture(null);
      })
      .compose(parsedRecord -> {
        if (Objects.nonNull(record.getErrorRecord())) {
          return ErrorRecordDaoUtil.save(queryExecutor, record.getErrorRecord());
        }
        return Future.succeededFuture(null);
      })
      .compose(errorRecord -> RecordDaoUtil.save(queryExecutor, record)).map(savedRecord -> {
        if (Objects.nonNull(record.getRawRecord())) {
          savedRecord.withRawRecord(record.getRawRecord());
        }
        if (Objects.nonNull(record.getParsedRecord())) {
          savedRecord.withParsedRecord(record.getParsedRecord());
        }
        if (Objects.nonNull(record.getErrorRecord())) {
          savedRecord.withErrorRecord(record.getErrorRecord());
        }
        return savedRecord;
      });
  }

  private Future<ParsedRecord> insertOrUpdateParsedRecord(QueryExecutor queryExecutor, Record record) {
    try {
      LOG.trace("insertOrUpdateParsedRecord:: Inserting or updating {} parsed record", record.getRecordType());
      RecordType recordType = toRecordType(record.getRecordType().name());
      validateParsedRecord(recordType, record);
      return ParsedRecordDaoUtil.save(queryExecutor, record.getParsedRecord(), ParsedRecordDaoUtil.toRecordType(record))
        .map(parsedRecord -> {
          record.withLeaderRecordStatus(ParsedRecordDaoUtil.getLeaderStatus(record.getParsedRecord()));
          return parsedRecord;
        });
    } catch (Exception e) {
      LOG.warn("insertOrUpdateParsedRecord:: Invalid {} record", record.getRecordType(), e);
      record.withErrorRecord(new ErrorRecord()
        .withId(record.getId())
        .withDescription(e.getMessage())
        .withContent(record.getParsedRecord().getContent()));
      record.withParsedRecord(null)
        .withLeaderRecordStatus(null);
      return Future.succeededFuture(null);
    }
  }

  private Future<RecordCollection> getRecordsByIds(RecordCollection recordCollection, String tenantId) {
    // a record may come without an id, its parsed record is updated by the parsed record id
    List<String> ids = recordCollection.getRecords().stream()
      .map(Record::getId)
      .filter(StringUtils::isNotEmpty)
      .toList();
    if (ids.isEmpty()) {
      // an empty list of ids does not filter, it would read any records
      return Future.succeededFuture(new RecordCollection().withRecords(new ArrayList<>()).withTotalRecords(0));
    }
    RecordFilter filter = RecordFilter.all().withIds(ids);
    var recordType = ParsedRecordDaoUtil.toRecordType(recordCollection.getRecords().getFirst());
    return getRecords(filter, recordType, RecordSort.unsorted(), 0, recordCollection.getTotalRecords(), tenantId);
  }

  private Future<Record> updateExternalIdsForRecord(QueryExecutor queryExecutor, Record aRecord) {
    LOG.trace("updateExternalIdsForRecord:: Updating external ids for {} record", aRecord.getRecordType());
    return RecordDaoUtil.findById(queryExecutor, aRecord.getId())
      .map(optionalRecord -> {
        if (optionalRecord.isPresent()) {
          return optionalRecord;
        }
        String rollBackMessage = format(RECORD_NOT_FOUND_TEMPLATE, aRecord.getId());
        throw new NotFoundException(rollBackMessage);
      })
      .map(Optional::get)
      .compose(persistedRecord -> {
        persistedRecord.withExternalIdsHolder(aRecord.getExternalIdsHolder())
          .withAdditionalInfo(aRecord.getAdditionalInfo())
          .withMetadata(aRecord.getMetadata());
        return RecordDaoUtil.update(queryExecutor, persistedRecord);
      });
  }

  private void validateRecords(List<Record> records) {
    Set<String> recordTypes = new HashSet<>();
    records.forEach(aRecord -> {
      validateParsedRecordId(aRecord);

      // make sure only one record type
      recordTypes.add(aRecord.getRecordType().name());
      if (recordTypes.size() > 1) {
        throw new BadRequestException("Batch record collection only supports single record type");
      }
    });
  }

  private void validateParsedRecordId(Record aRecord) {
    if (Objects.isNull(aRecord.getParsedRecord()) || StringUtils.isEmpty(aRecord.getParsedRecord().getId())) {
      throw new BadRequestException("Each parsed record should contain an id");
    }
  }

  private RecordCollection toRecordCollection(RowSet<Row> rowSet) {
    RecordCollection recordCollection = new RecordCollection().withTotalRecords(0);
    List<Record> records = rowSet.stream().map(row -> {
      recordCollection.setTotalRecords(row.getInteger(COUNT));
      return toRecord(row);
    }).toList();

    if (!records.isEmpty() && Objects.nonNull(records.getFirst().getId())) {
      recordCollection.withRecords(records);
    }
    return recordCollection;
  }

  private StrippedParsedRecordCollection toStrippedParsedRecordCollection(io.vertx.sqlclient.RowSet<Row> rowSet) {
    StrippedParsedRecordCollection recordCollection = new StrippedParsedRecordCollection().withTotalRecords(0);
    List<StrippedParsedRecord> records = rowSet.stream()
      .map(row -> {
        recordCollection.setTotalRecords(row.getInteger(COUNT));
        return toStrippedParsedRecord(row);
      })
      .toList();
    if (!records.isEmpty() && Objects.nonNull(records.getFirst().getId())) {
      recordCollection.withRecords(records);
    }
    return recordCollection;
  }

  /*
   * Code to avoid the occurrence of records when limit equals to zero
   */
  private RecordCollection toRecordCollectionWithLimitCheck(RowSet<Row> rowSet, int limit) {
    // Validation to ignore records insertion to the returned recordCollection when limit equals zero
    int recordsCount = rowSet.size() > 0 ? rowSet.iterator().next().getInteger(COUNT) : 0;
    if (limit == 0) {
      return new RecordCollection().withTotalRecords(recordsCount);
    } else {
      return toRecordCollection(rowSet);
    }
  }

  private SourceRecordCollection toSourceRecordCollection(RowSet<Row> rowSet) {
    SourceRecordCollection sourceRecordCollection = new SourceRecordCollection().withTotalRecords(0);
    List<SourceRecord> sourceRecords = rowSet.stream().map(row -> {
        sourceRecordCollection.setTotalRecords(row.getInteger(COUNT));
        return RecordDaoUtil.toSourceRecord(RecordDaoUtil.toRecord(row))
          .withParsedRecord(ParsedRecordDaoUtil.toParsedRecord(row));
      })
      .toList();
    if (!sourceRecords.isEmpty() && Objects.nonNull(sourceRecords.getFirst().getRecordId())) {
      sourceRecordCollection.withSourceRecords(sourceRecords);
    }
    return sourceRecordCollection;
  }

  private SourceRecord toSourceRecord(Row row) {
    SourceRecord sourceRecord = RecordDaoUtil.toSourceRecord(row);
    ParsedRecord parsedRecord = ParsedRecordDaoUtil.toParsedRecord(row);
    if (Objects.nonNull(parsedRecord.getContent())) {
      sourceRecord.setParsedRecord(parsedRecord);
    }
    return sourceRecord;
  }

  private List<Record> toRecords(RowSet<Row> rowSet) {
    return rowSet.stream().map(this::toRecord).collect(Collectors.toCollection(ArrayList::new));
  }

  private Record toRecord(Row row) {
    Record recordDto = RecordDaoUtil.toRecord(row);
    RawRecord rawRecord = RawRecordDaoUtil.toJoinedRawRecord(row);
    if (Objects.nonNull(rawRecord.getContent())) {
      recordDto.setRawRecord(rawRecord);
    }
    ParsedRecord parsedRecord = ParsedRecordDaoUtil.toJoinedParsedRecord(row);
    if (Objects.nonNull(parsedRecord.getContent())) {
      recordDto.setParsedRecord(parsedRecord);
    }
    ErrorRecord errorRecord = ErrorRecordDaoUtil.toJoinedErrorRecord(row);
    if (Objects.nonNull(errorRecord.getContent())) {
      recordDto.setErrorRecord(errorRecord);
    }
    return recordDto;
  }

  /**
   * Key used to pair pre-modification and post-modification versions of the same logical record.
   * matchedId is stable across generations; id is a per-version identifier used as a fallback
   * only for the rare case where matchedId is not populated.
   */
  private static String recordKey(Record record) {
    return record.getMatchedId() != null ? record.getMatchedId() : record.getId();
  }

  private StrippedParsedRecord toStrippedParsedRecord(Row row) {
    StrippedParsedRecord strippedRecord = RecordDaoUtil.toStrippedParsedRecord(row);
    ParsedRecord parsedRecord = ParsedRecordDaoUtil.toJoinedParsedRecord(row);
    if (Objects.nonNull(parsedRecord.getContent())) {
      strippedRecord.setParsedRecord(parsedRecord);
    }
    return strippedRecord;
  }

  private void logRecordCollection(String msg, RecordCollection recordCollection, String tenantId) {
    if (LOG.isTraceEnabled()) {
      recordCollection.getRecords().forEach(e -> LOG.trace("{} {} record {} for tenant {}", msg, e.getRecordType(), e.getId(), tenantId));
    }
  }

  private static SqlCondition buildConditionBasedOnState(String externalId, IdType idType, Record.State state) {
    SqlCondition stateCondition = state == Record.State.ACTUAL
      ? filterRecordByState(Record.State.ACTUAL).or(filterRecordByState(Record.State.DELETED))
      : filterRecordByState(state);
    return RecordDaoUtil.getExternalIdCondition(externalId, idType)
      .and(stateCondition)
      .and(SqlCondition.of(qualified(RecordsTable.LEADER_RECORD_STATUS) + " IS NOT NULL"));
  }

}
