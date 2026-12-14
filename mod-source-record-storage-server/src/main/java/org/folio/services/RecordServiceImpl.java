package org.folio.services;

import static java.lang.String.format;
import static java.util.Objects.nonNull;
import static org.folio.dao.util.MarcUtil.reorderMarcRecordFields;
import static org.folio.dao.util.RecordDaoUtil.ensureRecordForeignKeys;
import static org.folio.dao.util.RecordDaoUtil.ensureRecordHasId;
import static org.folio.dao.util.RecordDaoUtil.ensureRecordHasSuppressDiscovery;
import static org.folio.dao.util.RecordDaoUtil.getExternalId;
import static org.folio.dao.util.RecordDaoUtil.getExternalIdType;
import static org.folio.dao.util.RecordType.MARC_HOLDING;
import static org.folio.dao.util.SnapshotDaoUtil.SNAPSHOT_NOT_FOUND_TEMPLATE;
import static org.folio.dao.util.SnapshotDaoUtil.SNAPSHOT_NOT_STARTED_MESSAGE_TEMPLATE;
import static org.folio.rest.util.QueryParamUtil.toRecordType;
import static org.folio.services.util.AdditionalFieldsUtil.TAG_999;
import static org.folio.services.util.AdditionalFieldsUtil.addFieldToMarcRecord;
import static org.folio.services.util.AdditionalFieldsUtil.getFieldFromMarcRecord;
import static org.folio.services.util.AdditionalFieldsUtil.getValueFromControlledField;

import io.vertx.core.AsyncResult;
import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import io.vertx.core.streams.WriteStream;
import io.vertx.pgclient.PgException;
import io.vertx.sqlclient.Row;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.ws.rs.BadRequestException;
import javax.ws.rs.NotFoundException;
import net.sf.jsqlparser.JSQLParserException;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.folio.dao.RecordDao;
import org.folio.dao.RecordFilter;
import org.folio.dao.RecordSort;
import org.folio.dao.util.CompositeMatchField;
import org.folio.dao.util.IdType;
import org.folio.dao.util.MatchField;
import org.folio.dao.util.ParsedRecordDaoUtil;
import org.folio.dao.util.RecordDaoUtil;
import org.folio.dao.util.RecordType;
import org.folio.dao.util.SnapshotDaoUtil;
import org.folio.dao.util.executor.QueryExecutor;
import org.folio.dataimport.util.ConnectionParams;
import org.folio.kafka.exception.DuplicateEventException;
import org.folio.okapi.common.XOkapiHeaders;
import org.folio.processing.value.ListValue;
import org.folio.rest.jaxrs.model.FetchParsedRecordsBatchRequest;
import org.folio.rest.jaxrs.model.FieldRange;
import org.folio.rest.jaxrs.model.Filter;
import org.folio.rest.jaxrs.model.MarcBibCollection;
import org.folio.rest.jaxrs.model.ParsedRecord;
import org.folio.rest.jaxrs.model.ParsedRecordsBatchResponse;
import org.folio.rest.jaxrs.model.Record;
import org.folio.rest.jaxrs.model.RecordCollection;
import org.folio.rest.jaxrs.model.RecordMatchingDto;
import org.folio.rest.jaxrs.model.RecordsBatchResponse;
import org.folio.rest.jaxrs.model.RecordsIdentifiersCollection;
import org.folio.rest.jaxrs.model.SourceRecord;
import org.folio.rest.jaxrs.model.SourceRecordCollection;
import org.folio.rest.jaxrs.model.StrippedParsedRecordCollection;
import org.folio.services.caches.ConsortiumConfigurationCache;
import org.folio.services.entities.RecordsModifierOperator;
import org.folio.services.exceptions.DuplicateRecordException;
import org.folio.services.exceptions.RecordOptimisticLockingException;
import org.folio.services.util.AdditionalFieldsUtil;
import org.folio.services.util.TypeConnection;
import org.folio.services.util.parser.ParseFieldsResult;
import org.folio.services.util.parser.ParseLeaderResult;
import org.folio.services.util.parser.SearchExpressionParser;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

@Service
public class RecordServiceImpl implements RecordService {

  public static final String UPDATE_RECORD_DUPLICATE_EXCEPTION =
    "Incoming record could be a duplicate, incoming record generation should not be the same as matched "
    + "record generation and the execution of job should be started after of creating the previous record generation";
  public static final String EXTERNAL_IDS_MISSING_ERROR =
    "MARC_BIB records must contain external instance and hr id's and 001 field into parsed record";
  public static final char SUBFIELD_S = 's';
  public static final char INDICATOR = 'f';

  private static final Logger LOG = LogManager.getLogger();
  private static final String DUPLICATE_CONSTRAINT = "idx_records_matched_id_gen";
  private static final String DUPLICATE_RECORD_MSG = "Incoming file may contain duplicates";
  private static final String MATCHED_ID_NOT_EQUAL_TO_999_FIELD = "Matched id (%s) not equal to 999ff$s (%s) field";
  private static final String RECORD_WITH_GIVEN_MATCHED_ID_NOT_FOUND = "Record with given matched id (%s) not found";
  private static final String NOT_FOUND_MESSAGE = "%s with id '%s' was not found";
  private static final Character DELETED_LEADER_RECORD_STATUS = 'd';
  private static final Character CORRECTED_LEADER_RECORD_STATUS = 'c';
  private static final String TAG_001 = "001";

  private final RecordDao recordDao;
  private final ConsortiumConfigurationCache consortiumConfigurationCache;

  @Autowired
  public RecordServiceImpl(final RecordDao recordDao, ConsortiumConfigurationCache consortiumConfigurationCache) {
    this.recordDao = recordDao;
    this.consortiumConfigurationCache = consortiumConfigurationCache;
  }

  @Override
  public Future<RecordCollection> getRecords(RecordFilter filter, RecordType recordType, RecordSort sort, int offset,
                                             int limit, String tenantId) {
    return recordDao.getRecords(filter, recordType, sort, offset, limit, tenantId);
  }

  @Override
  public Future<Void> streamRecords(RecordFilter filter, RecordType recordType, RecordSort sort, int offset,
                                    int limit, String tenantId, WriteStream<Record> destination) {
    return recordDao.streamRecords(filter, recordType, sort, offset, limit, tenantId, destination);
  }

  @Override
  public Future<Optional<Record>> getRecordById(String id, String tenantId) {
    return recordDao.getRecordById(id, tenantId);
  }

  @Override
  public Future<Record> saveRecord(Record rec, Map<String, String> okapiHeaders) {
    var tenantId = okapiHeaders.get(XOkapiHeaders.TENANT);
    LOG.debug("saveRecord:: Saving record with id: {} for tenant: {}", rec.getId(), tenantId);
    ensureRecordHasId(rec);
    ensureRecordHasSuppressDiscovery(rec);
    if (!isRecordContainsRequiredField(rec)) {
      LOG.error("saveRecord:: Record '{}' has invalid externalIdHolder or missing 001 field into parsed record",
        rec.getId());
      return Future.failedFuture(new BadRequestException(EXTERNAL_IDS_MISSING_ERROR));
    }
    return recordDao.executeInTransaction(queryExecutor -> SnapshotDaoUtil.findById(queryExecutor, rec.getSnapshotId())
        .map(optionalSnapshot -> optionalSnapshot
          .orElseThrow(() -> new NotFoundException(format(SNAPSHOT_NOT_FOUND_TEMPLATE, rec.getSnapshotId()))))
        .compose(snapshot -> {
          if (Objects.isNull(snapshot.getProcessingStartedDate())) {
            return Future.failedFuture(
              new BadRequestException(format(SNAPSHOT_NOT_STARTED_MESSAGE_TEMPLATE, snapshot.getStatus())));
          }
          return Future.succeededFuture();
        })
        .compose(v -> setMatchedIdForRecord(queryExecutor, rec))
        .compose(r -> {
          if (Objects.isNull(r.getGeneration())) {
            return recordDao.calculateGeneration(queryExecutor, r);
          }
          return Future.succeededFuture(r.getGeneration());
        })
        .compose(generation -> {
          if (generation > 0) {
            return recordDao.getRecordByMatchedId(queryExecutor, rec.getMatchedId())
              .compose(optionalMatchedRecord -> optionalMatchedRecord
                .map(matchedRecord -> recordDao.saveUpdatedRecord(queryExecutor,
                  ensureRecordForeignKeys(rec.withGeneration(generation)),
                  matchedRecord.withState(Record.State.OLD), okapiHeaders))
                .orElseGet(
                  () -> recordDao.saveRecord(queryExecutor, ensureRecordForeignKeys(rec.withGeneration(generation)),
                    okapiHeaders)));
          } else {
            return recordDao.saveRecord(queryExecutor, ensureRecordForeignKeys(rec.withGeneration(generation)),
              okapiHeaders);
          }
        }), tenantId)
      .recover(throwable -> {
        LOG.error("saveRecord:: Error saving record with id: '{}'", rec.getId(), throwable);
        return mapGenerationConflictIfNeeded(throwable, rec, tenantId);
      });
  }

  @Override
  public Future<RecordsBatchResponse> saveRecords(RecordCollection recordCollection, Map<String, String> okapiHeaders) {
    if (recordCollection.getRecords().isEmpty()) {
      Promise<RecordsBatchResponse> promise = Promise.promise();
      promise.complete(new RecordsBatchResponse().withTotalRecords(0));
      return promise.future();
    }
    List<Future<Record>> setMatchedIdsFutures = new ArrayList<>();
    recordCollection.getRecords().forEach(rec -> setMatchedIdsFutures.add(setMatchedIdForRecord(rec,
      okapiHeaders.get(XOkapiHeaders.TENANT))));
    return Future.all(setMatchedIdsFutures)
      .compose(ar -> ar.succeeded()
                     ? recordDao.saveRecords(recordCollection, okapiHeaders)
                     : Future.failedFuture(ar.cause()))
      .recover(RecordServiceImpl::mapToDuplicateExceptionIfNeeded);
  }

  @Override
  public Future<RecordsBatchResponse> saveRecordsByExternalIds(List<String> externalIds,
                                                               RecordType recordType,
                                                               RecordsModifierOperator recordsModifier,
                                                               Map<String, String> okapiHeaders,
                                                               int maxSaveRetryCount) {
    if (CollectionUtils.isEmpty(externalIds)) {
      LOG.warn("saveRecordsByExternalIds:: Skipping the records save, no external IDs are provided");
      return Future.succeededFuture(new RecordsBatchResponse().withTotalRecords(0));
    }

    if (recordsModifier == null) {
      LOG.warn(
        "saveRecordsByExternalIds:: Skipping the records save, no operator is provided to modify the existing records");
      return Future.succeededFuture(new RecordsBatchResponse().withTotalRecords(0));
    }

    AtomicInteger retryCount = new AtomicInteger(0);

    return retrySave(externalIds, recordType, recordsModifier, okapiHeaders, retryCount, maxSaveRetryCount);
  }

  @Override
  public Future<Record> updateRecord(Record rec, Map<String, String> okapiHeaders) {
    return recordDao.updateRecord(ensureRecordForeignKeys(rec), okapiHeaders);
  }

  @Override
  public Future<Record> updateRecordGeneration(String matchedId, Record rec, Map<String, String> okapiHeaders) {
    String marcField999s = getFieldFromMarcRecord(rec, TAG_999, INDICATOR, INDICATOR, SUBFIELD_S);
    if (!matchedId.equals(marcField999s)) {
      return Future.failedFuture(
        new BadRequestException(format(MATCHED_ID_NOT_EQUAL_TO_999_FIELD, matchedId, marcField999s)));
    }

    return recordDao.getRecordByMatchedId(matchedId, okapiHeaders.get(XOkapiHeaders.TENANT))
      .map(r -> r.orElseThrow(() -> new NotFoundException(format(RECORD_WITH_GIVEN_MATCHED_ID_NOT_FOUND, matchedId))))
      .compose(existingRecord -> {
        if (isDuplicateWithinSameJob(existingRecord, rec)) {
          LOG.warn("updateRecordGeneration:: Record with matchedId: '{}' was already updated by job '{}' "
                   + "from another incoming record, incoming record id: '{}', existing record id: '{}'",
            matchedId, rec.getSnapshotId(), rec.getId(),
            existingRecord.getId());
          return Future.failedFuture(new BadRequestException(UPDATE_RECORD_DUPLICATE_EXCEPTION));
        }
        rec.setId(UUID.randomUUID().toString());
        return saveRecord(rec, okapiHeaders);
      })
      .recover(throwable -> {
        if (throwable instanceof DuplicateRecordException) {
          return Future.failedFuture(new BadRequestException(UPDATE_RECORD_DUPLICATE_EXCEPTION));
        }
        if (throwable instanceof RecordOptimisticLockingException) {
          return Future.failedFuture(new BadRequestException(throwable.getMessage()));
        }
        return Future.failedFuture(throwable);
      });
  }

  @Override
  public Future<SourceRecordCollection> getSourceRecords(RecordFilter filter, RecordType recordType, RecordSort sort,
                                                         int offset, int limit, String tenantId) {
    return recordDao.getSourceRecords(filter, recordType, sort, offset, limit, tenantId);
  }

  @Override
  public Future<SourceRecordCollection> getSourceRecords(List<String> ids, IdType idType, RecordType recordType,
                                                         Boolean deleted, Boolean includeShared,
                                                         Map<String, String> okapiHeaders) {
    String tenantId = okapiHeaders.get(XOkapiHeaders.TENANT);
    return recordDao.getSourceRecords(ids, idType, recordType, deleted, tenantId)
      .compose(sourceRecordCollection -> {
        if (Boolean.TRUE.equals(includeShared) && !MARC_HOLDING.equals(recordType)) {
          return ensureSharedRecords(sourceRecordCollection, ids, idType, recordType, deleted, tenantId, okapiHeaders);
        }
        return Future.succeededFuture(sourceRecordCollection);
      });
  }

  @Override
  public Future<Void> streamSourceRecords(RecordFilter filter, RecordType recordType, RecordSort sort,
                                          int offset, int limit, String tenantId,
                                          WriteStream<SourceRecord> destination) {
    return recordDao.streamSourceRecords(filter, recordType, sort, offset, limit, tenantId, destination);
  }

  @Override
  public Future<Void> streamMarcRecordIds(RecordSearchParameters searchParameters, String tenantId,
                                          WriteStream<Row> destination) {
    if (searchParameters.getLeaderSearchExpression() == null && searchParameters.getFieldsSearchExpression() == null) {
      return Future.failedFuture(
        new BadRequestException("The 'leaderSearchExpression' and the 'fieldsSearchExpression' are missing"));
    }
    try {
      ParseLeaderResult parseLeaderResult =
        SearchExpressionParser.parseLeaderSearchExpression(searchParameters.getLeaderSearchExpression());
      ParseFieldsResult parseFieldsResult =
        SearchExpressionParser.parseFieldsSearchExpression(searchParameters.getFieldsSearchExpression());
      return recordDao.streamMarcRecordIds(parseLeaderResult, parseFieldsResult, searchParameters, tenantId,
        destination);
    } catch (IllegalArgumentException e) {
      // the search expressions are not valid
      return Future.failedFuture(new BadRequestException(e.getMessage(), e));
    } catch (BadRequestException e) {
      return Future.failedFuture(e);
    } catch (JSQLParserException e) {
      return Future.failedFuture(new RuntimeException("Error parsing expression", e));
    }
  }

  @Override
  public Future<Optional<SourceRecord>> getSourceRecordById(String id, IdType idType, Record.State state,
                                                            String tenantId) {
    return recordDao.getSourceRecordByExternalId(id, idType, state, tenantId);
  }

  @Override
  public Future<RecordsIdentifiersCollection> getMatchedRecordsIdentifiers(RecordMatchingDto recordMatchingDto,
                                                                           String tenantId) {
    CompositeMatchField compositeMatchField = prepareCompositeMatchField(recordMatchingDto);
    TypeConnection typeConnection = getTypeConnection(recordMatchingDto.getRecordType());

    return recordDao.getMatchedRecordsIdentifiers(compositeMatchField, recordMatchingDto.getReturnTotalRecordsCount(),
      typeConnection, true, recordMatchingDto.getOffset(), recordMatchingDto.getLimit(), tenantId);
  }

  @Override
  public Future<ParsedRecord> updateParsedRecord(Record rec, Map<String, String> okapiHeaders) {
    return recordDao.updateParsedRecord(rec, okapiHeaders);
  }

  @Override
  public Future<ParsedRecordsBatchResponse> updateParsedRecords(RecordCollection recordCollection,
                                                                Map<String, String> okapiHeaders) {
    if (recordCollection.getRecords().isEmpty()) {
      Promise<ParsedRecordsBatchResponse> promise = Promise.promise();
      promise.complete(new ParsedRecordsBatchResponse().withTotalRecords(0));
      return promise.future();
    }
    return recordDao.updateParsedRecords(recordCollection, okapiHeaders);
  }

  @Override
  public Future<StrippedParsedRecordCollection> fetchStrippedParsedRecords(FetchParsedRecordsBatchRequest fetchRequest,
                                                                           String tenantId) {
    var ids = fetchRequest.getConditions().getIds();
    var idType = IdType.valueOf(fetchRequest.getConditions().getIdType());
    if (ids.isEmpty()) {
      Promise<StrippedParsedRecordCollection> promise = Promise.promise();
      promise.complete(new StrippedParsedRecordCollection().withTotalRecords(0));
      return promise.future();
    }

    var recordType = toRecordType(fetchRequest.getRecordType().name());
    var includeDeleted = fetchRequest.getIncludeDeleted();
    return recordDao.getStrippedParsedRecords(ids, idType, recordType, includeDeleted, tenantId)
      .onComplete(records -> filterFieldsByDataRange(records, fetchRequest))
      .onFailure(ex -> {
        LOG.warn("fetchParsedRecords:: Failed to fetch parsed records. {}", ex.getMessage());
        throw new BadRequestException(ex.getCause());
      });
  }

  @Override
  public Future<Record> getFormattedRecord(String id, IdType idType, String tenantId) {
    return recordDao.getRecordByExternalId(id, idType, tenantId)
      .map(optionalRecord -> formatMarcRecord(optionalRecord.orElseThrow(() ->
        new NotFoundException(format("Couldn't find record with id type %s and id %s", idType, id)))));
  }

  @Override
  public Future<Boolean> updateSuppressFromDiscoveryForRecord(String id, IdType idType, Boolean suppress,
                                                              String tenantId) {
    return recordDao.updateSuppressFromDiscoveryForRecord(id, idType, suppress, tenantId);
  }

  @Override
  public Future<Boolean> deleteRecordsBySnapshotId(String snapshotId, String tenantId) {
    return recordDao.deleteRecordsBySnapshotId(snapshotId, tenantId);
  }

  @Override
  public Future<Void> deleteRecordsByExternalId(String externalId, Map<String, String> okapiHeaders) {
    return recordDao.deleteRecordsByExternalId(externalId, okapiHeaders).map(b -> null);
  }

  @Override
  public Future<MarcBibCollection> verifyMarcBibRecords(List<String> marcBibIds, String tenantId) {
    if (marcBibIds.size() > Short.MAX_VALUE) {
      throw new BadRequestException("The number of IDs should not exceed 32767");
    }
    return recordDao.verifyMarcBibRecords(marcBibIds, tenantId);
  }

  @Override
  public Future<Void> updateRecordsState(String matchedId, Record.State state, RecordType recordType, String tenantId) {
    return recordDao.updateRecordsState(matchedId, state, recordType, tenantId);
  }

  @Override
  public Future<Void> deleteRecordById(String id, IdType idType, Map<String, String> okapiHeaders) {
    var tenantId = okapiHeaders.get(XOkapiHeaders.TENANT);
    return recordDao.getRecordByExternalId(id, idType, tenantId)
      .map(recordOptional -> recordOptional.orElseThrow(
        () -> new NotFoundException(format(NOT_FOUND_MESSAGE, Record.class.getSimpleName(), id))))
      .map(rec -> {
        update005field(rec);
        rec.withState(Record.State.DELETED);
        rec.setAdditionalInfo(rec.getAdditionalInfo().withSuppressDiscovery(true));
        ParsedRecordDaoUtil.updateLeaderStatus(rec.getParsedRecord(), DELETED_LEADER_RECORD_STATUS);
        return rec;
      })
      .compose(rec -> updateRecord(rec, okapiHeaders)).map(r -> null);
  }

  @Override
  public Future<Void> unDeleteRecordById(String id, IdType idType, Map<String, String> okapiHeaders) {
    var tenantId = okapiHeaders.get(XOkapiHeaders.TENANT);
    return recordDao.getRecordByExternalId(id, idType, tenantId)
      .map(recordOptional -> recordOptional.orElseThrow(
        () -> new NotFoundException(format(NOT_FOUND_MESSAGE, Record.class.getSimpleName(), id))))
      .map(foundRecord -> {
        update005field(foundRecord);
        foundRecord.withState(Record.State.ACTUAL);
        ParsedRecordDaoUtil.updateLeaderStatus(foundRecord.getParsedRecord(), CORRECTED_LEADER_RECORD_STATUS);
        return foundRecord;
      })
      .compose(foundRecord -> updateRecord(foundRecord, okapiHeaders)).map(r -> null);
  }

  private Future<RecordsBatchResponse> retrySave(List<String> externalIds, RecordType recordType,
                                                 RecordsModifierOperator recordsModifier,
                                                 Map<String, String> okapiHeaders,
                                                 AtomicInteger retryCount, int maxRetryCount) {
    return recordDao.saveRecordsByExternalIds(externalIds, recordType, recordsModifier, this::setMatchedIds,
        okapiHeaders)
      .recover(error -> {
        if (error instanceof DuplicateEventException && retryCount.getAndIncrement() < maxRetryCount) {
          LOG.error("saveRecordsByExternalIds:: Retry attempt {} for externalIds: {}", retryCount.get(), externalIds);
          return retrySave(externalIds, recordType, recordsModifier, okapiHeaders, retryCount, maxRetryCount);
        } else {
          return Future.failedFuture(error);
        }
      });
  }

  /**
   * Checks whether the incoming record is a duplicate of a record that the same job has already processed.
   * The current generation of the record having been produced by the same job (snapshot) means the job has
   * already updated this record.
   *
   * @param existingRecord current generation of the record to update
   * @param incomingRecord incoming record carrying the next generation
   * @return true if the incoming record should be rejected as a duplicate
   */
  private static boolean isDuplicateWithinSameJob(Record existingRecord, Record incomingRecord) {
    return Objects.equals(existingRecord.getSnapshotId(), incomingRecord.getSnapshotId())
           && !Objects.equals(existingRecord.getId(), incomingRecord.getId());
  }

  private Future<SourceRecordCollection> ensureSharedRecords(SourceRecordCollection localTenantRecords,
                                                             List<String> ids, IdType idType, RecordType recordType,
                                                             Boolean deleted, String tenantId,
                                                             Map<String, String> okapiHeaders) {
    ConnectionParams connectionParams = ConnectionParams.createSystemUserConnectionParams(okapiHeaders);
    return consortiumConfigurationCache.get(connectionParams)
      .compose(consortiumConfigurationOptional -> {
        if (consortiumConfigurationOptional.isEmpty()) {
          return Future.succeededFuture(localTenantRecords);
        }
        String centralTenantId = consortiumConfigurationOptional.get().getCentralTenantId();
        if (tenantId.equals(centralTenantId)) {
          return Future.succeededFuture(localTenantRecords);
        }
        return recordDao.getSourceRecords(ids, idType, recordType, deleted, centralTenantId)
          .map(centralTenantRecords -> mergeSourceRecordCollections(localTenantRecords, centralTenantRecords));
      });
  }

  private SourceRecordCollection mergeSourceRecordCollections(SourceRecordCollection localTenantRecords,
                                                              SourceRecordCollection centralTenantRecords) {
    Set<String> centralTenantExternalIds = centralTenantRecords.getSourceRecords().stream()
      .map(this::extractExternalId)
      .filter(Objects::nonNull)
      .collect(Collectors.toUnmodifiableSet());

    List<SourceRecord> nonShadowLocalTenantRecords = localTenantRecords.getSourceRecords().stream()
      .filter(sourceRecord -> {
        String externalId = extractExternalId(sourceRecord);
        return externalId != null && !centralTenantExternalIds.contains(externalId);
      })
      .toList();

    List<SourceRecord> combinedRecords = Stream.concat(
      nonShadowLocalTenantRecords.stream(),
      centralTenantRecords.getSourceRecords().stream()
    ).toList();

    return new SourceRecordCollection()
      .withSourceRecords(combinedRecords)
      .withTotalRecords(combinedRecords.size());
  }

  private String extractExternalId(SourceRecord sourceRecord) {
    Record.RecordType recordType = Record.RecordType.valueOf(sourceRecord.getRecordType().name());
    return getExternalId(sourceRecord.getExternalIdsHolder(), recordType);
  }

  /**
   * Sets the matched ids of records one after another with the query executor of the transaction that saves them.
   * A record whose matched id must be looked up is looked up on the connection of that transaction: taking another
   * connection of the pool while the transaction holds one could wait for a connection that never gets free.
   */
  private Future<RecordCollection> setMatchedIds(QueryExecutor txQe, RecordCollection recordCollection) {
    Future<Record> matchedIdsSet = Future.succeededFuture();
    for (var sourceRecord : recordCollection.getRecords()) {
      matchedIdsSet = matchedIdsSet.compose(previous -> setMatchedIdForRecord(txQe, sourceRecord));
    }
    return matchedIdsSet
      .onFailure(e -> LOG.warn("setMatchedIds:: Failed to set record matched id: {}", e.getMessage()))
      .map(recordCollection);
  }

  private Future<Record> setMatchedIdForRecord(Record rec, String tenantId) {
    Optional<Record> fastResult = tryGetMatchedIdFrom999(rec);
    return fastResult.map(Future::succeededFuture)
      .orElseGet(() -> recordDao.executeInTransaction(queryExecutor ->
        setMatchedIdForRecord(queryExecutor, rec), tenantId));
  }

  private Future<Record> setMatchedIdForRecord(QueryExecutor queryExecutor, Record rec) {
    Optional<Record> fastResult = tryGetMatchedIdFrom999(rec);
    if (fastResult.isPresent()) {
      return Future.succeededFuture(fastResult.get());
    }
    Promise<Record> promise = Promise.promise();
    String externalId = RecordDaoUtil.getExternalId(rec.getExternalIdsHolder(), rec.getRecordType());
    IdType idType = getExternalIdType(rec.getRecordType());

    if (externalId != null && idType != null && rec.getState() == Record.State.ACTUAL) {
      setMatchedIdFromExistingSourceRecord(queryExecutor, rec, promise, externalId, idType);
    } else {
      // Set matched id same as record id
      promise.complete(rec.withMatchedId(rec.getId()));
    }

    return promise.future().onSuccess(r -> {
      if (rec.getRecordType() != null && !rec.getRecordType().equals(Record.RecordType.EDIFACT)) {
        addFieldToMarcRecord(r, TAG_999, SUBFIELD_S, r.getMatchedId());
      }
    });
  }

  private static Optional<Record> tryGetMatchedIdFrom999(Record rec) {
    String marcField999s = getFieldFromMarcRecord(rec, TAG_999, INDICATOR, INDICATOR, SUBFIELD_S);
    if (marcField999s != null) {
      // Set matched id from 999$s marc field
      LOG.debug("setMatchedIdForRecord:: Set matchedId: {} from 999$s field for record with id: {}", marcField999s,
        rec.getId());
      return Optional.of(rec.withMatchedId(marcField999s));
    }
    return Optional.empty();
  }

  private void setMatchedIdFromExistingSourceRecord(QueryExecutor queryExecutor, Record rec, Promise<Record> promise,
                                                    String externalId, IdType idType) {
    recordDao.getSourceRecordByExternalId(queryExecutor, externalId, idType, Record.State.ACTUAL)
      .onComplete(ar -> {
        if (ar.succeeded()) {
          Optional<SourceRecord> sourceRecord = ar.result();
          if (sourceRecord.isPresent()) {
            // Set matched id from existing source record
            String sourceRecordId = sourceRecord.get().getRecordId();
            LOG.debug(
              "setMatchedIdFromExistingSourceRecord:: Set matchedId: {} from source record for record with id: {}",
              sourceRecordId, rec.getId());
            promise.complete(rec.withMatchedId(sourceRecordId));
          } else {
            // Set matched id same as record id
            LOG.debug("setMatchedIdFromExistingSourceRecord:: Set matchedId same as record id: {}", rec.getId());
            promise.complete(rec.withMatchedId(rec.getId()));
          }
        } else {
          LOG.warn("setMatchedIdFromExistingSourceRecord:: Error while retrieving source record recordId={}",
            rec.getId());
          promise.fail(ar.cause());
        }
      });
  }

  private static <T> Future<T> mapToDuplicateExceptionIfNeeded(Throwable throwable) {
    if (isGenerationConflict(throwable)) {
      return Future.failedFuture(new DuplicateRecordException(DUPLICATE_RECORD_MSG));
    }
    return Future.failedFuture(throwable);
  }

  /**
   * Maps violation of the matched_id + generation unique constraint to a meaningful exception.
   * If the current generation of the record was produced by the same snapshot (job), the incoming file contains
   * duplicates. Otherwise, the record was modified concurrently by another process (e.g. quickMARC or another job)
   * after it had been matched, which is reported as an optimistic locking error.
   */
  private <T> Future<T> mapGenerationConflictIfNeeded(Throwable throwable, Record rec, String tenantId) {
    if (!isGenerationConflict(throwable) || rec.getMatchedId() == null) {
      return mapToDuplicateExceptionIfNeeded(throwable);
    }
    return recordDao.getRecordByMatchedId(rec.getMatchedId(), tenantId)
      .transform(ar -> {
        if (ar.succeeded() && ar.result().isPresent()
            && !Objects.equals(ar.result().get().getSnapshotId(), rec.getSnapshotId())) {
          var exception = new RecordOptimisticLockingException(rec.getMatchedId(), ar.result().get().getSnapshotId(),
            rec.getSnapshotId(), rec.getGeneration());
          LOG.warn("mapGenerationConflictIfNeeded:: {}", exception.getMessage());
          return Future.failedFuture(exception);
        }
        return Future.failedFuture(new DuplicateRecordException(DUPLICATE_RECORD_MSG));
      });
  }

  private static boolean isGenerationConflict(Throwable throwable) {
    return throwable instanceof PgException pgException && DUPLICATE_CONSTRAINT.equals(pgException.getConstraint());
  }

  private Record formatMarcRecord(Record rec) {
    try {
      RecordType recordType = toRecordType(rec.getRecordType().name());
      recordType.formatRecord(rec);
    } catch (Exception e) {
      LOG.warn("formatMarcRecord:: Couldn't format {} record", rec.getRecordType(), e);
    }
    return rec;
  }

  private void filterFieldsByDataRange(AsyncResult<StrippedParsedRecordCollection> recordCollectionAsyncResult,
                                       FetchParsedRecordsBatchRequest fetchRequest) {
    var data = fetchRequest.getData();
    if (data != null && !data.isEmpty()) {
      recordCollectionAsyncResult.result().getRecords().stream()
        .filter(recordToFilter -> nonNull(recordToFilter.getParsedRecord()))
        .forEach(recordToFilter -> {
          JsonObject parsedContent = JsonObject.mapFrom(recordToFilter.getParsedRecord().getContent());
          JsonArray fields = parsedContent.getJsonArray("fields");

          var filteredFields = fields.stream().parallel()
            .map(JsonObject.class::cast)
            .filter(field -> checkFieldRange(field, data))
            .map(JsonObject::getMap)
            .toList();

          parsedContent.put("fields", filteredFields);
          recordToFilter.getParsedRecord().setContent(parsedContent.getMap());
        });
    }
  }

  private boolean checkFieldRange(JsonObject fields, List<FieldRange> data) {
    var field = fields.fieldNames().iterator().next();
    int intField = Integer.parseInt(field);

    for (var range : data) {
      if (intField >= Integer.parseInt(range.getFrom())
          && intField <= Integer.parseInt(range.getTo())) {
        return true;
      }
    }
    return false;
  }

  private CompositeMatchField prepareCompositeMatchField(RecordMatchingDto recordMatchingDto) {
    List<MatchField> matchFields = recordMatchingDto.getFilters().stream()
      .map(this::prepareMatchField)
      .toList();

    return new CompositeMatchField(matchFields, recordMatchingDto.getLogicalOperator());
  }

  private MatchField prepareMatchField(Filter filter) {
    String ind1 = filter.getIndicator1() != null ? filter.getIndicator1() : StringUtils.EMPTY;
    String ind2 = filter.getIndicator2() != null ? filter.getIndicator2() : StringUtils.EMPTY;
    String subfield = filter.getSubfield() != null ? filter.getSubfield() : StringUtils.EMPTY;
    MatchField.QualifierMatch qualifier = null;
    if (filter.getQualifier() != null && StringUtils.isNotEmpty(filter.getQualifierValue())) {
      qualifier = new MatchField.QualifierMatch(filter.getQualifier(), filter.getQualifierValue());
    }

    return new MatchField(filter.getField(), ind1, ind2, subfield, ListValue.of(filter.getValues()), qualifier,
      filter.getComparisonPartType());
  }

  private TypeConnection getTypeConnection(RecordMatchingDto.RecordType recordType) {
    return switch (recordType) {
      case MARC_BIB -> TypeConnection.MARC_BIB;
      case MARC_HOLDING -> TypeConnection.MARC_HOLDINGS;
      case MARC_AUTHORITY -> TypeConnection.MARC_AUTHORITY;
    };
  }

  private static void update005field(Record targetRecord) {
    if (targetRecord.getParsedRecord() != null && targetRecord.getParsedRecord().getContent() != null) {
      AdditionalFieldsUtil.updateLatestTransactionDate(targetRecord);
      var sourceContent = targetRecord.getParsedRecord().getContent().toString();
      var targetContent = targetRecord.getParsedRecord().getContent().toString();
      var content = reorderMarcRecordFields(sourceContent, targetContent);
      targetRecord.getParsedRecord().setContent(content);
    }
  }

  private boolean isRecordContainsRequiredField(Record marcRecord) {
    if (marcRecord.getRecordType() == Record.RecordType.MARC_BIB) {
      var idsHolder = marcRecord.getExternalIdsHolder();
      if (Objects.isNull(idsHolder) || StringUtils.isEmpty(getValueFromControlledField(marcRecord, TAG_001))) {
        return false;
      }
      return StringUtils.isNotEmpty(idsHolder.getInstanceId()) && StringUtils.isNotEmpty(idsHolder.getInstanceHrid());
    }
    return true;
  }
}
