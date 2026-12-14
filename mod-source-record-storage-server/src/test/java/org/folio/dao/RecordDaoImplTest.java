package org.folio.dao;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.folio.dao.RecordDaoImpl.INDEXERS_DELETION_LOCK_NAMESPACE_ID;
import static org.folio.rest.jaxrs.model.Record.State.ACTUAL;
import static org.folio.rest.jaxrs.model.Record.State.DELETED;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.vertx.core.Future;
import io.vertx.junit5.VertxTestContext;
import io.vertx.pgclient.PgException;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.SqlConnection;
import java.io.IOException;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiFunction;
import java.util.function.Function;
import org.folio.TestMocks;
import org.folio.TestUtil;
import org.folio.dao.util.AdvisoryLockUtil;
import org.folio.dao.util.IdType;
import org.folio.dao.util.MatchField;
import org.folio.dao.util.RecordType;
import org.folio.dao.util.SnapshotDaoUtil;
import org.folio.dao.util.executor.PgPoolQueryExecutor;
import org.folio.dao.util.executor.QueryExecutor;
import org.folio.okapi.common.XOkapiHeaders;
import org.folio.processing.value.MissingValue;
import org.folio.processing.value.StringValue;
import org.folio.rest.jaxrs.model.ExternalIdsHolder;
import org.folio.rest.jaxrs.model.ParsedRecord;
import org.folio.rest.jaxrs.model.RawRecord;
import org.folio.rest.jaxrs.model.Record;
import org.folio.rest.jaxrs.model.RecordCollection;
import org.folio.rest.jaxrs.model.RecordsBatchResponse;
import org.folio.rest.jaxrs.model.Snapshot;
import org.folio.services.AbstractLBServiceTest;
import org.folio.services.domainevent.RecordDomainEventPublisher;
import org.folio.services.entities.RecordsModifierOperator;
import org.folio.services.util.TypeConnection;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.AdditionalAnswers;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
public class RecordDaoImplTest extends AbstractLBServiceTest {

  private static final BiFunction<QueryExecutor, RecordCollection, Future<RecordCollection>> NO_PROCESSING =
    (txQE, records) -> Future.succeededFuture(records);

  @Mock
  private RecordDomainEventPublisher recordDomainEventPublisher;
  private RecordDao recordDao;
  private Record marcRecord;
  private Record deletedRecord;
  private String deletedRecordId;
  private Map<String, String> okapiHeaders;
  private RawRecord rawRecord;
  private ParsedRecord parsedRecord;

  @BeforeEach
  void setUp(VertxTestContext testContext) throws IOException {
    recordDao = new RecordDaoImpl(postgresClientFactory, recordDomainEventPublisher);
    rawRecord = new RawRecord()
      .withContent(new ObjectMapper().readValue(TestUtil.readFileFromPath(RAW_MARC_RECORD_CONTENT_SAMPLE_PATH), String.class));
    parsedRecord = new ParsedRecord()
      .withContent(TestUtil.readFileFromPath(PARSED_MARC_RECORD_CONTENT_SAMPLE_PATH));

    Snapshot snapshot = TestMocks.getSnapshot(0);
    String recordId = UUID.randomUUID().toString();
    deletedRecordId = UUID.randomUUID().toString();

    this.marcRecord = new Record()
      .withId(recordId)
      .withState(ACTUAL)
      .withMatchedId(recordId)
      .withSnapshotId(snapshot.getJobExecutionId())
      .withGeneration(0)
      .withRecordType(Record.RecordType.MARC_BIB)
      .withRawRecord(rawRecord.withId(recordId))
      .withParsedRecord(parsedRecord.withId(recordId))
      .withExternalIdsHolder(new ExternalIdsHolder()
        .withInstanceId(UUID.randomUUID().toString()));


    this.deletedRecord = new Record()
      .withId(deletedRecordId)
      .withState(DELETED)
      .withMatchedId(deletedRecordId)
      .withSnapshotId(snapshot.getJobExecutionId())
      .withGeneration(0)
      .withRecordType(Record.RecordType.MARC_BIB)
      .withRawRecord(rawRecord.withId(recordId))
      .withParsedRecord(parsedRecord.withId(recordId))
      .withExternalIdsHolder(new ExternalIdsHolder()
        .withInstanceId(UUID.randomUUID().toString()));

    okapiHeaders = Map.of(XOkapiHeaders.TENANT, TENANT_ID);
    SnapshotDaoUtil.save(postgresClientFactory.getQueryExecutor(TENANT_ID), snapshot)
      .compose(savedSnapshot -> recordDao.saveRecord(marcRecord, okapiHeaders))
      .compose(savedSnapshot -> recordDao.saveRecord(deletedRecord, okapiHeaders))
      .onComplete(testContext.succeedingThenComplete());
  }

  @AfterEach
  void cleanUp(VertxTestContext testContext) {
    SnapshotDaoUtil.deleteAll(postgresClientFactory.getQueryExecutor(TENANT_ID))
      .onComplete(testContext.succeedingThenComplete());
  }
  @DisplayName("should report each updated parsed record once when the update transaction is retried")
  @Test
  void shouldReportEachUpdatedParsedRecordOnce_whenUpdateTransactionIsRetried(VertxTestContext testContext) {
    // arrange
    var realPool = postgresClientFactory.getCachedPool(TENANT_ID);
    var conflictOncePool = mock(Pool.class, AdditionalAnswers.delegatesTo(realPool));
    var conflicted = new AtomicBoolean();
    doAnswer(invocation -> {
      Function<SqlConnection, Future<Object>> transaction = invocation.getArgument(0);
      Future<Object> attempt = realPool.withTransaction(transaction);
      // the first attempt updates the records, then fails as a serialization failure, which is retried
      return conflicted.getAndSet(true) ? attempt : attempt.compose(result -> Future.failedFuture(
        new PgException("could not serialize access", "ERROR", "40001", null)));
    }).when(conflictOncePool).withTransaction(any());
    var factory = mock(PostgresClientFactory.class);
    doReturn(new PgPoolQueryExecutor(conflictOncePool, 1, 1)).when(factory).getQueryExecutor(TENANT_ID);
    var dao = new RecordDaoImpl(factory, recordDomainEventPublisher);
    var recordCollection = new RecordCollection().withRecords(List.of(marcRecord)).withTotalRecords(1);

    // act
    var result = dao.updateParsedRecords(recordCollection, okapiHeaders);

    // assert
    result.onComplete(testContext.succeeding(response -> testContext.verify(() -> {
      assertThat(conflicted).isTrue();
      assertThat(response.getParsedRecords()).hasSize(1);
      assertThat(response.getTotalRecords()).isEqualTo(1);
      verify(recordDomainEventPublisher, times(1)).publishRecordUpdated(any(), any(), any());
      testContext.completeNow();
    })));
  }


  @Test
  void shouldReturnMultipleRecordsOnGetMatchedRecordsIfMatchedRecordIdsNotSpecified(VertxTestContext testContext) {
    MatchField matchField = new MatchField("100", "1", "", "a", StringValue.of("Mozart, Wolfgang Amadeus,"));

    Snapshot copyRecordSnapshot = TestMocks.getSnapshot(1);
    String copyRecordId = UUID.randomUUID().toString();
    Record copyRecord = new Record()
      .withId(copyRecordId)
      .withState(ACTUAL)
      .withMatchedId(copyRecordId)
      .withSnapshotId(copyRecordSnapshot.getJobExecutionId())
      .withGeneration(0)
      .withRecordType(Record.RecordType.MARC_BIB)
      .withRawRecord(rawRecord.withId(copyRecordId))
      .withParsedRecord(parsedRecord.withId(copyRecordId))
      .withExternalIdsHolder(new ExternalIdsHolder()
        .withInstanceId(UUID.randomUUID().toString()));

    Future<List<Record>> future = SnapshotDaoUtil.save(postgresClientFactory.getQueryExecutor(TENANT_ID), copyRecordSnapshot)
      .compose(savedSnapshot -> recordDao.saveRecord(copyRecord, okapiHeaders))
      .compose(v -> recordDao.getMatchedRecords(
        List.of(matchField), null, TypeConnection.MARC_BIB, true, 0, 10, TENANT_ID));

    future.onComplete(testContext.succeeding(result -> testContext.verify(() -> {
      assertEquals(2, result.size());
      List<String> ids = result.stream().map(Record::getId).toList();
      assertTrue(ids.contains(copyRecord.getId()));
      assertTrue(ids.contains(marcRecord.getId()));
      recordDao.deleteRecordsBySnapshotId(copyRecordSnapshot.getJobExecutionId(), TENANT_ID)
        .onComplete(v -> testContext.completeNow());
    })));
  }

  @Test
  void shouldReturnSingleRecordsOnGetMatchedRecordsIfMatchedRecordIdsSpecified(VertxTestContext testContext) {
    MatchField matchField = new MatchField("100", "1", "", "a", StringValue.of("Mozart, Wolfgang Amadeus,"));

    Snapshot copyRecordSnapshot = TestMocks.getSnapshot(1);
    String copyRecordId = UUID.randomUUID().toString();
    Record copyRecord = new Record()
      .withId(copyRecordId)
      .withState(ACTUAL)
      .withMatchedId(copyRecordId)
      .withSnapshotId(copyRecordSnapshot.getJobExecutionId())
      .withGeneration(0)
      .withRecordType(Record.RecordType.MARC_BIB)
      .withRawRecord(rawRecord.withId(copyRecordId))
      .withParsedRecord(parsedRecord.withId(copyRecordId))
      .withExternalIdsHolder(new ExternalIdsHolder()
        .withInstanceId(UUID.randomUUID().toString()));

    Future<List<Record>> future = SnapshotDaoUtil.save(postgresClientFactory.getQueryExecutor(TENANT_ID), copyRecordSnapshot)
      .compose(savedSnapshot -> recordDao.saveRecord(copyRecord, okapiHeaders))
      .compose(v -> recordDao.getMatchedRecords(List.of(matchField), List.of(marcRecord.getId(), UUID.randomUUID().toString(), UUID.randomUUID().toString()), TypeConnection.MARC_BIB, true, 0, 10, TENANT_ID));

    future.onComplete(testContext.succeeding(result -> testContext.verify(() -> {
      assertEquals(1, result.size());
      assertEquals(marcRecord.getId(), result.getFirst().getId());
      recordDao.deleteRecordsBySnapshotId(copyRecordSnapshot.getJobExecutionId(), TENANT_ID)
        .onComplete(v -> testContext.completeNow());
    })));
  }

  @Test
  void shouldReturnRecordOnGetMatchedRecordsByMultipleFieldsOnDifferentTags(VertxTestContext testContext) {
    var field100 = new MatchField("100", "1", "", "a", StringValue.of("Mozart, Wolfgang Amadeus,"));
    var field035 = new MatchField("035", "", "", "a", StringValue.of("ocn393893"));

    Future<List<Record>> future =
      recordDao.getMatchedRecords(List.of(field100, field035), null, TypeConnection.MARC_BIB, true, 0, 10, TENANT_ID);

    future.onComplete(testContext.succeeding(result -> {
      assertEquals(1, result.size());
      assertEquals(marcRecord.getId(), result.getFirst().getId());
      testContext.completeNow();
    }));
  }

  @Test
  void shouldReturnEmptyListOnGetMatchedRecordsIfOneOfMultipleFieldsDoesNotMatch(VertxTestContext testContext) {
    var field100 = new MatchField("100", "1", "", "a", StringValue.of("Mozart, Wolfgang Amadeus,"));
    var field035 = new MatchField("035", "", "", "a", StringValue.of("not-existing-value"));

    Future<List<Record>> future =
      recordDao.getMatchedRecords(List.of(field100, field035), null, TypeConnection.MARC_BIB, true, 0, 10, TENANT_ID);

    future.onComplete(testContext.succeeding(result -> {
      assertTrue(result.isEmpty());
      testContext.completeNow();
    }));
  }

  @Test
  void shouldMatchMultipleFieldsOnTheSameTagAgainstDifferentFieldInstances(VertxTestContext testContext) {
    // the record has two 035 fields: "(OCoLC)63611770" and "ocn393893", each criterion must be satisfied by its own row
    var first035 = new MatchField("035", "", "", "a", StringValue.of("(OCoLC)63611770"));
    var second035 = new MatchField("035", "", "", "a", StringValue.of("ocn393893"));

    Future<List<Record>> future =
      recordDao.getMatchedRecords(List.of(first035, second035), null, TypeConnection.MARC_BIB, true, 0, 10, TENANT_ID);

    future.onComplete(testContext.succeeding(result -> {
      assertEquals(1, result.size());
      assertEquals(marcRecord.getId(), result.getFirst().getId());
      testContext.completeNow();
    }));
  }

  @Test
  void shouldCombineDefaultColumnFieldWithIndexerField(VertxTestContext testContext) {
    var matchedIdField = new MatchField("999", "f", "f", "s", StringValue.of(marcRecord.getId()));
    var field100 = new MatchField("100", "1", "", "a", StringValue.of("Mozart, Wolfgang Amadeus,"));
    var wrongIdField = new MatchField("999", "f", "f", "s", StringValue.of(UUID.randomUUID().toString()));

    recordDao.getMatchedRecords(List.of(field100, matchedIdField), null, TypeConnection.MARC_BIB, true, 0, 10, TENANT_ID)
      .compose(result -> {
        assertEquals(1, result.size());
        assertEquals(marcRecord.getId(), result.getFirst().getId());
        return recordDao.getMatchedRecords(List.of(field100, wrongIdField), null, TypeConnection.MARC_BIB, true, 0, 10, TENANT_ID);
      })
      .onComplete(testContext.succeeding(result -> {
        assertTrue(result.isEmpty());
        testContext.completeNow();
      }));
  }

  @Test
  void shouldReturnEmptyListOnGetMatchedRecordsByMultipleFieldsIfOneValueIsMissing(VertxTestContext testContext) {
    var field100 = new MatchField("100", "1", "", "a", StringValue.of("Mozart, Wolfgang Amadeus,"));
    var missing = new MatchField("035", "", "", "a", MissingValue.getInstance());

    recordDao.getMatchedRecords(List.of(field100, missing), null, TypeConnection.MARC_BIB, true, 0, 10, TENANT_ID)
      .onComplete(testContext.succeeding(result -> {
        assertTrue(result.isEmpty());
        testContext.completeNow();
      }));
  }

  @Test
  void shouldReturnDeletedRecord(VertxTestContext testContext) {
    Future<Optional<Record>> future = recordDao.getRecordByExternalId(deletedRecordId, IdType.RECORD, TENANT_ID);

    future.onComplete(testContext.succeeding(result -> testContext.verify(() -> {
      assertTrue(result.isPresent());
      assertEquals(deletedRecord.getId(), result.get().getId());
      testContext.completeNow();
    })));
  }

  @Test
  void shouldReturnEmptyListIfValueFieldIsEmpty(VertxTestContext testContext) {
    var matchField = new MatchField("010", "1", "", "a", MissingValue.getInstance());

    var future = recordDao.getMatchedRecords(
      List.of(matchField), null, TypeConnection.MARC_BIB, true, 0, 10, TENANT_ID);

    future.onComplete(testContext.succeeding(result -> testContext.verify(() -> {
      assertEquals(0, result.size());
      testContext.completeNow();
    })));
  }

  @Test
  void shouldReturnFalseWhenPreviousIndexersDeletionIsInProgress(VertxTestContext testContext) {
    Future<Boolean> future = postgresClientFactory.getQueryExecutor(TENANT_ID)
    // gets lock on DB in same way as deleteMarcIndexersOldVersions() method to model indexers deletion being in progress
      .transaction(queryExecutor -> AdvisoryLockUtil.acquireLock(queryExecutor, INDEXERS_DELETION_LOCK_NAMESPACE_ID, TENANT_ID.hashCode())
        .compose(v -> recordDao.deleteMarcIndexersOldVersions(TENANT_ID, 2)));

    future.onComplete(testContext.succeeding(result -> testContext.verify(() -> {
      assertFalse(result);
      testContext.completeNow();
    })));
  }


  @Test
  void shouldPublishRecordUpdatedWithPreModificationSnapshotWhenSavingByExternalIds(VertxTestContext testContext) {
    // Build a self-contained fixture on a COMMITTED snapshot so that persistDatabaseRecords()
    // will mark the previous version as OLD (its lookup filters by committed snapshots only)
    // and the re-fetch inside the DAO returns strictly the freshly saved version.
    Snapshot committedSnapshot = new Snapshot()
      .withJobExecutionId(UUID.randomUUID().toString())
      .withProcessingStartedDate(new Date())
      .withStatus(Snapshot.Status.COMMITTED);
    String seedRecordId = UUID.randomUUID().toString();
    String seedExternalId = UUID.randomUUID().toString();
    String originalContent = TestUtil.readFileFromPath(PARSED_MARC_RECORD_CONTENT_SAMPLE_PATH);
    // Replace a controlled field value inside the MARC JSON so that the content stays
    // structurally valid and its validation does not fall back to an ErrorRecord.
    String originalMarker = "20141107001016.0";
    String modifiedMarker = "20990101000000.0";
    assertTrue(originalContent.contains(originalMarker));
    String modifiedContent = originalContent.replace(originalMarker, modifiedMarker);
    Record seedRecord = new Record()
      .withId(seedRecordId)
      .withState(ACTUAL)
      .withMatchedId(seedRecordId)
      .withSnapshotId(committedSnapshot.getJobExecutionId())
      .withGeneration(0)
      .withRecordType(Record.RecordType.MARC_BIB)
      .withRawRecord(new RawRecord().withId(seedRecordId).withContent(rawRecord.getContent()))
      .withParsedRecord(new ParsedRecord().withId(seedRecordId).withContent(originalContent))
      .withExternalIdsHolder(new ExternalIdsHolder().withInstanceId(seedExternalId));

    Snapshot updateSnapshot = new Snapshot()
      .withJobExecutionId(UUID.randomUUID().toString())
      .withProcessingStartedDate(new Date())
      .withStatus(Snapshot.Status.COMMITTED);
    RecordsModifierOperator modifier = collection -> {
      collection.getRecords().forEach(r -> {
        String newRecordId = UUID.randomUUID().toString();
        r.setId(newRecordId);
        r.setSnapshotId(updateSnapshot.getJobExecutionId());
        r.getRawRecord().setId(newRecordId);
        r.getParsedRecord().setId(newRecordId);
        r.getParsedRecord().setContent(modifiedContent);
      });
      return collection;
    };

    Future<RecordsBatchResponse> future = SnapshotDaoUtil
      .save(postgresClientFactory.getQueryExecutor(TENANT_ID), committedSnapshot)
      .compose(v -> recordDao.saveRecord(seedRecord, okapiHeaders))
      .compose(v -> {
        // Fixture setUp and the seed record create three records via saveRecord() which trigger
        // publishRecordCreated(); reset the counters so the verifications below only observe
        // the interactions caused by the method under test.
        clearInvocations(recordDomainEventPublisher);
        return SnapshotDaoUtil.save(postgresClientFactory.getQueryExecutor(TENANT_ID), updateSnapshot);
      })
      .compose(v -> recordDao.saveRecordsByExternalIds(List.of(seedExternalId), RecordType.MARC_BIB, modifier, NO_PROCESSING, okapiHeaders));

    future.onComplete(testContext.succeeding(result -> testContext.verify(() -> {
      assertEquals(1, result.getTotalRecords());

      ArgumentCaptor<Record> oldCaptor = ArgumentCaptor.forClass(Record.class);
      ArgumentCaptor<Record> newCaptor = ArgumentCaptor.forClass(Record.class);
      verify(recordDomainEventPublisher, times(1))
        .publishRecordUpdated(oldCaptor.capture(), newCaptor.capture(), eq(okapiHeaders));
      verify(recordDomainEventPublisher, never()).publishRecordCreated(any(), any());

      Record capturedOld = oldCaptor.getValue();
      Record capturedNew = newCaptor.getValue();
      // Deep-clone contract: the "old" record must carry the pre-modification content
      // even though the modifier has already mutated the shared record instance in-place.
      String oldContent = capturedOld.getParsedRecord().getContent().toString();
      String newContent = capturedNew.getParsedRecord().getContent().toString();
      assertTrue(oldContent.contains(originalMarker));
      assertFalse(oldContent.contains(modifiedMarker));
      assertTrue(newContent.contains(modifiedMarker));
      assertFalse(newContent.contains(originalMarker));
      assertEquals(seedRecordId, capturedOld.getId());
      assertNotEquals(capturedOld.getId(), capturedNew.getId());
      assertEquals(seedRecord.getMatchedId(), capturedOld.getMatchedId());
      assertEquals(seedRecord.getMatchedId(), capturedNew.getMatchedId());
      testContext.completeNow();
    })));
  }

  @Test
  void shouldReturnEmptyResponseAndNotPublishEventsWhenNoRecordsFoundByExternalIds(VertxTestContext testContext) {
    clearInvocations(recordDomainEventPublisher);
    String unknownExternalId = UUID.randomUUID().toString();
    RecordsModifierOperator modifier = collection -> collection;

    vertx.runOnContext(v -> {
      Future<RecordsBatchResponse> future = recordDao.saveRecordsByExternalIds(
        List.of(unknownExternalId), RecordType.MARC_BIB, modifier, NO_PROCESSING, okapiHeaders);

      future.onComplete(testContext.succeeding(result -> testContext.verify(() -> {
        assertEquals(0, result.getTotalRecords());
        verify(recordDomainEventPublisher, never()).publishRecordUpdated(any(), any(), any());
        verify(recordDomainEventPublisher, never()).publishRecordCreated(any(), any());
        testContext.completeNow();
      })));
    });
  }

  @Test
  void shouldSkipDeletedRecordsWhenSavingByExternalIds(VertxTestContext testContext) {
    clearInvocations(recordDomainEventPublisher);
    RecordsModifierOperator modifier = collection -> collection;

    String deletedExternalId = deletedRecord.getExternalIdsHolder().getInstanceId();
    vertx.runOnContext(v -> {
      Future<RecordsBatchResponse> future = recordDao.saveRecordsByExternalIds(
        List.of(deletedExternalId), RecordType.MARC_BIB, modifier, NO_PROCESSING, okapiHeaders);

      future.onComplete(testContext.succeeding(result -> testContext.verify(() -> {
        assertEquals(0, result.getTotalRecords());
        verify(recordDomainEventPublisher, never()).publishRecordUpdated(any(), any(), any());
        verify(recordDomainEventPublisher, never()).publishRecordCreated(any(), any());
        testContext.completeNow();
      })));
    });
  }
}
