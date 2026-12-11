package org.folio.rest.impl;

import static java.lang.String.format;
import static java.util.Collections.emptyList;
import static java.util.Objects.nonNull;
import static org.folio.dao.util.SnapshotDaoUtil.SNAPSHOT_NOT_FOUND_TEMPLATE;
import static org.folio.dao.util.SnapshotDaoUtil.SNAPSHOT_NOT_STARTED_MESSAGE_TEMPLATE;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.everyItem;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;
import static org.junit.jupiter.api.Assertions.assertEquals;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.restassured.RestAssured;
import io.restassured.response.Response;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import io.vertx.junit5.VertxTestContext;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import org.folio.HttpStatus;
import org.folio.TestMocks;
import org.folio.TestUtil;
import org.folio.dao.util.IdType;
import org.folio.dao.util.SnapshotDaoUtil;
import org.folio.rest.jaxrs.model.AdditionalInfo;
import org.folio.rest.jaxrs.model.Conditions;
import org.folio.rest.jaxrs.model.ErrorRecord;
import org.folio.rest.jaxrs.model.ExternalIdsHolder;
import org.folio.rest.jaxrs.model.FetchParsedRecordsBatchRequest;
import org.folio.rest.jaxrs.model.ParsedRecord;
import org.folio.rest.jaxrs.model.ParsedRecordsBatchResponse;
import org.folio.rest.jaxrs.model.RawRecord;
import org.folio.rest.jaxrs.model.Record;
import org.folio.rest.jaxrs.model.Record.RecordType;
import org.folio.rest.jaxrs.model.RecordCollection;
import org.folio.rest.jaxrs.model.RecordsBatchResponse;
import org.folio.rest.jaxrs.model.Snapshot;
import org.hamcrest.Matcher;
import org.hamcrest.Matchers;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

public class SourceStorageBatchApiTest extends AbstractRestVerticleTest {

  private static final String SOURCE_STORAGE_BATCH_RECORDS_PATH = "/source-storage/batch/records";
  private static final String SOURCE_STORAGE_BATCH_VERIFIED_RECORDS = "/source-storage/batch/verified-records";
  private static final String SOURCE_STORAGE_BATCH_PARSED_RECORDS_PATH = "/source-storage/batch/parsed-records";
  private static final String SOURCE_STORAGE_BATCH_FETCH_PARSED_RECORDS_PATH = "/source-storage/batch/parsed-records/fetch";

  private static final String INVALID_POST_REQUEST = "{\"records\":[{\"id\":\"96fbcc07-d67e-47bd-900d-90ae261edb73\",\"snapshotId\":\"7f939c0b-618c-4eab-8276-a14e0bfe5728\",\"matchedId\":\"96fbcc07-d67e-47bd-900d-90ae261edb73\",\"generation\":0,\"recordType\":\"MARC_BIB\",\"rawRecord\":{\"id\":\"96fbcc07-d67e-47bd-900d-90ae261edb73\",\"content\":\"01104cam \"},\"parsedRecord\":{\"id\":\"96fbcc07-d67e-47bd-900d-90ae261edb73\",\"content\":{\"leader\":\"00000cam a2200277   4500\",\"fields\":[{\"001\":\"in00000000007\"},{\"005\":\"20120817205822.0\"},{\"008\":\"690410s1965    dcu          f000 0 eng  \"},{\"010\":{\"subfields\":[{\"a\":\"65062892\"}],\"ind1\":\" \",\"ind2\":\" \"}},{\"600\":{\"subfields\":[{\"a\":\"Ross, Arthur M.\"},{\"q\":\"(Arthur Max),\"},{\"d\":\"1916-1970.\"},{\"0\":\"http://id.loc.gov/authorities/names/n50047449\"}],\"ind1\":\"1\",\"ind2\":\"0\"}}],\"999\":{\"ind1\":\"f\",\"ind2\":\"f\",\"subfields\":[{\"s\":\"96fbcc07-d67e-47bd-900d-90ae261edb73\",\"i\":\"5b38b5e6-dfa3-4f51-8b7f-858421310aa7\"}]}}},\"deleted\":false,\"order\":0,\"externalIdsHolder\":{\"instanceId\":\"5b38b5e6-dfa3-4f51-8b7f-858421310aa7\"},\"additionalInfo\":{\"suppressDiscovery\":false},\"state\":\"ACTUAL\",\"leaderRecordStatus\":\"c\"}],\"totalRecords\":1}";
  private static final String FIRST_UUID = UUID.randomUUID().toString();
  private static final String SECOND_UUID = UUID.randomUUID().toString();
  private static final String THIRD_UUID = UUID.randomUUID().toString();
  private static final String FOURTH_UUID = UUID.randomUUID().toString();
  private static final String VALID_HRID = "12345";
  private static final String MARC_RECORD_HRID = "393893";
  private static final String HRID = "hrid00020";

  private static RawRecord rawRecord;
  private static ParsedRecord marcRecord;
  private static ParsedRecord marcRecordWithHrId;

  static {
    try {
      rawRecord = new RawRecord()
        .withContent(new ObjectMapper().readValue(TestUtil.readFileFromPath(RAW_MARC_RECORD_CONTENT_SAMPLE_PATH), String.class));
      marcRecord = new ParsedRecord()
        .withContent(TestUtil.readFileFromPath(PARSED_MARC_RECORD_CONTENT_SAMPLE_PATH));
      marcRecordWithHrId = new ParsedRecord()
        .withContent(new JsonObject().put("fields", new JsonArray().add(new JsonObject().put("001", HRID))).encode());
    } catch (IOException e) {
      Assertions.fail(e);
    }
  }

  private static Snapshot snapshot_1 = new Snapshot()
    .withJobExecutionId(UUID.randomUUID().toString())
    .withStatus(Snapshot.Status.PARSING_IN_PROGRESS);
  private static Snapshot snapshot_2 = new Snapshot()
    .withJobExecutionId(UUID.randomUUID().toString())
    .withStatus(Snapshot.Status.PARSING_IN_PROGRESS);
  private static Snapshot snapshot_3 = new Snapshot()
    .withJobExecutionId(UUID.randomUUID().toString())
    .withStatus(Snapshot.Status.PARSING_IN_PROGRESS);

  private static ErrorRecord errorRecord = new ErrorRecord()
    .withDescription("Oops... something happened")
    .withContent("Duis aute irure dolor in reprehenderit in voluptate velit esse cillum dolore eu fugiat nulla pariatur.");

  private static Record sourceRecord1 = new Record()
    .withId(FIRST_UUID)
    .withSnapshotId(snapshot_1.getJobExecutionId())
    .withRecordType(Record.RecordType.MARC_BIB)
    .withRawRecord(rawRecord)
    .withParsedRecord(marcRecordWithHrId)
    .withMatchedId(FIRST_UUID)
    .withOrder(0)
    .withState(Record.State.ACTUAL)
    .withExternalIdsHolder(new ExternalIdsHolder()
      .withInstanceId(UUID.randomUUID().toString())
      .withInstanceHrid(HRID));
  private static Record sourceRecord2 = new Record()
    .withId(SECOND_UUID)
    .withSnapshotId(snapshot_2.getJobExecutionId())
    .withRecordType(Record.RecordType.MARC_BIB)
    .withRawRecord(rawRecord)
    .withParsedRecord(marcRecord)
    .withMatchedId(SECOND_UUID)
    .withOrder(11)
    .withState(Record.State.ACTUAL)
    .withExternalIdsHolder(new ExternalIdsHolder()
      .withInstanceId(UUID.randomUUID().toString())
      .withInstanceHrid(MARC_RECORD_HRID));
  private static Record sourceRecord3 = new Record()
    .withId(THIRD_UUID)
    .withSnapshotId(snapshot_2.getJobExecutionId())
    .withRecordType(Record.RecordType.MARC_BIB)
    .withRawRecord(rawRecord)
    .withParsedRecord(marcRecordWithHrId)
    .withErrorRecord(errorRecord)
    .withMatchedId(THIRD_UUID)
    .withState(Record.State.ACTUAL)
    .withExternalIdsHolder(new ExternalIdsHolder()
      .withInstanceId(UUID.randomUUID().toString())
      .withInstanceHrid(HRID));
  private static Record record_4 = new Record()
    .withId(FOURTH_UUID)
    .withSnapshotId(snapshot_1.getJobExecutionId())
    .withRecordType(Record.RecordType.MARC_BIB)
    .withRawRecord(rawRecord)
    .withParsedRecord(marcRecord)
    .withMatchedId(FOURTH_UUID)
    .withOrder(1)
    .withExternalIdsHolder(new ExternalIdsHolder()
      .withInstanceId(UUID.randomUUID().toString())
      .withInstanceHrid(MARC_RECORD_HRID))
    .withState(Record.State.ACTUAL);

  @BeforeEach
  void setUp(VertxTestContext testContext) {
    SnapshotDaoUtil.deleteAll(postgresClientFactory.getQueryExecutor(TENANT_ID))
      .compose(v -> SnapshotDaoUtil.save(postgresClientFactory.getQueryExecutor(TENANT_ID), TestMocks.getSnapshots()))
      .onComplete(save -> {
        if (save.failed()) {
          testContext.failNow(save.cause());
        } else {
          testContext.completeNow();
        }
      });
  }

  @Test
  void shouldPostSourceStorageBatchMarcRecords() {
    List<Record> expected = TestMocks.getRecords().stream()
      .filter(sourceRecord -> sourceRecord.getRecordType().equals(RecordType.MARC_BIB))
      .map(sourceRecord -> sourceRecord.withSnapshotId(TestMocks.getSnapshot(0).getJobExecutionId()))
      .toList();
    RecordCollection recordCollection = new RecordCollection()
      .withRecords(expected)
      .withTotalRecords(expected.size());
    RestAssured.given()
      .spec(spec)
      .body(recordCollection)
      .when()
      .post(SOURCE_STORAGE_BATCH_RECORDS_PATH)
      .then()
      .statusCode(HttpStatus.SC_CREATED)
      .body("records.size()", is(expected.size()))
      .body("errorMessages.size()", is(0))
      .body("totalRecords", is(expected.size()));
  }

  @Test
  void shouldPostSourceStorageBatchEdifactRecords() {
    List<Record> expected = TestMocks.getRecords().stream()
      .filter(sourceRecord -> sourceRecord.getRecordType().equals(RecordType.EDIFACT))
      .map(sourceRecord -> sourceRecord.withSnapshotId(TestMocks.getSnapshot(0).getJobExecutionId()))
      .toList();
    RecordCollection recordCollection = new RecordCollection()
      .withRecords(expected)
      .withTotalRecords(expected.size());
    RestAssured.given()
      .spec(spec)
      .body(recordCollection)
      .when()
      .post(SOURCE_STORAGE_BATCH_RECORDS_PATH)
      .then()
      .statusCode(HttpStatus.SC_CREATED)
      .body("records.size()", is(expected.size()))
      .body("errorMessages.size()", is(0))
      .body("totalRecords", is(expected.size()));
  }

  @Test
  void shouldPostFetchParsedRecordsBatchWithDeletedWhenIncludeDeleteTrue() {
    Record bibRecord1 = new Record()
      .withId(FIRST_UUID)
      .withSnapshotId(snapshot_1.getJobExecutionId())
      .withRecordType(Record.RecordType.MARC_BIB)
      .withRawRecord(rawRecord)
      .withParsedRecord(marcRecordWithHrId)
      .withMatchedId(FIRST_UUID)
      .withOrder(0)
      .withState(Record.State.ACTUAL)
      .withExternalIdsHolder(new ExternalIdsHolder()
        .withInstanceId(UUID.randomUUID().toString())
        .withInstanceHrid(HRID));
    Record bibRecord2 = new Record()
      .withId(SECOND_UUID)
      .withSnapshotId(snapshot_2.getJobExecutionId())
      .withRecordType(Record.RecordType.MARC_BIB)
      .withRawRecord(rawRecord)
      .withParsedRecord(marcRecord)
      .withMatchedId(SECOND_UUID)
      .withOrder(11)
      .withState(Record.State.DELETED)
      .withExternalIdsHolder(new ExternalIdsHolder()
        .withInstanceId(UUID.randomUUID().toString())
        .withInstanceHrid(MARC_RECORD_HRID));
    Record bibRecord3 = new Record()
      .withId(THIRD_UUID)
      .withSnapshotId(snapshot_2.getJobExecutionId())
      .withRecordType(Record.RecordType.MARC_BIB)
      .withRawRecord(rawRecord)
      .withParsedRecord(marcRecordWithHrId)
      .withErrorRecord(errorRecord)
      .withMatchedId(THIRD_UUID)
      .withState(Record.State.ACTUAL)
      .withExternalIdsHolder(new ExternalIdsHolder()
        .withInstanceId(UUID.randomUUID().toString())
        .withInstanceHrid(HRID));

    var externalIds = List.of(
      bibRecord1.getExternalIdsHolder().getInstanceId(),
      bibRecord2.getExternalIdsHolder().getInstanceId(),
      bibRecord3.getExternalIdsHolder().getInstanceId()
    );
    postSnapshots(snapshot_1, snapshot_2, snapshot_3);
    postRecords(bibRecord1, bibRecord2, bibRecord3);

    Conditions conditions = new Conditions()
      .withIdType(IdType.INSTANCE.name())
      .withIds(externalIds);
    FetchParsedRecordsBatchRequest batchRequest = new FetchParsedRecordsBatchRequest()
      .withRecordType(FetchParsedRecordsBatchRequest.RecordType.MARC_BIB)
      .withConditions(conditions)
      .withData(emptyList())
      .withIncludeDeleted(true);

    RestAssured.given()
      .spec(spec)
      .body(batchRequest)
      .when()
      .post(SOURCE_STORAGE_BATCH_FETCH_PARSED_RECORDS_PATH)
      .then()
      .statusCode(HttpStatus.SC_OK)
      .body("records.size()", is(externalIds.size()))
      .body("totalRecords", is(externalIds.size()));
  }


  @Test
  void shouldPostFetchParsedRecordsBatchWithActualWhenIncludeDeleteFalse() {
    Record bibRecord1 = new Record()
      .withId(FIRST_UUID)
      .withSnapshotId(snapshot_1.getJobExecutionId())
      .withRecordType(Record.RecordType.MARC_BIB)
      .withRawRecord(rawRecord)
      .withParsedRecord(marcRecordWithHrId)
      .withMatchedId(FIRST_UUID)
      .withOrder(0)
      .withState(Record.State.ACTUAL)
      .withExternalIdsHolder(new ExternalIdsHolder()
        .withInstanceId(UUID.randomUUID().toString())
        .withInstanceHrid(HRID));
    Record bibRecord2 = new Record()
      .withId(SECOND_UUID)
      .withSnapshotId(snapshot_2.getJobExecutionId())
      .withRecordType(Record.RecordType.MARC_BIB)
      .withRawRecord(rawRecord)
      .withParsedRecord(marcRecord)
      .withMatchedId(SECOND_UUID)
      .withOrder(11)
      .withState(Record.State.DELETED)
      .withExternalIdsHolder(new ExternalIdsHolder()
        .withInstanceId(UUID.randomUUID().toString())
        .withInstanceHrid(MARC_RECORD_HRID));
    Record bibRecord3 = new Record()
      .withId(THIRD_UUID)
      .withSnapshotId(snapshot_2.getJobExecutionId())
      .withRecordType(Record.RecordType.MARC_BIB)
      .withRawRecord(rawRecord)
      .withParsedRecord(marcRecordWithHrId)
      .withErrorRecord(errorRecord)
      .withMatchedId(THIRD_UUID)
      .withState(Record.State.ACTUAL)
      .withExternalIdsHolder(new ExternalIdsHolder()
        .withInstanceId(UUID.randomUUID().toString())
        .withInstanceHrid(HRID));

    var externalIds = List.of(
      bibRecord1.getExternalIdsHolder().getInstanceId(),
      bibRecord2.getExternalIdsHolder().getInstanceId(),
      bibRecord3.getExternalIdsHolder().getInstanceId()
    );
    postSnapshots(snapshot_1, snapshot_2, snapshot_3);
    postRecords(bibRecord1, bibRecord2, bibRecord3);

    Conditions conditions = new Conditions()
      .withIdType(IdType.INSTANCE.name())
      .withIds(externalIds);
    FetchParsedRecordsBatchRequest batchRequest = new FetchParsedRecordsBatchRequest()
      .withRecordType(FetchParsedRecordsBatchRequest.RecordType.MARC_BIB)
      .withConditions(conditions)
      .withData(emptyList())
      .withIncludeDeleted(false);

    RestAssured.given()
      .spec(spec)
      .body(batchRequest)
      .when()
      .post(SOURCE_STORAGE_BATCH_FETCH_PARSED_RECORDS_PATH)
      .then()
      .statusCode(HttpStatus.SC_OK)
      .body("records.size()", is(externalIds.size()-1))
      .body("totalRecords", is(externalIds.size()-1));
  }

  @Test
  void shouldPostFetchParsedRecordsBatchWithActualWhenIncludeDeleteNotExists() {
    Record bibRecord1 = new Record()
      .withId(FIRST_UUID)
      .withSnapshotId(snapshot_1.getJobExecutionId())
      .withRecordType(Record.RecordType.MARC_BIB)
      .withRawRecord(rawRecord)
      .withParsedRecord(marcRecordWithHrId)
      .withMatchedId(FIRST_UUID)
      .withOrder(0)
      .withState(Record.State.ACTUAL)
      .withExternalIdsHolder(new ExternalIdsHolder()
        .withInstanceId(UUID.randomUUID().toString())
        .withInstanceHrid(HRID));
    Record bibRecord2 = new Record()
      .withId(SECOND_UUID)
      .withSnapshotId(snapshot_2.getJobExecutionId())
      .withRecordType(Record.RecordType.MARC_BIB)
      .withRawRecord(rawRecord)
      .withParsedRecord(marcRecord)
      .withMatchedId(SECOND_UUID)
      .withOrder(11)
      .withState(Record.State.DELETED)
      .withExternalIdsHolder(new ExternalIdsHolder()
        .withInstanceId(UUID.randomUUID().toString())
        .withInstanceHrid(MARC_RECORD_HRID));
    Record bibRecord3 = new Record()
      .withId(THIRD_UUID)
      .withSnapshotId(snapshot_2.getJobExecutionId())
      .withRecordType(Record.RecordType.MARC_BIB)
      .withRawRecord(rawRecord)
      .withParsedRecord(marcRecordWithHrId)
      .withErrorRecord(errorRecord)
      .withMatchedId(THIRD_UUID)
      .withState(Record.State.ACTUAL)
      .withExternalIdsHolder(new ExternalIdsHolder()
        .withInstanceId(UUID.randomUUID().toString())
        .withInstanceHrid(HRID));

    var externalIds = List.of(
      bibRecord1.getExternalIdsHolder().getInstanceId(),
      bibRecord2.getExternalIdsHolder().getInstanceId(),
      bibRecord3.getExternalIdsHolder().getInstanceId()
    );
    postSnapshots(snapshot_1, snapshot_2, snapshot_3);
    postRecords(bibRecord1, bibRecord2, bibRecord3);

    Conditions conditions = new Conditions()
      .withIdType(IdType.INSTANCE.name())
      .withIds(externalIds);
    FetchParsedRecordsBatchRequest batchRequest = new FetchParsedRecordsBatchRequest()
      .withRecordType(FetchParsedRecordsBatchRequest.RecordType.MARC_BIB)
      .withConditions(conditions)
      .withData(emptyList());

    RestAssured.given()
      .spec(spec)
      .body(batchRequest)
      .when()
      .post(SOURCE_STORAGE_BATCH_FETCH_PARSED_RECORDS_PATH)
      .then()
      .statusCode(HttpStatus.SC_OK)
      .body("records.size()", is(externalIds.size()-1))
      .body("totalRecords", is(externalIds.size()-1));
  }


  @Test
  void shouldPostFetchEmptyParsedRecordsBatch() {
    var externalIds = List.of(sourceRecord1.getExternalIdsHolder().getInstanceId());

    Conditions conditions = new Conditions()
      .withIdType(IdType.INSTANCE.name())
      .withIds(externalIds);
    FetchParsedRecordsBatchRequest batchRequest = new FetchParsedRecordsBatchRequest()
      .withRecordType(FetchParsedRecordsBatchRequest.RecordType.MARC_BIB)
      .withConditions(conditions)
      .withData(emptyList());

    RestAssured.given()
      .spec(spec)
      .body(batchRequest)
      .when()
      .post(SOURCE_STORAGE_BATCH_FETCH_PARSED_RECORDS_PATH)
      .then()
      .statusCode(HttpStatus.SC_OK)
      .body("records.size()", is(0))
      .body("totalRecords", is(0));
  }

  @Test
  void shouldPostFetchParsedRecordsBatch() {
    var externalIds = List.of(
      sourceRecord1.getExternalIdsHolder().getInstanceId(),
      sourceRecord2.getExternalIdsHolder().getInstanceId(),
      sourceRecord3.getExternalIdsHolder().getInstanceId()
    );
    postSnapshots(snapshot_1, snapshot_2, snapshot_3);
    postRecords(sourceRecord1, sourceRecord2, sourceRecord3);

    Conditions conditions = new Conditions()
      .withIdType(IdType.INSTANCE.name())
      .withIds(externalIds);
    FetchParsedRecordsBatchRequest batchRequest = new FetchParsedRecordsBatchRequest()
      .withRecordType(FetchParsedRecordsBatchRequest.RecordType.MARC_BIB)
      .withConditions(conditions)
      .withData(emptyList())
      .withIncludeDeleted(true);

    RestAssured.given()
      .spec(spec)
      .body(batchRequest)
      .when()
      .post(SOURCE_STORAGE_BATCH_FETCH_PARSED_RECORDS_PATH)
      .then()
      .statusCode(HttpStatus.SC_OK)
      .body("records.size()", is(externalIds.size()))
      .body("totalRecords", is(externalIds.size()));
  }

  @Test
  void shouldFailWhenPostSourceStorageBatchRecordsWithMultipleSnapshots() {
    List<Record> expected = TestMocks.getRecords().stream()
      .filter(sourceRecord -> sourceRecord.getRecordType().equals(RecordType.MARC_BIB))
      .toList();
    RecordCollection recordCollection = new RecordCollection()
      .withRecords(expected)
      .withTotalRecords(expected.size());
    RestAssured.given()
      .spec(spec)
      .body(recordCollection)
      .when()
      .post(SOURCE_STORAGE_BATCH_RECORDS_PATH)
      .then()
      .statusCode(HttpStatus.SC_BAD_REQUEST)
      .body(is("Batch record collection only supports single snapshot"));
  }

  @Test
  void shouldFailWhenPostSourceStorageBatchRecordsWithMultipleRecordTypes() {
    List<Record> expected = TestMocks.getRecords().stream()
      .map(sourceRecord -> sourceRecord.withSnapshotId(TestMocks.getSnapshot(0).getJobExecutionId()))
      .toList();
    RecordCollection recordCollection = new RecordCollection()
      .withRecords(expected)
      .withTotalRecords(expected.size());
    RestAssured.given()
      .spec(spec)
      .body(recordCollection)
      .when()
      .post(SOURCE_STORAGE_BATCH_RECORDS_PATH)
      .then()
      .statusCode(HttpStatus.SC_BAD_REQUEST)
      .body(is("Batch record collection only supports single record type"));
  }

  @Test
  void shouldPostSourceStorageBatchRecordsCalculateRecordsGeneration() {
    Snapshot snapshot1 = new Snapshot()
      .withJobExecutionId(UUID.randomUUID().toString())
      .withStatus(Snapshot.Status.PARSING_IN_PROGRESS);
    Snapshot snapshot2 = new Snapshot()
      .withJobExecutionId(UUID.randomUUID().toString())
      .withStatus(Snapshot.Status.PARSING_IN_PROGRESS);
    Snapshot snapshot3 = new Snapshot()
      .withJobExecutionId(UUID.randomUUID().toString())
      .withStatus(Snapshot.Status.PARSING_IN_PROGRESS);
    Snapshot snapshot4 = new Snapshot()
      .withJobExecutionId(UUID.randomUUID().toString())
      .withStatus(Snapshot.Status.PARSING_IN_PROGRESS);
    List<Snapshot> snapshots = Arrays.asList(snapshot1, snapshot2, snapshot3, snapshot4);

    List<Record> records = TestMocks.getRecords().stream()
      .filter(sourceRecord -> sourceRecord.getRecordType().equals(RecordType.MARC_BIB))
      .map(sourceRecord -> {
        RawRecord rawBibRecord = sourceRecord.getRawRecord();
        if (nonNull(rawBibRecord)) {
          rawBibRecord.setId(null);
        }
        ParsedRecord parsedRecord = sourceRecord.getParsedRecord();
        if (nonNull(parsedRecord)) {
          parsedRecord.setId(null);
        }
        ErrorRecord errorBibRecord = sourceRecord.getErrorRecord();
        if (nonNull(errorBibRecord)) {
          errorBibRecord.setId(null);
        }
        return sourceRecord
          .withId(null)
          .withRawRecord(rawBibRecord)
          .withParsedRecord(parsedRecord)
          .withErrorRecord(errorBibRecord);
      })
      .toList();

    List<String> previousRecordIds = new ArrayList<>();

    for (int i = 0; i < snapshots.size(); i++) {
      final Snapshot snapshot = snapshots.get(i);
      RestAssured.given()
        .spec(spec)
        .body(snapshot.withStatus(Snapshot.Status.PARSING_IN_PROGRESS))
        .when()
        .post(SOURCE_STORAGE_SNAPSHOTS_PATH)
        .then()
        .statusCode(HttpStatus.SC_CREATED);

      records = records.stream()
        .map(sourceRecord -> sourceRecord.withSnapshotId(snapshot.getJobExecutionId()))
        .toList();

      RecordCollection recordCollection = new RecordCollection()
        .withRecords(records)
        .withTotalRecords(records.size());
      RecordsBatchResponse response = RestAssured.given()
        .spec(spec)
        .body(recordCollection)
        .when()
        .post(SOURCE_STORAGE_BATCH_RECORDS_PATH)
        .body().as(RecordsBatchResponse.class);

      assertEquals(records.size(), response.getRecords().size());
      assertEquals(0, response.getErrorMessages().size());
      assertEquals(records.size(), response.getTotalRecords());

      RestAssured.given()
        .spec(spec)
        .body(snapshot.withStatus(Snapshot.Status.COMMITTED))
        .when()
        .put(SOURCE_STORAGE_SNAPSHOTS_PATH + "/" + snapshot.getJobExecutionId())
        .then()
        .statusCode(HttpStatus.SC_OK);

      if (!previousRecordIds.isEmpty()) {
        // assert old records state and generation
        for (String recordId : previousRecordIds) {
          RestAssured.given()
            .spec(spec)
            .when()
            .get(SOURCE_STORAGE_RECORDS_PATH + "/" + recordId)
            .then()
            .statusCode(HttpStatus.SC_OK)
            .body("id", is(recordId))
            .body("state", is(Record.State.OLD.name()))
            .body("generation", is(i - 1));
        }
        previousRecordIds.clear();
      }

      // assert new records state and generation
      for (Record sourceRecord : response.getRecords()) {
        RestAssured.given()
          .spec(spec)
          .when()
          .get(SOURCE_STORAGE_RECORDS_PATH + "/" + sourceRecord.getId())
          .then()
          .statusCode(HttpStatus.SC_OK)
          .body("id", is(sourceRecord.getId()))
          .body("matchedId", is(sourceRecord.getMatchedId()))
          .body("state", is(Record.State.ACTUAL.name()))
          .body("generation", is(i));

        previousRecordIds.add(sourceRecord.getId());
      }
    }
  }

  @Test
  void shouldFailWithSnapshotNotFoundException() {
    String snapshotId = "c698cfde-14e1-4edf-8b54-d9d43895571e";
    List<Record> expected = TestMocks.getRecords().stream()
      .filter(sourceRecord -> sourceRecord.getRecordType().equals(RecordType.MARC_BIB))
      .map(sourceRecord -> sourceRecord.withSnapshotId(snapshotId))
      .toList();
    RecordCollection recordCollection = new RecordCollection()
      .withRecords(expected)
      .withTotalRecords(expected.size());
    RestAssured.given()
      .spec(spec)
      .body(recordCollection)
      .when()
      .post(SOURCE_STORAGE_BATCH_RECORDS_PATH)
      .then()
      .statusCode(HttpStatus.SC_NOT_FOUND)
      .body(is(format(SNAPSHOT_NOT_FOUND_TEMPLATE, snapshotId)));
  }

  @Test
  void shouldFailWithInvalidSnapshotStatusBadRequest() {
    Snapshot snapshot = new Snapshot()
      .withJobExecutionId(UUID.randomUUID().toString())
      .withStatus(Snapshot.Status.NEW);

    RestAssured.given()
      .spec(spec)
      .body(snapshot)
      .when()
      .post(SOURCE_STORAGE_SNAPSHOTS_PATH)
      .then()
      .statusCode(HttpStatus.SC_CREATED)
      .body("jobExecutionId", is(snapshot.getJobExecutionId()))
      .body("status", is(snapshot.getStatus().name()));

    List<Record> expected = TestMocks.getRecords().stream()
      .filter(sourceRecord -> sourceRecord.getRecordType().equals(RecordType.MARC_BIB))
      .map(sourceRecord -> sourceRecord.withSnapshotId(snapshot.getJobExecutionId()))
      .toList();
    RecordCollection recordCollection = new RecordCollection()
      .withRecords(expected)
      .withTotalRecords(expected.size());
    RestAssured.given()
      .spec(spec)
      .body(recordCollection)
      .when()
      .post(SOURCE_STORAGE_BATCH_RECORDS_PATH)
      .then()
      .statusCode(HttpStatus.SC_BAD_REQUEST)
      .body(is(format(SNAPSHOT_NOT_STARTED_MESSAGE_TEMPLATE, snapshot.getStatus())));
  }

  @Test
  void shouldPostSourceStorageBatchRecordsWithInvalidRecord() {
    RestAssured.given()
      .spec(spec)
      .body(INVALID_POST_REQUEST)
      .when()
      .post(SOURCE_STORAGE_BATCH_RECORDS_PATH)
      .then()
      .statusCode(HttpStatus.SC_CREATED)
      .body("records.size()", is(1))
      .body("errorMessages.size()", is(1))
      .body("totalRecords", is(1));
  }

  @Test
  void shouldNotReturnIdsWhenMarcBibIsExists() {
    searchMarcBibIdsByMatcher(Collections.singletonList(VALID_HRID), Matchers.empty());
  }

  @Test
  void shouldReturnIdsWhenOneMarcBibIsExistsAndOthersNot() {
    var ids = Arrays.asList(VALID_HRID, "222222", "333333");
    searchMarcBibIdsByMatcher(ids, contains("222222", "333333"));
  }

  @Test
  void shouldReturnMarcBibIdsWhichDoesNotExistsInDatabase() {
    var invalidIds = Arrays.asList("111111", "222222");
    searchMarcBibIdsByMatcher(invalidIds, contains("111111", "222222"));
  }

  @Test
  void shouldReturnEmptyMarcBibIdsWhenMarcBibIdsAreEmpty() {
    searchMarcBibIdsByMatcher(emptyList(), Matchers.empty());
  }

  void searchMarcBibIdsByMatcher(List<String> ids, Matcher matcher){
    postSnapshots(snapshot_1, snapshot_2);

    Record recordWithOldStatus = new Record()
      .withId(FOURTH_UUID)
      .withSnapshotId(snapshot_2.getJobExecutionId())
      .withRecordType(Record.RecordType.MARC_BIB)
      .withRawRecord(rawRecord)
      .withParsedRecord(marcRecord)
      .withMatchedId(FOURTH_UUID)
      .withOrder(1)
      .withExternalIdsHolder(new ExternalIdsHolder()
        .withInstanceId(UUID.randomUUID().toString())
        .withInstanceHrid(VALID_HRID))
      .withState(Record.State.OLD);

    postRecords(sourceRecord1, sourceRecord2, sourceRecord3, recordWithOldStatus);

    RestAssured.given()
      .spec(spec)
      .body(ids)
      .when()
      .post(SOURCE_STORAGE_BATCH_VERIFIED_RECORDS)
      .then()
      .statusCode(HttpStatus.SC_OK)
      .body("invalidMarcBibIds", matcher);
  }

  @Test
  void shouldReturnIdWhenRecordTypeIsMarcHoldings(){
    postSnapshots(snapshot_1, snapshot_2);

    Record recordMarcHoldings = new Record()
      .withId(FOURTH_UUID)
      .withSnapshotId(snapshot_2.getJobExecutionId())
      .withRecordType(RecordType.MARC_HOLDING)
      .withRawRecord(rawRecord)
      .withParsedRecord(marcRecord)
      .withMatchedId(FOURTH_UUID)
      .withOrder(1)
      .withExternalIdsHolder(new ExternalIdsHolder()
        .withInstanceId(UUID.randomUUID().toString())
        .withInstanceHrid(VALID_HRID))
      .withState(Record.State.OLD);

    postRecords(sourceRecord1, sourceRecord2, sourceRecord3, recordMarcHoldings);

    RestAssured.given()
      .spec(spec)
      .body(Collections.singletonList(VALID_HRID))
      .when()
      .post(SOURCE_STORAGE_BATCH_VERIFIED_RECORDS)
      .then()
      .statusCode(HttpStatus.SC_OK)
      .body("invalidMarcBibIds", contains(VALID_HRID));
  }

  @Test
  void shouldReturnBadRequestIfMarcBibIdsAreNotDefined() {
    postSnapshots(snapshot_1, snapshot_2);

    Record recordWithOldStatus = new Record()
      .withId(FOURTH_UUID)
      .withSnapshotId(snapshot_2.getJobExecutionId())
      .withRecordType(Record.RecordType.MARC_BIB)
      .withRawRecord(rawRecord)
      .withParsedRecord(marcRecord)
      .withMatchedId(FOURTH_UUID)
      .withOrder(1)
      .withExternalIdsHolder(new ExternalIdsHolder()
        .withInstanceId(UUID.randomUUID().toString())
        .withInstanceHrid(VALID_HRID))
      .withState(Record.State.OLD);

    postRecords(sourceRecord1, sourceRecord2, sourceRecord3, recordWithOldStatus);

    RestAssured.given()
      .spec(spec)
      .when()
      .post(SOURCE_STORAGE_BATCH_VERIFIED_RECORDS)
      .then()
      .statusCode(HttpStatus.SC_BAD_REQUEST)
      .body(containsString("The object to be validated must not be null."));
  }

  @Test
  void shouldCreateRecordsOnPostRecordCollection() {
    postSnapshots(snapshot_1);

    RecordCollection recordCollection = new RecordCollection()
      .withRecords(Arrays.asList(sourceRecord1, record_4))
      .withTotalRecords(2);

    RestAssured.given()
      .spec(spec)
      .body(recordCollection)
      .when()
      .post(SOURCE_STORAGE_BATCH_RECORDS_PATH)
      .then()
      .statusCode(HttpStatus.SC_CREATED)
      .body("records*.snapshotId", everyItem(is(snapshot_1.getJobExecutionId())))
      .body("records*.recordType", everyItem(is(sourceRecord1.getRecordType().name())))
      .body("records*.rawRecord.content", notNullValue())
      .body("records*.additionalInfo.suppressDiscovery", everyItem(is(false)))
      .body("records*.metadata", notNullValue())
      .body("records*.metadata.createdDate", notNullValue(String.class))
      .body("records*.metadata.createdByUserId", notNullValue(String.class))
      .body("records*.metadata.updatedDate", notNullValue(String.class))
      .body("records*.metadata.updatedByUserId", notNullValue(String.class));
  }

  @Test
  void shouldReturnBadRequestOnPostWhenNoRecordsInRecordCollection() {
    RecordCollection recordCollection = new RecordCollection();
    RestAssured.given()
      .spec(spec)
      .body(recordCollection)
      .when()
      .post(SOURCE_STORAGE_BATCH_RECORDS_PATH)
      .then()
      .statusCode(HttpStatus.SC_UNPROCESSABLE_CONTENT);
  }

  @Test
  void shouldCreateRawRecordAndErrorRecordOnPostInRecordCollection() {
    postSnapshots(snapshot_2);

    RecordCollection recordCollection = new RecordCollection()
      .withRecords(Arrays.asList(sourceRecord2, sourceRecord3))
      .withTotalRecords(2);

    RecordsBatchResponse createdRecordCollection = RestAssured.given()
      .spec(spec)
      .body(recordCollection)
      .when()
      .post(SOURCE_STORAGE_BATCH_RECORDS_PATH)
      .then()
      .statusCode(HttpStatus.SC_CREATED)
      .extract().response().body().as(RecordsBatchResponse.class);

    Record createdRecord = createdRecordCollection.getRecords().getFirst();
    assertThat(createdRecord.getId(), notNullValue());
    assertThat(createdRecord.getSnapshotId(), is(sourceRecord2.getSnapshotId()));
    assertThat(createdRecord.getRecordType(), is(sourceRecord2.getRecordType()));
    assertThat(createdRecord.getRawRecord().getContent(), is(sourceRecord2.getRawRecord().getContent()));
    assertThat(createdRecord.getAdditionalInfo().getSuppressDiscovery(), is(false));

    createdRecord = createdRecordCollection.getRecords().get(1);
    assertThat(createdRecord.getId(), notNullValue());
    assertThat(createdRecord.getSnapshotId(), is(sourceRecord3.getSnapshotId()));
    assertThat(createdRecord.getRecordType(), is(sourceRecord3.getRecordType()));
    assertThat(createdRecord.getRawRecord().getContent(), is(sourceRecord3.getRawRecord().getContent()));
    assertThat(createdRecord.getErrorRecord().getContent(), is(sourceRecord3.getErrorRecord().getContent()));
    assertThat(createdRecord.getAdditionalInfo().getSuppressDiscovery(), is(false));
  }

  @Test
  void shouldCreateRecordsWithFilledMetadataWhenUserIdHeaderIsAbsent() {
    postSnapshots(snapshot_1);

    RecordCollection recordCollection = new RecordCollection()
      .withRecords(Arrays.asList(sourceRecord1, record_4))
      .withTotalRecords(2);

    RestAssured.given()
      .spec(specWithoutUserId)
      .body(recordCollection)
      .when()
      .post(SOURCE_STORAGE_BATCH_RECORDS_PATH)
      .then()
      .statusCode(HttpStatus.SC_CREATED)
      .body("records*.snapshotId", everyItem(is(snapshot_1.getJobExecutionId())))
      .body("records*.recordType", everyItem(is(sourceRecord1.getRecordType().name())))
      .body("records*.rawRecord.content", notNullValue())
      .body("records*.additionalInfo.suppressDiscovery", everyItem(is(false)))
      .body("records*.metadata", notNullValue())
      .body("records*.metadata.createdDate", notNullValue(String.class))
      .body("records*.metadata.createdByUserId", notNullValue(String.class))
      .body("records*.metadata.updatedDate", notNullValue(String.class))
      .body("records*.metadata.updatedByUserId", notNullValue(String.class));
  }

  @Test
  void shouldPutSourceStorageBatchParsedRecords() {
    List<Record> original = TestMocks.getRecords().stream()
      .filter(sourceRecord -> sourceRecord.getRecordType().equals(RecordType.MARC_BIB))
      .map(sourceRecord -> sourceRecord.withSnapshotId(TestMocks.getSnapshot(0).getJobExecutionId()))
      .toList();
    RecordCollection recordCollection = new RecordCollection()
      .withRecords(original)
      .withTotalRecords(original.size());
    RestAssured.given()
      .spec(spec)
      .body(recordCollection)
      .when()
      .post(SOURCE_STORAGE_BATCH_RECORDS_PATH)
      .then()
      .statusCode(HttpStatus.SC_CREATED)
      .body("records.size()", is(original.size()))
      .body("errorMessages.size()", is(0))
      .body("totalRecords", is(original.size()));

    List<Record> updated = original.stream()
      .map(sourceRecord -> sourceRecord.withExternalIdsHolder(sourceRecord.getExternalIdsHolder().withInstanceId(UUID.randomUUID().toString())))
      .toList();
    recordCollection
      .withRecords(updated)
      .withTotalRecords(updated.size());
    RestAssured.given()
      .spec(spec)
      .body(recordCollection)
      .when()
      .put(SOURCE_STORAGE_BATCH_PARSED_RECORDS_PATH)
      .then()
      .statusCode(HttpStatus.SC_OK)
      .body("parsedRecords.size()", is(updated.size()))
      .body("errorMessages.size()", is(0))
      .body("totalRecords", is(updated.size()));
  }

  @DisplayName("should not return a formatted content when records are posted")
  @Test
  void shouldNotReturnFormattedContent_whenRecordsArePosted() {
    // arrange
    RecordCollection recordCollection = marcBibRecordsWithStaleFormattedContent();

    // act
    var response = RestAssured.given()
      .spec(spec)
      .body(recordCollection)
      .when()
      .post(SOURCE_STORAGE_BATCH_RECORDS_PATH);

    // assert
    response.then()
      .statusCode(HttpStatus.SC_CREATED)
      .body("errorMessages.size()", is(0))
      .body("records*.parsedRecord.content", everyItem(notNullValue()))
      .body("records*.parsedRecord.formattedContent", everyItem(nullValue()));
  }

  @DisplayName("should not return a formatted content when parsed records are updated")
  @Test
  void shouldNotReturnFormattedContent_whenParsedRecordsAreUpdated() {
    // arrange
    RecordCollection recordCollection = marcBibRecordsWithStaleFormattedContent();
    RestAssured.given()
      .spec(spec)
      .body(recordCollection)
      .when()
      .post(SOURCE_STORAGE_BATCH_RECORDS_PATH)
      .then()
      .statusCode(HttpStatus.SC_CREATED);
    recordCollection.getRecords()
      .forEach(sourceRecord -> sourceRecord.getParsedRecord().setFormattedContent("stale"));

    // act
    var response = RestAssured.given()
      .spec(spec)
      .body(recordCollection)
      .when()
      .put(SOURCE_STORAGE_BATCH_PARSED_RECORDS_PATH);

    // assert
    response.then()
      .statusCode(HttpStatus.SC_OK)
      .body("errorMessages.size()", is(0))
      .body("parsedRecords.size()", is(recordCollection.getRecords().size()))
      .body("parsedRecords*.formattedContent", everyItem(nullValue()));
  }

  @DisplayName("should update parsed records when a record has no id")
  @Test
  void shouldUpdateParsedRecords_whenRecordHasNoId() {
    // arrange
    RecordCollection recordCollection = marcBibRecordsWithStaleFormattedContent();
    RestAssured.given()
      .spec(spec)
      .body(recordCollection)
      .when()
      .post(SOURCE_STORAGE_BATCH_RECORDS_PATH)
      .then()
      .statusCode(HttpStatus.SC_CREATED);
    recordCollection.getRecords().getFirst().setId(null);

    // act
    var response = RestAssured.given()
      .spec(spec)
      .body(recordCollection)
      .when()
      .put(SOURCE_STORAGE_BATCH_PARSED_RECORDS_PATH);

    // assert
    response.then()
      .statusCode(HttpStatus.SC_OK)
      .body("errorMessages.size()", is(0))
      .body("parsedRecords.size()", is(recordCollection.getRecords().size()));
  }

  private static RecordCollection marcBibRecordsWithStaleFormattedContent() {
    List<Record> records = TestMocks.getRecords().stream()
      .filter(sourceRecord -> sourceRecord.getRecordType().equals(RecordType.MARC_BIB))
      .map(sourceRecord -> sourceRecord.withSnapshotId(TestMocks.getSnapshot(0).getJobExecutionId()))
      .toList();
    records.forEach(sourceRecord -> sourceRecord.getParsedRecord().setFormattedContent("stale"));
    return new RecordCollection()
      .withRecords(records)
      .withTotalRecords(records.size());
  }

  @Test
  void shouldUpdateParsedRecords() {
    postSnapshots(snapshot_2);

    String matchedId = UUID.randomUUID().toString();
    JsonObject parsedContent = new JsonObject((String) marcRecord.getContent());
    parsedContent.getJsonArray("fields").add(new JsonObject().put("999", new JsonObject()
      .put("subfields",
        new JsonArray().add(new JsonObject().put("s", matchedId)))
      .put("ind1", "f")
      .put("ind2", "f")));
    ParsedRecord parsedRecord = new ParsedRecord().withContent(parsedContent.encode());

    Record newRecord = new Record()
      .withId(matchedId)
      .withSnapshotId(snapshot_2.getJobExecutionId())
      .withRecordType(Record.RecordType.MARC_BIB)
      .withRawRecord(rawRecord)
      .withParsedRecord(parsedRecord)
      .withMatchedId(matchedId)
      .withState(Record.State.ACTUAL)
      .withExternalIdsHolder(new ExternalIdsHolder()
        .withInstanceId(matchedId)
        .withInstanceHrid(VALID_HRID))
      .withAdditionalInfo(
        new AdditionalInfo().withSuppressDiscovery(false));

    Response createResponse = RestAssured.given()
      .spec(spec)
      .body(newRecord)
      .when()
      .post(SOURCE_STORAGE_RECORDS_PATH);
    assertThat(createResponse.statusCode(), is(HttpStatus.SC_CREATED));
    Record createdRecord = createResponse.body().as(Record.class);

    RecordCollection recordCollection = new RecordCollection()
      .withRecords(Collections.singletonList(createdRecord))
      .withTotalRecords(1);

    ParsedRecordsBatchResponse updatedParsedRecordCollection = RestAssured.given()
      .spec(spec)
      .body(recordCollection)
      .when()
      .put(SOURCE_STORAGE_BATCH_PARSED_RECORDS_PATH)
      .then()
      .statusCode(HttpStatus.SC_OK)
      .extract().response().body().as(ParsedRecordsBatchResponse.class);

    ParsedRecord updatedParsedRecord = updatedParsedRecordCollection.getParsedRecords().getFirst();
    assertThat(updatedParsedRecord.getId(), notNullValue());

    assertThat(JsonObject.mapFrom(updatedParsedRecord).encode(), containsString("\"leader\":\"01542ccm a2200361   4500\""));

    RestAssured.given()
      .spec(spec)
      .body(recordCollection)
      .when()
      .get(SOURCE_STORAGE_RECORDS_PATH + "/" + createdRecord.getId())
      .then()
      .statusCode(HttpStatus.SC_OK)
      .body("metadata", notNullValue())
      .body("metadata.createdDate", notNullValue(String.class))
      .body("metadata.createdByUserId", notNullValue(String.class))
      .body("metadata.updatedDate", notNullValue(String.class))
      .body("metadata.updatedByUserId", notNullValue(String.class));
  }

  @Test
  void shouldReturnBadRequestOnUpdateParsedRecordsIfNoIdPassed() {
    Record record1 = new Record()
      .withSnapshotId(snapshot_1.getJobExecutionId())
      .withRecordType(Record.RecordType.MARC_BIB)
      .withRawRecord(rawRecord)
      .withMatchedId(UUID.randomUUID().toString())
      .withParsedRecord(new ParsedRecord()
        .withContent(marcRecord.getContent())
        .withId(UUID.randomUUID().toString()));

    Record record2 = new Record()
      .withSnapshotId(snapshot_1.getJobExecutionId())
      .withRecordType(Record.RecordType.MARC_BIB)
      .withRawRecord(rawRecord)
      .withMatchedId(UUID.randomUUID().toString())
      .withParsedRecord(new ParsedRecord()
        .withContent(marcRecord.getContent()));

    RecordCollection recordCollection = new RecordCollection()
      .withRecords(Arrays.asList(record1, record2))
      .withTotalRecords(2);

    RestAssured.given()
      .spec(spec)
      .body(recordCollection)
      .when()
      .put(SOURCE_STORAGE_BATCH_PARSED_RECORDS_PATH)
      .then()
      .statusCode(HttpStatus.SC_BAD_REQUEST);
  }

  @Test
  void shouldUpdateParsedRecordsWithJsonContent() {
    postSnapshots(snapshot_2);

    Record newRecord = new Record()
      .withSnapshotId(snapshot_2.getJobExecutionId())
      .withRecordType(Record.RecordType.MARC_BIB)
      .withRawRecord(rawRecord)
      .withParsedRecord(marcRecord)
      .withMatchedId(UUID.randomUUID().toString())
      .withExternalIdsHolder(new ExternalIdsHolder()
        .withInstanceId(UUID.randomUUID().toString())
        .withInstanceHrid(VALID_HRID))
      .withAdditionalInfo(
        new AdditionalInfo().withSuppressDiscovery(false));

    Response createResponse = RestAssured.given()
      .spec(spec)
      .body(newRecord)
      .when()
      .post(SOURCE_STORAGE_RECORDS_PATH);
    assertThat(createResponse.statusCode(), is(HttpStatus.SC_CREATED));
    Record createdRecord = createResponse.body().as(Record.class);

    ParsedRecord parsedRecordJson = new ParsedRecord().withId(createdRecord.getParsedRecord().getId())
      .withContent(new JsonObject().put("leader", "01542ccm a2200361   4500").put("fields", new JsonArray()));

    RecordCollection recordCollection = new RecordCollection()
      .withRecords(Collections.singletonList(createdRecord.withParsedRecord(parsedRecordJson)))
      .withTotalRecords(1);

    ParsedRecordsBatchResponse updatedParsedRecordCollection = RestAssured.given()
      .spec(spec)
      .body(recordCollection)
      .when()
      .put(SOURCE_STORAGE_BATCH_PARSED_RECORDS_PATH)
      .then()
      .statusCode(HttpStatus.SC_OK)
      .extract().response().body().as(ParsedRecordsBatchResponse.class);

    ParsedRecord updatedParsedRecord = updatedParsedRecordCollection.getParsedRecords().getFirst();
    assertThat(updatedParsedRecord.getId(), notNullValue());

    assertThat(JsonObject.mapFrom(updatedParsedRecord).encode(), containsString("\"leader\":\"01542ccm a2200361   4500\""));
  }

  @Test
  void shouldReturnErrorMessagesOnUpdateParsedRecordsIfRecordIdNotFound() {
    postSnapshots(snapshot_1);

    Record record1 = new Record()
      .withId(UUID.randomUUID().toString())
      .withMatchedId(UUID.randomUUID().toString())
      .withSnapshotId(snapshot_1.getJobExecutionId())
      .withRecordType(Record.RecordType.MARC_BIB)
      .withRawRecord(rawRecord)
      .withParsedRecord(new ParsedRecord()
        .withContent(marcRecord.getContent()));

    Record record2 = new Record()
      .withId(UUID.randomUUID().toString())
      .withMatchedId(UUID.randomUUID().toString())
      .withSnapshotId(snapshot_1.getJobExecutionId())
      .withRecordType(Record.RecordType.MARC_BIB)
      .withRawRecord(rawRecord)
      .withParsedRecord(new ParsedRecord()
        .withContent(marcRecord.getContent()));

    RecordCollection recordCollection = new RecordCollection()
      .withRecords(Arrays.asList(record1, record2))
      .withTotalRecords(2);

    RestAssured.given()
      .spec(spec)
      .body(recordCollection)
      .when()
      .post(SOURCE_STORAGE_BATCH_RECORDS_PATH)
      .then()
      .statusCode(HttpStatus.SC_CREATED)
      .body("records.size()", is(recordCollection.getRecords().size()))
      .body("totalRecords", is(recordCollection.getRecords().size()))
      .body("errorMessages.size()", is(0));

    record1.setParsedRecord(new ParsedRecord()
      .withContent(marcRecord.getContent())
      .withId(record1.getId()));

    record2.setParsedRecord(new ParsedRecord()
      .withContent(marcRecord.getContent())
      .withId(record2.getId()));

    recordCollection = new RecordCollection()
      .withRecords(Arrays.asList(record1.withId(UUID.randomUUID().toString()), record2.withId(UUID.randomUUID().toString())))
      .withTotalRecords(2);

    ParsedRecordsBatchResponse updatedParsedRecordCollection = RestAssured.given()
      .spec(spec)
      .body(recordCollection)
      .when()
      .put(SOURCE_STORAGE_BATCH_PARSED_RECORDS_PATH)
      .then()
      .statusCode(HttpStatus.SC_OK)
      .body("parsedRecords.size()", is(2))
      .body("totalRecords", is(2))
      .body("errorMessages.size()", is(2))
      .extract().response().body().as(ParsedRecordsBatchResponse.class);

    assertEquals(marcRecord.getContent(), updatedParsedRecordCollection.getParsedRecords().get(0).getContent());
    assertEquals(marcRecord.getContent(), updatedParsedRecordCollection.getParsedRecords().get(1).getContent());

    assertEquals(format("Record with id %s was not updated", record1.getId()), updatedParsedRecordCollection.getErrorMessages().get(0));
    assertEquals(format("Record with id %s was not updated", record2.getId()), updatedParsedRecordCollection.getErrorMessages().get(1));
  }

  @Test
  void shouldReturnErrorMessagesOnUpdateParsedRecordsIfParsedRecordIdNotFound() {
    postSnapshots(snapshot_1);

    Record record1 = new Record()
      .withId(UUID.randomUUID().toString())
      .withMatchedId(UUID.randomUUID().toString())
      .withSnapshotId(snapshot_1.getJobExecutionId())
      .withRecordType(Record.RecordType.MARC_BIB)
      .withRawRecord(rawRecord);

    Record record2 = new Record()
      .withId(UUID.randomUUID().toString())
      .withMatchedId(UUID.randomUUID().toString())
      .withSnapshotId(snapshot_1.getJobExecutionId())
      .withRecordType(Record.RecordType.MARC_BIB)
      .withRawRecord(rawRecord);

    RecordCollection recordCollection = new RecordCollection()
      .withRecords(Arrays.asList(record1, record2))
      .withTotalRecords(2);

    RestAssured.given()
      .spec(spec)
      .body(recordCollection)
      .when()
      .post(SOURCE_STORAGE_BATCH_RECORDS_PATH)
      .then()
      .statusCode(HttpStatus.SC_CREATED)
      .body("records.size()", is(recordCollection.getRecords().size()))
      .body("errorMessages.size()", is(0))
      .body("totalRecords", is(recordCollection.getRecords().size()));

    record1.setParsedRecord(new ParsedRecord()
      .withContent(marcRecord.getContent())
      .withId(UUID.randomUUID().toString()));

    record2.setParsedRecord(new ParsedRecord()
      .withContent(marcRecord.getContent())
      .withId(UUID.randomUUID().toString()));

    recordCollection = new RecordCollection()
      .withRecords(Arrays.asList(record1, record2))
      .withTotalRecords(2);

    ParsedRecordsBatchResponse updatedParsedRecordCollection = RestAssured.given()
      .spec(spec)
      .body(recordCollection)
      .when()
      .put(SOURCE_STORAGE_BATCH_PARSED_RECORDS_PATH)
      .then()
      .statusCode(HttpStatus.SC_INTERNAL_SERVER_ERROR)
      .body("errorMessages.size()", is(2))
      .body("parsedRecords.size()", is(0))
      .body("totalRecords", is(0))
      .extract().response().body().as(ParsedRecordsBatchResponse.class);

    assertEquals(format("Parsed Record with id '%s' was not updated", record1.getParsedRecord().getId()), updatedParsedRecordCollection.getErrorMessages().get(0));
    assertEquals(format("Parsed Record with id '%s' was not updated", record2.getParsedRecord().getId()), updatedParsedRecordCollection.getErrorMessages().get(1));
  }

  @Test
  void shouldReturnBadRequestOnPutWhenNoParsedRecordsInRecordCollection() {
    RecordCollection recordCollection = new RecordCollection();
    RestAssured.given()
      .spec(spec)
      .body(recordCollection)
      .when()
      .put(SOURCE_STORAGE_BATCH_PARSED_RECORDS_PATH)
      .then()
      .statusCode(HttpStatus.SC_UNPROCESSABLE_CONTENT);
  }

  @Test
  void shouldReturnIdsWhenQueryParamListNotExceedMaxSize() {
    String [] ids = new String[32767];
    Arrays.fill(ids, "invalidId");
    searchMarcBibIdsByMatcher(Arrays.asList(ids), contains("invalidId"));
  }

  @Test
  void shouldReturnBadRequestWhenQueryParamListExceedMaxSize(){
    postSnapshots(snapshot_1, snapshot_2);
    postRecords(sourceRecord1, sourceRecord2, sourceRecord3);

    RestAssured.given()
      .spec(spec)
      .body(Arrays.asList(new String[32768]))
      .when()
      .post(SOURCE_STORAGE_BATCH_VERIFIED_RECORDS)
      .then()
      .statusCode(HttpStatus.SC_BAD_REQUEST)
      .body(containsString("The number of IDs should not exceed 32767"));
  }
}
