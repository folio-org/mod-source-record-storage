package org.folio.consumers;

import static org.apache.commons.lang3.StringUtils.EMPTY;
import static org.folio.dataimport.util.DataImportContextKeys.ERROR;
import static org.folio.dataimport.util.DataImportContextKeys.JOB_PROFILE_SNAPSHOT_ID;
import static org.folio.dataimport.util.DataImportHeaders.CHUNK_ID;
import static org.folio.dataimport.util.DataImportHeaders.JOB_EXECUTION_ID;
import static org.folio.dataimport.util.DataImportHeaders.RECORD_ID;
import static org.folio.dataimport.util.DataImportHeaders.USER_ID;
import static org.folio.kafka.KafkaTopicNameHelper.getDefaultNameSpace;
import static org.folio.okapi.common.XOkapiHeaders.PERMISSIONS;
import static org.folio.rest.jaxrs.model.DataImportEventTypes.DI_COMPLETED;
import static org.folio.rest.jaxrs.model.DataImportEventTypes.DI_ERROR;
import static org.folio.rest.jaxrs.model.DataImportEventTypes.DI_SRS_MARC_BIB_RECORD_MATCHED;
import static org.folio.rest.jaxrs.model.ProfileType.ACTION_PROFILE;
import static org.folio.rest.jaxrs.model.ProfileType.JOB_PROFILE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.core.json.Json;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import io.vertx.junit5.VertxExtension;
import io.vertx.junit5.VertxTestContext;
import io.vertx.kafka.client.consumer.KafkaConsumerRecord;
import io.vertx.kafka.client.producer.KafkaHeader;
import io.vertx.kafka.client.producer.impl.KafkaHeaderImpl;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import org.apache.commons.collections4.IteratorUtils;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.folio.ActionProfile;
import org.folio.DataImportEventPayload;
import org.folio.JobProfile;
import org.folio.TestUtil;
import org.folio.dataimport.util.ConnectionParams;
import org.folio.kafka.KafkaConfig;
import org.folio.kafka.KafkaTopicNameHelper;
import org.folio.processing.events.EventManager;
import org.folio.processing.events.services.handler.EventHandler;
import org.folio.rest.jaxrs.model.Event;
import org.folio.rest.jaxrs.model.ProfileSnapshotWrapper;
import org.folio.services.caches.CancelledJobsIdsCache;
import org.folio.services.caches.JobProfileSnapshotCache;
import org.folio.services.exceptions.ProfileSnapshotNotFoundException;
import org.folio.services.util.KafkaTestUtil;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;
import org.testcontainers.kafka.KafkaContainer;

@ExtendWith({VertxExtension.class, MockitoExtension.class})
@MockitoSettings(strictness = Strictness.LENIENT)
public class DataImportKafkaHandlerTest {

  private static final String TENANT_ID = "diku";
  private static final String OKAPI_URL = "http://localhost";
  private static final String KAFKA_ENV_ID = "test-env";
  private static final int KAFKA_MAX_REQUEST_SIZE_VAL = 1048576;

  private static Vertx vertx;
  private static final KafkaContainer kafkaContainer = TestUtil.getKafkaContainer();
  private static KafkaConfig kafkaConfig;

  @Mock
  private JobProfileSnapshotCache profileSnapshotCacheMock;
  @Mock
  private CancelledJobsIdsCache cancelledJobsIdsCacheMock;
  @Mock
  private EventHandler mockedEventHandler;
  private DataImportKafkaHandler dataImportKafkaHandler;

  private final ProfileSnapshotWrapper jobProfileSnapshotWrapper = new ProfileSnapshotWrapper()
    .withId(UUID.randomUUID().toString())
    .withContentType(JOB_PROFILE)
    .withContent(JsonObject.mapFrom(new JobProfile()
      .withId(UUID.randomUUID().toString())).getMap())
    .withChildSnapshotWrappers(List.of(new ProfileSnapshotWrapper()
      .withId(UUID.randomUUID().toString())
      .withContentType(ACTION_PROFILE)
      .withContent(JsonObject.mapFrom(new ActionProfile()
        .withAction(ActionProfile.Action.UPDATE)
        .withFolioRecord(ActionProfile.FolioRecord.MARC_BIBLIOGRAPHIC)).getMap())));

  @BeforeAll
  static void setUpClass() {
    vertx = Vertx.vertx();
    kafkaContainer.start();
    kafkaConfig = KafkaConfig.builder()
      .kafkaHost(kafkaContainer.getHost())
      .kafkaPort(String.valueOf(kafkaContainer.getFirstMappedPort()))
      .envId(KAFKA_ENV_ID)
      .maxRequestSize(KAFKA_MAX_REQUEST_SIZE_VAL)
      .build();
  }

  @AfterAll
  static void tearDownClass(VertxTestContext testContext) {
    vertx.close().onComplete(testContext.succeedingThenComplete());
    kafkaContainer.stop();
  }

  @BeforeEach
  void setUp() {
    KafkaTestUtil.clearAllTopics(getConsumerProperties());
    when(profileSnapshotCacheMock.get(anyString(), any(ConnectionParams.class)))
      .thenReturn(Future.succeededFuture(jobProfileSnapshotWrapper));
    when(cancelledJobsIdsCacheMock.contains(anyString())).thenReturn(false);
    when(mockedEventHandler.isEligible(any(DataImportEventPayload.class)))
      .thenReturn(true);
    doAnswer(invocation -> CompletableFuture.completedFuture(invocation.<DataImportEventPayload>getArgument(0)))
      .when(mockedEventHandler).handle(any(DataImportEventPayload.class));
    dataImportKafkaHandler = new DataImportKafkaHandler(profileSnapshotCacheMock,
      cancelledJobsIdsCacheMock, new DiErrorEventSender(vertx, kafkaConfig));
    EventManager.clearEventHandlers();
    EventManager.registerEventHandler(mockedEventHandler);
    EventManager.registerKafkaEventPublisher(kafkaConfig, vertx, 1);
  }

  @AfterEach
  void tearDown() {
    EventManager.clearEventHandlers();
  }

  @Test
  void shouldHandleKafkaRecordAndPopulatePayloadWithHeaders(VertxTestContext testContext) {
    // Given
    String expectedPermissions = JsonArray.of("test-permission").encode();
    String expectedUserId = UUID.randomUUID().toString();
    String expectedRecordId = UUID.randomUUID().toString();
    String expectedChunkId = UUID.randomUUID().toString();

    DataImportEventPayload eventPayload = new DataImportEventPayload()
      .withEventType(DI_SRS_MARC_BIB_RECORD_MATCHED.value())
      .withJobExecutionId(UUID.randomUUID().toString())
      .withCurrentNode(jobProfileSnapshotWrapper.getChildSnapshotWrappers().getFirst())
      .withTenant(TENANT_ID)
      .withOkapiUrl(OKAPI_URL)
      .withToken(EMPTY)
      .withContext(new HashMap<>(Map.of(
        JOB_PROFILE_SNAPSHOT_ID, jobProfileSnapshotWrapper.getId()
      )));

    Event event = new Event()
      .withEventType(DI_SRS_MARC_BIB_RECORD_MATCHED.value())
      .withId(UUID.randomUUID().toString())
      .withEventPayload(Json.encode(eventPayload));

    List<KafkaHeader> headers = List.of(
      new KafkaHeaderImpl(PERMISSIONS, expectedPermissions),
      new KafkaHeaderImpl(USER_ID, expectedUserId),
      new KafkaHeaderImpl(RECORD_ID, expectedRecordId),
      new KafkaHeaderImpl(CHUNK_ID, expectedChunkId));

    KafkaConsumerRecord<String, byte[]> kafkaRecord = mock(KafkaConsumerRecord.class);
    when(kafkaRecord.headers()).thenReturn(headers);
    when(kafkaRecord.value()).thenReturn(Json.encode(event).getBytes());

    // When
    Future<String> future = dataImportKafkaHandler.handle(kafkaRecord);

    // Then
    future.onComplete(testContext.succeeding(v -> testContext.verify(() -> {
      ArgumentCaptor<DataImportEventPayload> payloadCaptor = ArgumentCaptor.forClass(DataImportEventPayload.class);
      verify(mockedEventHandler).handle(payloadCaptor.capture());
      DataImportEventPayload payload = payloadCaptor.getValue();
      assertEquals(expectedPermissions, payload.getContext().get(PERMISSIONS));
      assertEquals(expectedUserId, payload.getContext().get(USER_ID));
      assertEquals(expectedRecordId, payload.getContext().get(RECORD_ID));
      assertEquals(expectedChunkId, payload.getContext().get(CHUNK_ID));
      verifyEventPublished(DI_COMPLETED.value());
      testContext.completeNow();
    })));
  }

  @Test
  void shouldReturnSucceededFutureAndSkipEventProcessingIfEventPayloadContainsCancelledJobExecutionId(VertxTestContext testContext) {
    // given
    String expectedKafkaRecordKey = "test_key";
    String cancelledJobId = UUID.randomUUID().toString();
    when(cancelledJobsIdsCacheMock.contains(anyString())).thenReturn(true);

    DataImportEventPayload dataImportEventPayload = new DataImportEventPayload()
      .withEventType(DI_SRS_MARC_BIB_RECORD_MATCHED.value())
      .withJobExecutionId(cancelledJobId)
      .withTenant(TENANT_ID)
      .withOkapiUrl(OKAPI_URL)
      .withContext(new HashMap<>(Map.of(JOB_PROFILE_SNAPSHOT_ID, jobProfileSnapshotWrapper.getId())));

    Event event = new Event().withId("01").withEventPayload(Json.encode(dataImportEventPayload));
    List<KafkaHeader> headers = List.of(
      KafkaHeader.header(RECORD_ID, UUID.randomUUID().toString()),
      KafkaHeader.header(CHUNK_ID, UUID.randomUUID().toString()),
      KafkaHeader.header(JOB_EXECUTION_ID, cancelledJobId)
    );

    KafkaConsumerRecord<String, byte[]> kafkaRecord = mock(KafkaConsumerRecord.class);
    when(kafkaRecord.key()).thenReturn(expectedKafkaRecordKey);
    when(kafkaRecord.value()).thenReturn(Json.encode(event).getBytes());
    when(kafkaRecord.headers()).thenReturn(headers);

    // when
    Future<String> future = dataImportKafkaHandler.handle(kafkaRecord);

    // then
    future.onComplete(testContext.succeeding(actualKafkaRecordKey -> testContext.verify(() -> {
      assertEquals(expectedKafkaRecordKey, actualKafkaRecordKey);
      verify(profileSnapshotCacheMock, never()).get(anyString(), any(ConnectionParams.class));
      verify(mockedEventHandler, never()).isEligible(any(DataImportEventPayload.class));
      testContext.completeNow();
    })));
  }

  private List<ConsumerRecord<String, String>> verifyEventPublished(String eventType) {
    String topicToObserve = formatToKafkaTopicName(eventType);
    List<ConsumerRecord<String, String>> observedEvents = observeKafkaEvents(topicToObserve);
    assertEquals(1, observedEvents.size());
    return observedEvents;
  }

  private String formatToKafkaTopicName(String eventType) {
    return KafkaTopicNameHelper.formatTopicName(KAFKA_ENV_ID, getDefaultNameSpace(), TENANT_ID, eventType);
  }

  private Properties getConsumerProperties() {
    Properties consumerProperties = new Properties();
    consumerProperties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafkaContainer.getBootstrapServers());
    consumerProperties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
    consumerProperties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
    consumerProperties.put(ConsumerConfig.GROUP_ID_CONFIG, "test-group");
    consumerProperties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
    return consumerProperties;
  }

  private List<ConsumerRecord<String, String>> observeKafkaEvents(String topic) {
    Properties consumerProperties = getConsumerProperties();
    ConsumerRecords<String, String> records;
    try (KafkaConsumer<String, String> kafkaConsumer = new KafkaConsumer<>(consumerProperties)) {
      kafkaConsumer.subscribe(List.of(topic));
      records = kafkaConsumer.poll(Duration.ofSeconds(20));
    }
    return IteratorUtils.toList(records.iterator());
  }

  @Test
  void shouldProcessAuthorityEventDespiteCancelledJob_DI_INVENTORY_AUTHORITY_CREATED_READY_FOR_POST_PROCESSING(VertxTestContext testContext) {
    // Given: Job is cancelled but event type is DI_INVENTORY_AUTHORITY_CREATED_READY_FOR_POST_PROCESSING
    String cancelledJobId = UUID.randomUUID().toString();
    String expectedRecordId = UUID.randomUUID().toString();
    String expectedChunkId = UUID.randomUUID().toString();
    String expectedUserId = UUID.randomUUID().toString();

    // Setup mock to return true for cancelled job check
    when(cancelledJobsIdsCacheMock.contains(cancelledJobId)).thenReturn(true);

    DataImportEventPayload eventPayload = new DataImportEventPayload()
      .withEventType("DI_INVENTORY_AUTHORITY_CREATED_READY_FOR_POST_PROCESSING")
      .withJobExecutionId(cancelledJobId)
      .withCurrentNode(jobProfileSnapshotWrapper.getChildSnapshotWrappers().getFirst())
      .withTenant(TENANT_ID)
      .withOkapiUrl(OKAPI_URL)
      .withToken(EMPTY)
      .withContext(new HashMap<>(Map.of(
        JOB_PROFILE_SNAPSHOT_ID, jobProfileSnapshotWrapper.getId()
      )));

    Event event = new Event()
      .withEventType("DI_INVENTORY_AUTHORITY_CREATED_READY_FOR_POST_PROCESSING")
      .withId(UUID.randomUUID().toString())
      .withEventPayload(Json.encode(eventPayload));

    List<KafkaHeader> headers = List.of(
      new KafkaHeaderImpl(RECORD_ID, expectedRecordId),
      new KafkaHeaderImpl(CHUNK_ID, expectedChunkId),
      new KafkaHeaderImpl(USER_ID, expectedUserId),
      new KafkaHeaderImpl(JOB_EXECUTION_ID, cancelledJobId)
    );

    KafkaConsumerRecord<String, byte[]> kafkaRecord = mock(KafkaConsumerRecord.class);
    when(kafkaRecord.headers()).thenReturn(headers);
    when(kafkaRecord.value()).thenReturn(Json.encode(event).getBytes());

    // When: Process the authority event
    Future<String> future = dataImportKafkaHandler.handle(kafkaRecord);

    // Then: Event should be processed despite cancelled job
    future.onComplete(testContext.succeeding(v -> testContext.verify(() -> {
      ArgumentCaptor<DataImportEventPayload> payloadCaptor = ArgumentCaptor.forClass(DataImportEventPayload.class);
      verify(mockedEventHandler).handle(payloadCaptor.capture());
      DataImportEventPayload payload = payloadCaptor.getValue();
      assertEquals(expectedRecordId, payload.getContext().get(RECORD_ID));
      assertEquals(expectedChunkId, payload.getContext().get(CHUNK_ID));
      assertEquals(expectedUserId, payload.getContext().get(USER_ID));
      testContext.completeNow();
    })));
  }

  @DisplayName("should fail future and publish DI_ERROR event when job profile snapshot is not found")
  @Test
  void shouldFailFutureAndPublishDiError_whenSnapshotIsNotFound(VertxTestContext testContext) {
    // given
    when(profileSnapshotCacheMock.get(anyString(), any(ConnectionParams.class)))
      .thenReturn(Future.failedFuture(new ProfileSnapshotNotFoundException("not found")));

    DataImportEventPayload eventPayload = new DataImportEventPayload()
      .withEventType(DI_SRS_MARC_BIB_RECORD_MATCHED.value())
      .withJobExecutionId(UUID.randomUUID().toString())
      .withCurrentNode(jobProfileSnapshotWrapper.getChildSnapshotWrappers().getFirst())
      .withTenant(TENANT_ID)
      .withOkapiUrl(OKAPI_URL)
      .withToken(EMPTY)
      .withContext(new HashMap<>(Map.of(JOB_PROFILE_SNAPSHOT_ID, jobProfileSnapshotWrapper.getId())));
    Event event = new Event()
      .withEventType(DI_SRS_MARC_BIB_RECORD_MATCHED.value())
      .withId(UUID.randomUUID().toString())
      .withEventPayload(Json.encode(eventPayload));
    List<KafkaHeader> headers = List.of(
      new KafkaHeaderImpl(RECORD_ID, UUID.randomUUID().toString()),
      new KafkaHeaderImpl(CHUNK_ID, UUID.randomUUID().toString()),
      new KafkaHeaderImpl(USER_ID, UUID.randomUUID().toString()));
    KafkaConsumerRecord<String, byte[]> kafkaRecord = mock(KafkaConsumerRecord.class);
    when(kafkaRecord.headers()).thenReturn(headers);
    when(kafkaRecord.value()).thenReturn(Json.encode(event).getBytes());

    // when
    Future<String> future = dataImportKafkaHandler.handle(kafkaRecord);

    // then
    future.onComplete(testContext.failing(error -> testContext.verify(() -> {
      assertThat(error).isInstanceOf(ProfileSnapshotNotFoundException.class);
      verify(mockedEventHandler, never()).handle(any(DataImportEventPayload.class));
      var published = verifyEventPublished(DI_ERROR.value());
      var publishedEvent = Json.decodeValue(published.getFirst().value(), Event.class);
      var publishedPayload = Json.decodeValue(publishedEvent.getEventPayload(), DataImportEventPayload.class);
      assertThat(publishedPayload.getContext()).containsEntry(ERROR, "not found");
      testContext.completeNow();
    })));
  }
}
