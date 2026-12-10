package org.folio.rest.impl;

import static java.lang.String.format;
import static org.folio.rest.jaxrs.model.AsyncMigrationJob.Status.COMPLETED;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;

import io.restassured.RestAssured;
import io.vertx.junit5.VertxTestContext;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import org.folio.HttpStatus;
import org.folio.rest.jaxrs.model.AsyncMigrationJob;
import org.folio.rest.jaxrs.model.AsyncMigrationJobInitRq;
import org.folio.dao.table.AsyncMigrationJobsTable;
import org.folio.rest.persist.Criteria.Criterion;
import org.folio.rest.persist.PostgresClient;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.testcontainers.shaded.org.awaitility.Awaitility;

public class MigrationsJobsApiTest extends AbstractRestVerticleTest {

  static final String MIGRATIONS_JOBS_PATH = "/source-storage/migrations/jobs/";

  @BeforeEach
  void setUpMigrations(VertxTestContext testContext) {
    clearTable(testContext);
  }

  @Test
  void shouldExecuteAsyncMigration() {
    AsyncMigrationJobInitRq migrationInitDto = new AsyncMigrationJobInitRq()
      .withMigrations(List.of("marcIndexersVersionMigration"));

    AsyncMigrationJob migrationJob = RestAssured.given()
      .spec(spec)
      .body(migrationInitDto)
      .when()
      .post(MIGRATIONS_JOBS_PATH)
      .then()
      .statusCode(HttpStatus.SC_ACCEPTED)
      .body("id", notNullValue())
      .body("migrations", contains(migrationInitDto.getMigrations().toArray()))
      .body("status", is(AsyncMigrationJob.Status.IN_PROGRESS.value()))
      .body("startedDate", notNullValue())
      .extract().body().as(AsyncMigrationJob.class);

    Awaitility.await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
      RestAssured.given()
      .spec(spec)
      .when()
      .get(MIGRATIONS_JOBS_PATH + migrationJob.getId())
      .then()
      .statusCode(HttpStatus.SC_OK)
      .body("id", is(migrationJob.getId()))
      .body("status", is(COMPLETED.value()))
      .body("completedDate", notNullValue());
    });
  }

  @Test
  void shouldReturnNotFoundOnGetByIdIfJobDoesNotExist() {
    RestAssured.given()
      .spec(spec)
      .when()
      .get(MIGRATIONS_JOBS_PATH + UUID.randomUUID())
      .then()
      .statusCode(HttpStatus.SC_NOT_FOUND);
  }

  @Test
  void shouldReturnBadRequestOnPostIfSpecifiedMigrationIsNotSupported() {
    AsyncMigrationJobInitRq migrationInitDto = new AsyncMigrationJobInitRq()
      .withMigrations(List.of("unsupportedMigrationName"));

    RestAssured.given()
      .spec(spec)
      .body(migrationInitDto)
      .when()
      .post(MIGRATIONS_JOBS_PATH)
      .then()
      .statusCode(HttpStatus.SC_BAD_REQUEST)
      .body(is(format("Specified migrations are not supported. Migrations: %s", migrationInitDto.getMigrations())));
  }

  @Test
  @Disabled("investigate why test is not passing on CI")
  void shouldReturnBadRequestOnPostIfOtherMigrationJobInProgress() {
    AsyncMigrationJobInitRq migrationInitDto = new AsyncMigrationJobInitRq()
      .withMigrations(List.of("marcIndexersVersionMigration"));

    String runningJobId = RestAssured.given()
      .spec(spec)
      .body(migrationInitDto)
      .when()
      .post(MIGRATIONS_JOBS_PATH)
      .then()
      .statusCode(HttpStatus.SC_ACCEPTED)
      .body("status", is(AsyncMigrationJob.Status.IN_PROGRESS.value()))
      .extract().body().as(AsyncMigrationJob.class).getId();

    RestAssured.given()
      .spec(spec)
      .body(migrationInitDto)
      .when()
      .post(MIGRATIONS_JOBS_PATH)
      .then()
      .statusCode(HttpStatus.SC_CONFLICT)
      .body(is(format("Failed to initiate migration job, because migration job with id '%s' already in progress", runningJobId)));

    Awaitility.await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
      RestAssured.given()
        .spec(spec)
        .when()
        .get(MIGRATIONS_JOBS_PATH + runningJobId)
        .then()
        .statusCode(HttpStatus.SC_OK)
        .body("id", is(runningJobId))
        .body("status", is(COMPLETED.value()));
    });
  }

  private void clearTable(VertxTestContext testContext) {
    PostgresClient pgClient = PostgresClient.getInstance(vertx.getDelegate(), TENANT_ID);
    pgClient.delete(AsyncMigrationJobsTable.TABLE, new Criterion(), ar -> {
      if (ar.failed()) {
        testContext.failNow(ar.cause());
      } else {
        testContext.completeNow();
      }
    });
  }

}
