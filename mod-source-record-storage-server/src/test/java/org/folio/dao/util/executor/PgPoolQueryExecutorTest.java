package org.folio.dao.util.executor;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import io.vertx.core.Future;
import io.vertx.core.VertxException;
import io.vertx.pgclient.PgException;
import io.vertx.sqlclient.Pool;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class PgPoolQueryExecutorTest {

  private static final int NUM_RETRIES = 2;
  // the tests run outside a Vert.x context, where the executor retries without a delay
  private static final long RETRY_DELAY = 0;

  @Mock
  private Pool pool;

  @DisplayName("should not retry transaction when database reports an error")
  @Test
  void shouldNotRetryTransaction_whenDatabaseReportsError() {
    // arrange
    var dbError = new PgException("null value in column \"content\" violates not-null constraint",
      "ERROR", "23502", null);
    doReturn(Future.failedFuture(dbError)).when(pool).withTransaction(any());
    var executor = new PgPoolQueryExecutor(pool, NUM_RETRIES, RETRY_DELAY);

    // act
    Future<Object> result = executor.transaction(qe -> Future.succeededFuture());

    // assert
    assertThat(result.cause()).isSameAs(dbError);
    verify(pool, times(1)).withTransaction(any());
  }

  @DisplayName("should retry transaction when connection fails")
  @Test
  void shouldRetryTransaction_whenConnectionFails() {
    // arrange
    var connectionError = new VertxException("Connection is closed");
    doReturn(Future.failedFuture(connectionError)).when(pool).withTransaction(any());
    var executor = new PgPoolQueryExecutor(pool, NUM_RETRIES, RETRY_DELAY);

    // act
    Future<Object> result = executor.transaction(qe -> Future.succeededFuture());

    // assert
    assertThat(result.cause()).isSameAs(connectionError);
    verify(pool, times(NUM_RETRIES + 1)).withTransaction(any());
  }
}
