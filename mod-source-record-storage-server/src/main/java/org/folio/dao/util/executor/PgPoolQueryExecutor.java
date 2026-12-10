package org.folio.dao.util.executor;

import io.vertx.core.Context;
import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import io.vertx.core.VertxException;
import io.vertx.pgclient.PgException;
import io.vertx.sqlclient.DatabaseException;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.Row;
import io.vertx.sqlclient.RowSet;
import io.vertx.sqlclient.SqlConnection;
import io.vertx.sqlclient.Tuple;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.folio.dao.sql.Sql;

import java.nio.channels.ClosedChannelException;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * A query executor that uses {@link Pool} connection pool to execute queries.
 * The executor runs a failed transaction again, up to a configurable number of retries ({@link #numRetries})
 * after a delay ({@link #retryDelay}), when the failure is a deadlock, a serialization failure, or a failure
 * of the connection before COMMIT, see {@link #isRetryable(Throwable, boolean)}.
 */
public class PgPoolQueryExecutor implements QueryExecutor {

  private static final Logger LOGGER = LogManager.getLogger();
  /**
   * SQLSTATEs of the conflicts between transactions: deadlock_detected and serialization_failure.
   */
  private static final Set<String> CONFLICT_SQL_STATES = Set.of("40P01", "40001");

  private final Pool pool;
  private final int numRetries;
  private final long retryDelay;

  public PgPoolQueryExecutor(Pool pool, int numRetries, long retryDelay) {
    this.pool = pool;
    this.numRetries = numRetries;
    this.retryDelay = retryDelay;
  }

  @Override
  @SuppressWarnings("resource")
  public Future<RowSet<Row>> execute(Sql sql) {
    return pool.preparedQuery(sql.toPostgres()).execute(sql.toTuple());
  }

  @Override
  public Future<RowSet<Row>> executeBatch(String sql, List<Tuple> batch) {
    return pool.preparedQuery(sql).executeBatch(batch);
  }

  /**
   * Executes the specified {@code action} within a transaction, and runs the transaction again when it fails
   * with an error that a new attempt may not have, see {@link #isRetryable(Throwable, boolean)}.
   *
   * @param action the action to execute within the transaction
   * @param <R>    the type of the result of the action
   * @return {@link Future} with the result of the transaction execution
   */
  public <R> Future<R> transaction(Function<QueryExecutor, Future<R>> action) {
    return transaction(action, numRetries);
  }

  private <R> Future<R> transaction(Function<QueryExecutor, Future<R>> action, int retriesLeft) {
    var actionCompleted = new AtomicBoolean();
    return pool.<R>withTransaction(connection -> action.apply(new TransactionBoundQueryExecutor(connection))
        .onSuccess(result -> actionCompleted.set(true)))
      .recover(err -> retriesLeft > 0 && isRetryable(err, actionCompleted.get())
        ? retryLater(() -> transaction(action, retriesLeft - 1), err)
        : Future.failedFuture(err));
  }

  /**
   * Runs the retry after {@link #retryDelay}, or at once when there is no Vert.x context to set a timer on.
   */
  private <R> Future<R> retryLater(Supplier<Future<R>> retry, Throwable err) {
    Context currentContext = Vertx.currentContext();
    if (currentContext == null) {
      LOGGER.error("Execution error during proxied call. Retrying...", err);
      return retry.get();
    }
    LOGGER.error("Execution error during proxied call. Retry in {}ms...", retryDelay, err);
    Promise<R> promise = Promise.promise();
    currentContext.owner().setTimer(retryDelay, timerId -> retry.get().onComplete(promise));
    return promise.future();
  }

  /**
   * Whether a failed transaction is run again:
   * <ul>
   *   <li>an error of the database is retried only when the database rolled the transaction back for a conflict
   *   with another one, a deadlock or a serialization failure, which a new attempt may not have; other errors of
   *   the database are caused by the query or the data, and fail again on every attempt;</li>
   *   <li>a failure of the connection is retried, unless the action of the transaction had completed: the
   *   connection then failed during COMMIT, and the transaction may have been committed, so it is not run
   *   again.</li>
   * </ul>
   *
   * @param actionCompleted whether the action of the transaction completed before the error
   */
  static boolean isRetryable(Throwable err, boolean actionCompleted) {
    if (err instanceof DatabaseException) {
      return err instanceof PgException pgException && CONFLICT_SQL_STATES.contains(pgException.getSqlState());
    }
    if (actionCompleted) {
      return false;
    }
    return err instanceof VertxException || err instanceof ClosedChannelException;
  }

  /**
   * A query executor that is bound to a specific transaction.
   */
  private static class TransactionBoundQueryExecutor implements QueryExecutor {

    private final SqlConnection connection;

    private TransactionBoundQueryExecutor(SqlConnection connection) {
      this.connection = connection;
    }

    @Override
    @SuppressWarnings("resource")
    public Future<RowSet<Row>> execute(Sql sql) {
      return connection.preparedQuery(sql.toPostgres()).execute(sql.toTuple());
    }

    @Override
    @SuppressWarnings("resource")
    public Future<RowSet<Row>> executeBatch(String sql, List<Tuple> batch) {
      return connection.preparedQuery(sql).executeBatch(batch);
    }

  }

}
