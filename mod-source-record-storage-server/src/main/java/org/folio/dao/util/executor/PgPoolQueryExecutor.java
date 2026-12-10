package org.folio.dao.util.executor;

import io.vertx.core.Context;
import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import io.vertx.core.VertxException;
import io.vertx.sqlclient.DatabaseException;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.Row;
import io.vertx.sqlclient.RowSet;
import io.vertx.sqlclient.SqlConnection;
import io.vertx.sqlclient.Tuple;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.folio.dao.sql.Sql;
import org.jooq.DSLContext;
import org.jooq.Query;
import org.jooq.SQLDialect;
import org.jooq.conf.ParamType;
import org.jooq.conf.Settings;
import org.jooq.impl.DSL;

import java.nio.channels.ClosedChannelException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * A query executor that uses {@link Pool} connection pool to execute queries.
 * The executor provides built-in retry functionality for transactional operations
 * based on a configurable number of retries ({@link #numRetries}) and delay ({@link #retryDelay}),
 * specifically for exceptions like {@link VertxException}, {@link ClosedChannelException}.
 * Errors reported by the database itself ({@link DatabaseException}) are not retried:
 * they are caused by the query or the data, and fail again on every attempt.
 */
public class PgPoolQueryExecutor implements QueryExecutor {

  private static final Logger LOGGER = LogManager.getLogger();

  private static final DSLContext dslContext = DSL.using(SQLDialect.POSTGRES, new Settings()
    .withParamType(ParamType.NAMED)
    .withRenderNamedParamPrefix("$"));

  private final Pool pool;
  private final int numRetries;
  private final long retryDelay;

  public PgPoolQueryExecutor(Pool pool, int numRetries, long retryDelay) {
    this.pool = pool;
    this.numRetries = numRetries;
    this.retryDelay = retryDelay;
  }

  @Override
  public Future<RowSet<Row>> execute(Function<DSLContext, Query> queryFunction) {
    Query query = queryFunction.apply(dslContext);
    return pool.preparedQuery(query.getSQL())
      .execute(Tuple.from(query.getBindValues()));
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

  @Override
  public Future<int[]> executeBatch(List<Function<DSLContext, Query>> queryFunctions) {
    return executeBatches(queryFunctions, this::executeBatch);
  }

  /**
   * Executes the specified {@code action} within a transaction.
   *
   * @param action the action to execute within the transaction
   * @param <R>    the type of the result of the action
   * @return {@link Future} with the result of the transaction execution
   */
  public <R> Future<R> transaction(Function<QueryExecutor, Future<R>> action) {
    return retryOf(
      () -> pool.withTransaction(connection -> action.apply(new TransactionBoundQueryExecutor(connection))),
      numRetries);
  }

  /**
   * Renders the queries, groups the ones that render the same SQL and runs each group with {@code batchRunner}.
   */
  private static Future<int[]> executeBatches(List<Function<DSLContext, Query>> queryFunctions,
                                              BiFunction<String, List<Tuple>, Future<RowSet<Row>>> batchRunner) {
    Map<String, List<Integer>> indexesBySql = new LinkedHashMap<>();
    Map<String, List<Tuple>> tuplesBySql = new LinkedHashMap<>();
    for (int i = 0; i < queryFunctions.size(); i++) {
      Query query = queryFunctions.get(i).apply(dslContext);
      indexesBySql.computeIfAbsent(query.getSQL(), sql -> new ArrayList<>()).add(i);
      tuplesBySql.computeIfAbsent(query.getSQL(), sql -> new ArrayList<>()).add(Tuple.from(query.getBindValues()));
    }

    int[] updateCounts = new int[queryFunctions.size()];
    Future<Void> chain = Future.succeededFuture();
    for (var entry : tuplesBySql.entrySet()) {
      List<Integer> indexes = indexesBySql.get(entry.getKey());
      chain = chain.compose(v -> batchRunner.apply(entry.getKey(), entry.getValue()))
        .map(rowSet -> {
          var current = rowSet;
          for (int index : indexes) {
            updateCounts[index] = current.rowCount();
            current = current.next();
          }
          return null;
        });
    }
    return chain.map(v -> updateCounts);
  }

  /**
   * Helper method for retrying operations. Introduces
   * a delay and recursively retries in case of specific exceptions.
   *
   * @param supplier the operation to retry
   * @param times    the number of times to retry
   * @return the result of the operation
   */
  @SuppressWarnings("squid:S5738")
  private <U> Future<U> retryOf(Supplier<Future<U>> supplier, int times) {
    if (times <= 0) {
      return supplier.get();
    }

    return supplier.get().recover(err -> {
      if (isRetryable(err)) {

        Promise<U> promise = Promise.promise();
        Context currentContext = Vertx.currentContext();
        if (currentContext == null) { // don't introduce a delay
          LOGGER.error("Execution error during proxied call. Retrying...", err);
          return retryOf(supplier, times - 1);
        } else {
          Vertx vertx = currentContext.owner();
          LOGGER.error("Execution error during proxied call. Retry in {}ms...", retryDelay, err);
          vertx.setTimer(retryDelay, timerId ->  // Introduce a delay
            retryOf(supplier, times - 1).onComplete(promise) // Recursively call retryOf and pass on the result
          );
          return promise.future();
        }
      }

      return Future.failedFuture(err);
    });
  }

  private static boolean isRetryable(Throwable err) {
    return (err instanceof VertxException && !(err instanceof DatabaseException))
      || err instanceof ClosedChannelException;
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
    public Future<RowSet<Row>> execute(Function<DSLContext, Query> queryFunction) {
      Query query = queryFunction.apply(dslContext);
      return connection.preparedQuery(query.getSQL())
        .execute(Tuple.from(query.getBindValues()));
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

    @Override
    public Future<int[]> executeBatch(List<Function<DSLContext, Query>> queryFunctions) {
      return executeBatches(queryFunctions, this::executeBatch);
    }

  }

}
