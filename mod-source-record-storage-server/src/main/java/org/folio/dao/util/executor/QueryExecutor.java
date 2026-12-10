package org.folio.dao.util.executor;

import io.vertx.core.Future;
import io.vertx.sqlclient.Row;
import io.vertx.sqlclient.RowSet;
import io.vertx.sqlclient.Tuple;
import org.folio.dao.sql.Sql;
import org.jooq.DSLContext;
import org.jooq.Query;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

/**
 * An asynchronous query executor.
 */
public interface QueryExecutor {

  /**
   * Executes a query provided by {@code queryFunction} and returns the result of the execution.
   * The provided {@code queryFunction} receives a {@link DSLContext} to construct the query.
   * The resulting {@link Query} object is then executed asynchronously.
   *
   * @param queryFunction - a function that returns query for execution
   * @return {@link Future} that will be completed with the {@link RowSet} containing the query results,
   *         or failed if the query execution fails.
   */
  Future<RowSet<Row>> execute(Function<DSLContext, Query> queryFunction);

  /**
   * Executes a statement as a prepared query, binding its values.
   *
   * @param sql statement with {@code ?} placeholders and the values to bind
   * @return {@link Future} with the {@link RowSet} of the results
   */
  Future<RowSet<Row>> execute(Sql sql);

  /**
   * Executes one prepared statement once per {@link Tuple} of {@code batch}, in a single batch.
   * The batch must not be empty, Vert.x rejects an empty batch.
   *
   * @param sql   parameterized statement, with the positional {@code $1, $2, ...} placeholders
   * @param batch the bind values of each execution of the statement
   * @return {@link Future} with the {@link RowSet} of the first execution, the results of the following
   *         executions are linked by {@link RowSet#next()}
   */
  Future<RowSet<Row>> executeBatch(String sql, List<Tuple> batch);

  /**
   * Executes the queries provided by {@code queryFunctions} as batches: the queries that render the same SQL
   * are sent together as one batch of their bind values, the others are sent as separate batches in the order
   * of their first appearance.
   *
   * @param queryFunctions functions that return the queries for execution, may be empty
   * @return {@link Future} with the update count of each query, in the order of {@code queryFunctions}
   */
  Future<int[]> executeBatch(List<Function<DSLContext, Query>> queryFunctions);

  /**
   * Executes statements as batches: the statements with the same SQL text are sent together as one batch
   * of their bind values, the others as separate batches, in the order of their first appearance.
   *
   * @param statements statements to execute, may be empty
   * @return {@link Future} with the update count of each statement, in the order of {@code statements}
   */
  default Future<int[]> executeAll(List<Sql> statements) {
    Map<String, List<Integer>> indexesBySql = new LinkedHashMap<>();
    Map<String, List<Tuple>> tuplesBySql = new LinkedHashMap<>();
    for (int i = 0; i < statements.size(); i++) {
      Sql statement = statements.get(i);
      String sql = statement.toPostgres();
      indexesBySql.computeIfAbsent(sql, key -> new ArrayList<>()).add(i);
      tuplesBySql.computeIfAbsent(sql, key -> new ArrayList<>()).add(statement.toTuple());
    }

    int[] updateCounts = new int[statements.size()];
    Future<Void> chain = Future.succeededFuture();
    for (var entry : tuplesBySql.entrySet()) {
      List<Integer> indexes = indexesBySql.get(entry.getKey());
      chain = chain.compose(v -> executeBatch(entry.getKey(), entry.getValue()))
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

}
