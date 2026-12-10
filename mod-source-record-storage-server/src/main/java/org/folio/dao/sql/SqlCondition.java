package org.folio.dao.sql;

import java.util.List;

/**
 * Immutable SQL boolean expression with bound values, composable with {@link #and} and {@link #or}.
 *
 * <p>{@link #none()} is the absence of a condition: combined with another condition it yields the other one,
 * and rendered on its own it is {@code TRUE}.
 */
public final class SqlCondition {

  private static final SqlCondition NONE = new SqlCondition(null);
  private static final SqlCondition FALSE = new SqlCondition(Sql.of("FALSE"));

  private final Sql sql;

  private SqlCondition(Sql sql) {
    this.sql = sql;
  }

  /**
   * @param text   boolean SQL expression with one {@code ?} placeholder per value
   * @param params values to bind, in the order of the placeholders
   */
  public static SqlCondition of(String text, Object... params) {
    return new SqlCondition(Sql.of(text, params));
  }

  /**
   * @param text   boolean SQL expression with one {@code ?} placeholder per value
   * @param params values to bind, in the order of the placeholders
   */
  public static SqlCondition of(String text, List<?> params) {
    return new SqlCondition(Sql.of(text, params));
  }

  public static SqlCondition none() {
    return NONE;
  }

  /**
   * @return a condition that no row matches, such as {@code column IN ()} of an empty list
   */
  public static SqlCondition alwaysFalse() {
    return FALSE;
  }

  public boolean isNone() {
    return sql == null;
  }

  public SqlCondition and(SqlCondition other) {
    return combine("AND", other);
  }

  public SqlCondition or(SqlCondition other) {
    return combine("OR", other);
  }

  /**
   * @return the condition as SQL, {@code TRUE} for {@link #none()}
   */
  public Sql toSql() {
    return isNone() ? Sql.of("TRUE") : sql;
  }

  /**
   * @return {@code " WHERE <condition>"}, or empty SQL for {@link #none()}
   */
  public Sql toWhere() {
    return isNone() ? Sql.empty() : Sql.of(" WHERE ").append(sql);
  }

  @Override
  public String toString() {
    return toSql().toString();
  }

  private SqlCondition combine(String operator, SqlCondition other) {
    if (other.isNone()) {
      return this;
    }
    if (isNone()) {
      return other;
    }
    return new SqlCondition(Sql.of("(").append(sql).append(") " + operator + " (").append(other.sql).append(")"));
  }
}
