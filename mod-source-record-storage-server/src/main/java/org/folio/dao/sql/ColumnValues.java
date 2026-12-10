package org.folio.dao.sql;

import static java.util.stream.Collectors.joining;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Values to write to the columns of one row, in the order they are set, and the INSERT, upsert and UPDATE
 * statements that write them. Column names are trusted constants, values are always bound.
 */
public final class ColumnValues {

  private final Map<String, Sql> values = new LinkedHashMap<>();
  private final boolean skipNulls;

  private ColumnValues(boolean skipNulls) {
    this.skipNulls = skipNulls;
  }

  /**
   * @return values where every column that is set is written, also when its value is null
   */
  public static ColumnValues withNulls() {
    return new ColumnValues(false);
  }

  /**
   * @return values where a column set to null is left out, so that it is not overwritten, like jOOQ's
   *   {@code set(record)}, which writes only the fields that were set
   */
  public static ColumnValues skippingNulls() {
    return new ColumnValues(true);
  }

  /**
   * @param skipNulls whether a column set to null is left out
   * @see #skippingNulls()
   */
  public static ColumnValues of(boolean skipNulls) {
    return new ColumnValues(skipNulls);
  }

  public ColumnValues set(String column, Object value) {
    if (value != null || !skipNulls) {
      values.put(column, Sql.of("?", value));
    }
    return this;
  }

  /**
   * Sets a column of a PostgreSQL enum or other type that a text value must be cast to.
   */
  public ColumnValues set(String column, Object value, String sqlType) {
    if (value != null || !skipNulls) {
      values.put(column, Sql.of("?::" + sqlType, value));
    }
    return this;
  }

  /**
   * Sets a column only when {@code condition} holds.
   */
  public ColumnValues setIf(boolean condition, String column, Object value) {
    return condition ? set(column, value) : this;
  }

  /**
   * Sets a column of a PostgreSQL enum or other type only when {@code condition} holds.
   */
  public ColumnValues setIf(boolean condition, String column, Object value, String sqlType) {
    return condition ? set(column, value, sqlType) : this;
  }

  public boolean isEmpty() {
    return values.isEmpty();
  }

  public Set<String> columns() {
    return values.keySet();
  }

  /**
   * @return {@code (?, ?::type, ...)} with the values bound
   */
  public Sql toValuesRow() {
    return Sql.of("(").append(Sql.join(", ", new ArrayList<>(values.values()))).append(")");
  }

  /**
   * @return {@code INSERT INTO table (columns) VALUES (...)}
   */
  public Sql toInsert(String table) {
    return Sql.of("INSERT INTO " + table + " (" + columnList() + ") VALUES ").append(toValuesRow());
  }

  /**
   * @return {@code INSERT ... ON CONFLICT (key) DO UPDATE SET column = ?, ...} for every set column but the key,
   *   with the same values as the insert, like jOOQ's {@code onDuplicateKeyUpdate().set(record)}; when the key is
   *   the only one, it is set to itself, so that {@code RETURNING} still returns the row.
   *   Not {@code EXCLUDED.column}: that is the row after the BEFORE INSERT triggers, which set the created date
   *   of records and snapshots to now, so an update would overwrite the created date
   */
  public Sql toUpsert(String table, String keyColumn) {
    List<Sql> assignments = values.entrySet().stream()
      .filter(entry -> !entry.getKey().equals(keyColumn) || values.size() == 1)
      .map(entry -> Sql.of(quote(entry.getKey()) + " = ").append(entry.getValue()))
      .toList();
    return toInsert(table)
      .append(" ON CONFLICT (" + quote(keyColumn) + ") DO UPDATE SET ")
      .append(Sql.join(", ", assignments));
  }


  /**
   * @return {@code UPDATE table SET column = ?, ... WHERE condition}
   */
  public Sql toUpdate(String table, SqlCondition where) {
    List<Sql> assignments = values.entrySet().stream()
      .map(entry -> Sql.of(quote(entry.getKey()) + " = ").append(entry.getValue()))
      .toList();
    return Sql.of("UPDATE " + table + " SET ").append(Sql.join(", ", assignments)).append(where.toWhere());
  }

  private String columnList() {
    return values.keySet().stream().map(ColumnValues::quote).collect(joining(", "));
  }

  /**
   * Quotes an identifier, so that column names such as {@code order} are not read as keywords;
   * a double quote in it is doubled.
   */
  public static String quote(String identifier) {
    return '"' + identifier.replace("\"", "\"\"") + '"';
  }
}
