package org.folio.dao.sql;

import io.vertx.sqlclient.Tuple;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

/**
 * Immutable piece of SQL: text with {@code ?} placeholders and the values to bind to them, in order.
 *
 * <p>Pieces are composed with {@link #append}, and the numbered placeholders that PostgreSQL expects
 * ({@code $1, $2, ...}) are only produced when the statement is complete, by {@link #toPostgres()}.
 * Values are always bound, never written into the text.
 *
 * <p>Every {@code ?} is a placeholder, except in {@code '...'} string literals and {@code "..."} quoted
 * identifiers. The text must not contain the jsonb operators {@code ?}, {@code ?|} and {@code ?&}
 * (use {@code jsonb_exists}, {@code jsonb_exists_any} and {@code jsonb_exists_all}), nor a {@code ?} in a
 * comment, a dollar-quoted string or an {@code E'...'} string with an escaped quote: they would be read as
 * placeholders, or fail the check of the number of values.
 */
public final class Sql {

  private static final Sql EMPTY = new Sql("", List.of());

  private final String text;
  private final List<Object> params;

  private Sql(String text, List<Object> params) {
    this.text = text;
    this.params = params;
  }

  /**
   * @param text   SQL with one {@code ?} placeholder per value
   * @param params values to bind, in the order of the placeholders
   * @throws IllegalArgumentException when the number of placeholders and values differ
   */
  public static Sql of(String text, Object... params) {
    return of(text, Arrays.asList(params));
  }

  /**
   * @param text   SQL with one {@code ?} placeholder per value
   * @param params values to bind, in the order of the placeholders
   * @throws IllegalArgumentException when the number of placeholders and values differ
   */
  public static Sql of(String text, List<?> params) {
    int placeholders = countPlaceholders(text);
    if (placeholders != params.size()) {
      throw new IllegalArgumentException(
        "SQL has " + placeholders + " placeholders but " + params.size() + " values: " + text);
    }
    return new Sql(text, Collections.unmodifiableList(new ArrayList<>(params)));
  }

  public static Sql empty() {
    return EMPTY;
  }

  /**
   * Joins pieces with a separator, such as {@code ", "} for a column list.
   */
  public static Sql join(String separator, List<Sql> parts) {
    var text = new StringBuilder();
    var params = new ArrayList<>();
    for (int i = 0; i < parts.size(); i++) {
      if (i > 0) {
        text.append(separator);
      }
      text.append(parts.get(i).text);
      params.addAll(parts.get(i).params);
    }
    return new Sql(text.toString(), Collections.unmodifiableList(params));
  }

  public Sql append(String text, Object... params) {
    return append(of(text, params));
  }

  public Sql append(Sql other) {
    var combined = new ArrayList<>(params);
    combined.addAll(other.params);
    return new Sql(text + other.text, Collections.unmodifiableList(combined));
  }

  public boolean isEmpty() {
    return text.isBlank();
  }

  public String text() {
    return text;
  }

  public List<Object> params() {
    return params;
  }

  /**
   * @return the text with the {@code ?} placeholders numbered {@code $1, $2, ...}, as PostgreSQL expects
   */
  public String toPostgres() {
    return numberPlaceholders(text).toString();
  }

  public Tuple toTuple() {
    return Tuple.from(new ArrayList<>(params));
  }

  @Override
  public String toString() {
    return text + " " + params;
  }

  /**
   * Quotes an identifier, so that names such as {@code order} are not read as keywords;
   * a double quote in it is doubled. Only for trusted names, such as table and column constants.
   */
  public static String quote(String identifier) {
    return '"' + identifier.replace("\"", "\"\"") + '"';
  }

  /**
   * @return the column qualified with its table or alias, {@code "table"."column"}, as needed in joins
   */
  public static String column(String table, String column) {
    return quote(table) + "." + quote(column);
  }

  private static int countPlaceholders(String text) {
    return numberPlaceholders(text).count;
  }

  /**
   * Replaces each {@code ?} outside string literals and quoted identifiers with {@code $n}.
   */
  private static NumberedText numberPlaceholders(String text) {
    var result = new StringBuilder(text.length() + 16);
    int number = 0;
    boolean inLiteral = false;
    boolean inIdentifier = false;
    for (int i = 0; i < text.length(); i++) {
      char c = text.charAt(i);
      if (c == '\'' && !inIdentifier) {
        inLiteral = !inLiteral;
      } else if (c == '"' && !inLiteral) {
        inIdentifier = !inIdentifier;
      } else if (c == '?' && !inLiteral && !inIdentifier) {
        result.append('$').append(++number);
        continue;
      }
      result.append(c);
    }
    return new NumberedText(result.toString(), number);
  }

  private record NumberedText(String text, int count) {
    @Override
    public String toString() {
      return text;
    }
  }
}
