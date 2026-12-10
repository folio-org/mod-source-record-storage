package org.folio.dao.sql;

import static com.google.common.base.CaseFormat.LOWER_CAMEL;
import static com.google.common.base.CaseFormat.LOWER_UNDERSCORE;
import static java.lang.String.format;

import java.util.Arrays;
import java.util.List;
import java.util.Set;
import javax.ws.rs.BadRequestException;

/**
 * Immutable SQL {@code ORDER BY} clause. Its columns come from an allow-list of the table's columns,
 * so the API's {@code orderBy} values never reach the SQL text unchecked.
 */
public final class OrderBy {

  private static final OrderBy NONE = new OrderBy(List.of());
  private static final String COMMA = ",";
  private static final String DEFAULT_DIRECTION = "DEFAULT";
  private static final Set<String> DIRECTIONS = Set.of("ASC", "DESC", DEFAULT_DIRECTION);

  private final List<String> terms;

  private OrderBy(List<String> terms) {
    this.terms = terms;
  }

  public static OrderBy none() {
    return NONE;
  }

  /**
   * @param terms trusted SQL sort terms, such as {@code "id ASC"}
   */
  public static OrderBy of(String... terms) {
    return new OrderBy(List.of(terms));
  }

  /**
   * Parses the {@code orderBy} values of the API, such as {@code order,ASC} or {@code state}: a property in lower
   * camel case, which is the column name in lower snake case, and an optional direction: ASC, DESC or DEFAULT.
   *
   * @param orderBy        order values, may be empty
   * @param allowedColumns the columns of the table that may be sorted by
   * @param forOffset      when {@code orderBy} is empty, sort by {@code idColumn} to make offset paging stable
   * @param idColumn       the id column of the table
   * @throws BadRequestException when a property is not a column of the table, or a direction is unknown
   */
  public static OrderBy parse(List<String> orderBy, Set<String> allowedColumns, boolean forOffset, String idColumn) {
    if (forOffset && orderBy.isEmpty()) {
      return of(quote(idColumn) + " ASC");
    }
    return new OrderBy(orderBy.stream()
      .map(order -> order.split(COMMA))
      .map(order -> toTerm(order, allowedColumns))
      .toList());
  }

  public boolean isNone() {
    return terms.isEmpty();
  }

  public List<String> terms() {
    return terms;
  }

  /**
   * @return {@code " ORDER BY <terms>"}, or empty SQL when there is no term
   */
  public Sql toSql() {
    return isNone() ? Sql.empty() : Sql.of(" ORDER BY " + String.join(", ", terms));
  }

  @Override
  public String toString() {
    return String.join(", ", terms);
  }

  private static String toTerm(String[] order, Set<String> allowedColumns) {
    String column = LOWER_CAMEL.to(LOWER_UNDERSCORE, order[0]);
    String direction = order.length > 1 ? order[1] : DEFAULT_DIRECTION;
    if (!allowedColumns.contains(column) || !DIRECTIONS.contains(direction)) {
      throw new BadRequestException(format("Invalid order by %s", String.join(COMMA, Arrays.asList(order))));
    }
    return DEFAULT_DIRECTION.equals(direction) ? quote(column) : quote(column) + " " + direction;
  }

  private static String quote(String identifier) {
    return '"' + identifier + '"';
  }
}
