package org.folio.dao;

import org.folio.dao.sql.SqlCondition;

/**
 * Lets the tests search with jOOQ conditions that the typed {@link RecordFilter}
 * methods do not offer, such as a creation date range or a deliberately invalid query.
 */
public final class QueryTestUtil {

  private QueryTestUtil() {
  }

  public static RecordFilter recordFilter(SqlCondition condition) {
    return RecordFilter.of(condition);
  }
}
