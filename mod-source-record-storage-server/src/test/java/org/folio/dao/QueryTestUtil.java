package org.folio.dao;

import org.jooq.Condition;

/**
 * Lets the tests search with jOOQ conditions that the typed {@link RecordFilter}
 * methods do not offer, such as a creation date range or a deliberately invalid query.
 */
public final class QueryTestUtil {

  private QueryTestUtil() {
  }

  public static RecordFilter recordFilter(Condition condition) {
    return RecordFilter.of(condition);
  }
}
