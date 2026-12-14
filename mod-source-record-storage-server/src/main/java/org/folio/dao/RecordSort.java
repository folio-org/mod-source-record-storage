package org.folio.dao;

import java.util.List;
import org.folio.dao.sql.OrderBy;
import org.folio.dao.table.RecordsTable;

/**
 * Immutable sort order of the records to search for, used by the services and the REST layer
 * so that they do not build database queries themselves.
 */
public final class RecordSort {

  private static final RecordSort UNSORTED = new RecordSort(OrderBy.none());

  private final OrderBy orderBy;

  private RecordSort(OrderBy orderBy) {
    this.orderBy = orderBy;
  }

  /**
   * @return no explicit sort order
   */
  public static RecordSort unsorted() {
    return UNSORTED;
  }

  /**
   * Parses the {@code orderBy} values of the API, such as {@code order,ASC} or {@code state}: a record property
   * in lower camel case and an optional direction.
   *
   * @param orderBy   order values, may be empty
   * @param forOffset when {@code orderBy} is empty, sort by id to make offset paging stable
   * @return sort order
   * @throws javax.ws.rs.BadRequestException when a property or a direction is unknown
   */
  public static RecordSort parse(List<String> orderBy, boolean forOffset) {
    return new RecordSort(
      OrderBy.parse(orderBy, RecordsTable.COLUMN_SET, forOffset, RecordsTable.ID, RecordsTable.TABLE));
  }

  OrderBy toOrderBy() {
    return orderBy;
  }
}
