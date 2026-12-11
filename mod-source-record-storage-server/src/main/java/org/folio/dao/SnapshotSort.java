package org.folio.dao;

import java.util.List;
import org.folio.dao.sql.OrderBy;
import org.folio.dao.table.SnapshotsTable;

/**
 * Immutable sort order of the snapshots to search for, used by the services and the REST layer
 * so that they do not build database queries themselves.
 */
public final class SnapshotSort {

  private static final SnapshotSort UNSORTED = new SnapshotSort(OrderBy.none());

  private final OrderBy orderBy;

  private SnapshotSort(OrderBy orderBy) {
    this.orderBy = orderBy;
  }

  /**
   * @return no explicit sort order
   */
  public static SnapshotSort unsorted() {
    return UNSORTED;
  }

  /**
   * Parses the {@code orderBy} values of the API, such as {@code processingStartedDate,DESC} or {@code status}:
   * a snapshot property in lower camel case and an optional direction.
   *
   * @param orderBy   order values, may be empty
   * @param forOffset when {@code orderBy} is empty, sort by id to make offset paging stable
   * @return sort order
   * @throws javax.ws.rs.BadRequestException when a property or a direction is unknown
   */
  public static SnapshotSort parse(List<String> orderBy, boolean forOffset) {
    return new SnapshotSort(OrderBy.parse(orderBy, SnapshotsTable.COLUMN_SET, forOffset, SnapshotsTable.ID));
  }

  OrderBy toOrderBy() {
    return orderBy;
  }
}
