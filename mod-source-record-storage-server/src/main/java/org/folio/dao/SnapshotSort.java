package org.folio.dao;

import static org.folio.dao.util.SnapshotDaoUtil.toSnapshotOrderFields;

import java.util.List;
import org.jooq.OrderField;

/**
 * Immutable sort order of the snapshots to search for, used by the services and the REST layer
 * so that they do not build database queries themselves.
 */
public final class SnapshotSort {

  private static final SnapshotSort UNSORTED = new SnapshotSort(List.of());

  private final List<OrderField<?>> orderFields;

  private SnapshotSort(List<OrderField<?>> orderFields) {
    this.orderFields = orderFields;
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
    return new SnapshotSort(toSnapshotOrderFields(orderBy, forOffset));
  }

  @SuppressWarnings("squid:S1452")
  List<OrderField<?>> toOrderFields() {
    return orderFields;
  }
}
