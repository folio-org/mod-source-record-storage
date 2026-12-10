package org.folio.dao;

import static org.folio.dao.util.RecordDaoUtil.toRecordOrderFields;

import java.util.List;
import org.jooq.OrderField;

/**
 * Immutable sort order of the records to search for, used by the services and the REST layer
 * so that they do not build database queries themselves.
 */
public final class RecordSort {

  private static final RecordSort UNSORTED = new RecordSort(List.of());

  private final List<OrderField<?>> orderFields;

  private RecordSort(List<OrderField<?>> orderFields) {
    this.orderFields = orderFields;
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
    return new RecordSort(toRecordOrderFields(orderBy, forOffset));
  }

  @SuppressWarnings("squid:S1452")
  List<OrderField<?>> toOrderFields() {
    return orderFields;
  }
}
