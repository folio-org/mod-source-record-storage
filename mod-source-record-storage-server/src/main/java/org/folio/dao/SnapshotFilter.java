package org.folio.dao;

import static org.folio.dao.util.SnapshotDaoUtil.filterSnapshotByStatus;

import org.jooq.Condition;
import org.jooq.impl.DSL;

/**
 * Immutable filter of the snapshots to search for, used by the services and the REST layer
 * so that they do not build database queries themselves.
 *
 * <p>Start with {@link #all()} and narrow it down: each {@code with*} method returns a new filter that
 * also requires its criterion. A criterion with an empty value does not filter anything.
 */
public final class SnapshotFilter {

  private static final SnapshotFilter ALL = new SnapshotFilter(DSL.noCondition());

  private final Condition condition;

  private SnapshotFilter(Condition condition) {
    this.condition = condition;
  }

  /**
   * @return filter that matches every snapshot
   */
  public static SnapshotFilter all() {
    return ALL;
  }

  /**
   * @param status job execution status, one of {@link org.folio.rest.jaxrs.model.Snapshot.Status} values
   * @throws javax.ws.rs.BadRequestException when the status is unknown
   */
  public SnapshotFilter withStatus(String status) {
    return new SnapshotFilter(condition.and(filterSnapshotByStatus(status)));
  }

  /**
   * Wraps a jOOQ condition: for the DAO layer only, the services use the typed {@code with*} methods.
   */
  static SnapshotFilter of(Condition condition) {
    return new SnapshotFilter(condition);
  }

  Condition toCondition() {
    return condition;
  }
}
