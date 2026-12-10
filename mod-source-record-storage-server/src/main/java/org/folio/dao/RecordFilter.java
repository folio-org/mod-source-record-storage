package org.folio.dao;

import static org.folio.dao.util.RecordDaoUtil.filterRecordByDeleted;
import static org.folio.dao.util.RecordDaoUtil.filterRecordByExternalHrid;
import static org.folio.dao.util.RecordDaoUtil.filterRecordByExternalId;
import static org.folio.dao.util.RecordDaoUtil.filterRecordByLeaderRecordStatus;
import static org.folio.dao.util.RecordDaoUtil.filterRecordByMultipleIds;
import static org.folio.dao.util.RecordDaoUtil.filterRecordByNotSnapshotId;
import static org.folio.dao.util.RecordDaoUtil.filterRecordByRecordId;
import static org.folio.dao.util.RecordDaoUtil.filterRecordBySnapshotId;
import static org.folio.dao.util.RecordDaoUtil.filterRecordByState;
import static org.folio.dao.util.RecordDaoUtil.filterRecordBySuppressFromDiscovery;
import static org.folio.dao.util.RecordDaoUtil.filterRecordByUpdatedDateRange;

import java.util.Date;
import java.util.List;
import org.folio.dao.sql.SqlCondition;

/**
 * Immutable filter of the records to search for, used by the services and the REST layer
 * so that they do not build database queries themselves.
 *
 * <p>Start with {@link #all()} and narrow it down: each {@code with*} method returns a new filter that
 * also requires its criterion. A criterion with an empty value (null, empty string or empty list)
 * does not filter anything, except {@link #withDeleted(Boolean)}.
 */
public final class RecordFilter {

  private static final RecordFilter ALL = new RecordFilter(SqlCondition.none());

  private final SqlCondition condition;

  private RecordFilter(SqlCondition condition) {
    this.condition = condition;
  }

  /**
   * @return filter that matches every record
   */
  public static RecordFilter all() {
    return ALL;
  }

  /**
   * @param recordId matched id of the record
   */
  public RecordFilter withRecordId(String recordId) {
    return and(filterRecordByRecordId(recordId));
  }

  /**
   * @param ids ids of the records, any of which matches
   */
  public RecordFilter withIds(List<String> ids) {
    return and(filterRecordByMultipleIds(ids));
  }

  public RecordFilter withSnapshotId(String snapshotId) {
    return and(filterRecordBySnapshotId(snapshotId));
  }

  /**
   * @param snapshotId snapshot id that the records must not belong to
   */
  public RecordFilter withoutSnapshotId(String snapshotId) {
    return and(filterRecordByNotSnapshotId(snapshotId));
  }

  public RecordFilter withExternalId(String externalId) {
    return and(filterRecordByExternalId(externalId));
  }

  public RecordFilter withExternalHrid(String externalHrid) {
    return and(filterRecordByExternalHrid(externalHrid));
  }

  /**
   * @param state record state, one of {@link org.folio.rest.jaxrs.model.Record.State} values
   */
  public RecordFilter withState(String state) {
    return and(filterRecordByState(state));
  }

  public RecordFilter withSuppressFromDiscovery(Boolean suppressFromDiscovery) {
    return and(filterRecordBySuppressFromDiscovery(suppressFromDiscovery));
  }

  /**
   * @param deleted {@code true}: the records in ACTUAL or DELETED state, or ACTUAL with a deleted leader record status;
   *                {@code false}: the records in ACTUAL state;
   *                {@code null}: the records in ACTUAL or DELETED state, so not OLD ones
   */
  public RecordFilter withDeleted(Boolean deleted) {
    return and(filterRecordByDeleted(deleted));
  }

  public RecordFilter withLeaderRecordStatus(String leaderRecordStatus) {
    return and(filterRecordByLeaderRecordStatus(leaderRecordStatus));
  }

  /**
   * @param updatedAfter  earliest update date, inclusive, may be null
   * @param updatedBefore latest update date, inclusive, may be null
   */
  public RecordFilter withUpdatedDateRange(Date updatedAfter, Date updatedBefore) {
    return and(filterRecordByUpdatedDateRange(updatedAfter, updatedBefore));
  }

  /**
   * Wraps a jOOQ condition: for the DAO layer only, the services use the typed {@code with*} methods.
   */
  static RecordFilter of(SqlCondition condition) {
    return new RecordFilter(condition);
  }

  SqlCondition toCondition() {
    return condition;
  }

  private RecordFilter and(SqlCondition other) {
    return new RecordFilter(condition.and(other));
  }
}
