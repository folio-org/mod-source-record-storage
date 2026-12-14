package org.folio.services;

import org.folio.dao.SnapshotFilter;
import org.folio.dao.SnapshotSort;
import java.util.Optional;

import org.folio.rest.jaxrs.model.Snapshot;
import org.folio.rest.jaxrs.model.SnapshotCollection;

import io.vertx.core.Future;

public interface SnapshotService {

  /**
   * Searches for {@link Snapshot} by {@link SnapshotFilter} and {@link SnapshotSort}
   * with offset and limit
   *
   * @param filter      filter of the snapshots to search for
   * @param sort        sort order
   * @param offset      starting index in a list of results
   * @param limit       limit of records for pagination
   * @param tenantId    tenant id
   * @return future with {@link SnapshotCollection}
   */
  Future<SnapshotCollection> getSnapshots(SnapshotFilter filter, SnapshotSort sort,
      int offset, int limit, String tenantId);

  /**
   * Searches for {@link Snapshot} by id
   *
   * @param id       Snapshot id
   * @param tenantId tenant id
   * @return future with optional {@link Snapshot}
   */
  Future<Optional<Snapshot>> getSnapshotById(String id, String tenantId);

  /**
   * Saves {@link Snapshot}
   *
   * @param snapshot Snapshot to save
   * @param tenantId tenant id
   * @return future with saved Snapshot
   */
  Future<Snapshot> saveSnapshot(Snapshot snapshot, String tenantId);

  /**
   * Updates {@link Snapshot} with given id
   *
   * @param snapshot Snapshot to update
   * @param tenantId tenant id
   * @return future with updated Snapshot
   */
  Future<Snapshot> updateSnapshot(Snapshot snapshot, String tenantId);

  /**
   * Deletes {@link Snapshot} by id
   *
   * @param id       Snapshot id
   * @param tenantId tenant id
   * @return future with true if succeeded
   */
  Future<Boolean> deleteSnapshot(String id, String tenantId);

  /**
   * Copy {@link Snapshot} to other tenant
   *
   * @param snapshotId       Snapshot id
   * @param sourceTenantId source tenant id
   * @param targetTenantId target tenant id
   * @return future with copied Snapshot
   */
  Future<Snapshot> copySnapshotToOtherTenant(String snapshotId, String sourceTenantId, String targetTenantId);

}
