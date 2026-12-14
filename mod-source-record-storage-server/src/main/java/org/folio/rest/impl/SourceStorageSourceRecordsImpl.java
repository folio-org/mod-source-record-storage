package org.folio.rest.impl;

import static java.lang.String.format;

import static org.folio.rest.util.QueryParamUtil.firstNonEmpty;
import static org.folio.rest.util.QueryParamUtil.toExternalIdType;
import static org.folio.rest.util.QueryParamUtil.toRecordState;
import static org.folio.rest.util.QueryParamUtil.toRecordType;

import org.folio.dao.RecordFilter;
import org.folio.dao.RecordSort;
import java.util.Date;
import java.util.List;
import java.util.Map;

import javax.ws.rs.NotFoundException;
import javax.ws.rs.core.Response;

import io.vertx.core.AsyncResult;
import io.vertx.core.Context;
import io.vertx.core.Future;
import io.vertx.core.Handler;
import io.vertx.core.Vertx;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.springframework.beans.factory.annotation.Autowired;

import org.folio.dataimport.util.ExceptionHelper;
import org.folio.rest.jaxrs.model.SourceRecord;
import org.folio.rest.jaxrs.resource.SourceStorageSourceRecords;
import org.folio.rest.tools.utils.TenantTool;
import org.folio.services.RecordService;
import org.folio.spring.SpringContextUtil;

@SuppressWarnings("java:S6813")
public class SourceStorageSourceRecordsImpl implements SourceStorageSourceRecords {

  private static final Logger LOG = LogManager.getLogger();

  private static final String NOT_FOUND_MESSAGE = "%s with id '%s' was not found";

  @Autowired
  private RecordService recordService;

  private final String tenantId;

  public SourceStorageSourceRecordsImpl(Vertx vertx, String tenantId) { //NOSONAR
    SpringContextUtil.autowireDependencies(this, Vertx.currentContext());
    this.tenantId = TenantTool.calculateTenantId(tenantId);
  }

  @Override
  public void getSourceStorageSourceRecords(String recordId, String snapshotId, String externalId, String externalHrid,
                                            String instanceId, String instanceHrid, String holdingsId, String holdingsHrid,
                                            String recordType, Boolean suppressFromDiscovery, Boolean deleted,
                                            String leaderRecordStatus, Date updatedAfter, Date updatedBefore,
                                            List<String> orderBy,  String totalRecords, int offset, int limit, Map<String, String> okapiHeaders,
                                            Handler<AsyncResult<Response>> asyncResultHandler, Context vertxContext) {
    vertxContext.runOnContext(v -> {
      try {
        RecordFilter filter = RecordFilter.all()
          .withRecordId(recordId)
          .withSnapshotId(snapshotId)
          .withExternalId(firstNonEmpty(externalId, instanceId, holdingsId))
          .withExternalHrid(firstNonEmpty(externalHrid, instanceHrid, holdingsHrid))
          .withSuppressFromDiscovery(suppressFromDiscovery)
          .withDeleted(deleted)
          .withLeaderRecordStatus(leaderRecordStatus)
          .withUpdatedDateRange(updatedAfter, updatedBefore);

        boolean forOffset = offset != 0 || limit != 1;
        RecordSort sort = RecordSort.parse(orderBy, forOffset);
        recordService.getSourceRecords(filter, toRecordType(recordType), sort, offset, limit, tenantId)
          .map(GetSourceStorageSourceRecordsResponse::respond200WithApplicationJson)
          .map(Response.class::cast)
          .otherwise(ExceptionHelper::mapExceptionToResponse)
          .onComplete(asyncResultHandler);
      } catch (Exception e) {
        LOG.warn("getSourceStorageSourceRecords:: Failed to get source records", e);
        asyncResultHandler.handle(Future.succeededFuture(ExceptionHelper.mapExceptionToResponse(e)));
      }
    });
  }

  @Override
  public void postSourceStorageSourceRecords(String idType, String recordType, Boolean deleted, Boolean includeShared,
                                             List<String> entity, Map<String, String> okapiHeaders,
                                             Handler<AsyncResult<Response>> asyncResultHandler, Context vertxContext) {
    vertxContext.runOnContext(v -> {
      try {
        recordService.getSourceRecords(entity, toExternalIdType(idType), toRecordType(recordType), deleted, includeShared, okapiHeaders)
          .map(GetSourceStorageSourceRecordsResponse::respond200WithApplicationJson)
          .map(Response.class::cast)
          .otherwise(ExceptionHelper::mapExceptionToResponse)
          .onComplete(asyncResultHandler);
      } catch (Exception e) {
        LOG.warn("postSourceStorageSourceRecords:: Failed to get source records", e);
        asyncResultHandler.handle(Future.succeededFuture(ExceptionHelper.mapExceptionToResponse(e)));
      }
    });
  }

  @Override
  public void getSourceStorageSourceRecordsById(String id, String idType, String state, Map<String, String> okapiHeaders, Handler<AsyncResult<Response>> asyncResultHandler, Context vertxContext) {
    vertxContext.runOnContext(v -> {
      try {
        recordService.getSourceRecordById(id, toExternalIdType(idType), toRecordState(state), tenantId)
          .map(optionalSourceRecord -> optionalSourceRecord.orElseThrow(() ->
            new NotFoundException(format(NOT_FOUND_MESSAGE, SourceRecord.class.getSimpleName(), id))))
          .map(GetSourceStorageSourceRecordsByIdResponse::respond200WithApplicationJson)
          .map(Response.class::cast)
          .otherwise(ExceptionHelper::mapExceptionToResponse)
          .onComplete(asyncResultHandler);
      } catch (Exception e) {
        LOG.warn("getSourceStorageSourceRecordsById:: Failed to get source record by id: {}", id, e);
        asyncResultHandler.handle(Future.succeededFuture(ExceptionHelper.mapExceptionToResponse(e)));
      }
    });
  }

}
