package org.folio.dao.util;

import org.folio.rest.jaxrs.model.Record;
import org.folio.dao.sql.SqlCondition;

/**
 * Interface for operations with separate parsed record tables.
 */
public interface ParsedRecordType {

  void formatRecord(Record record) throws FormatRecordException;

  SqlCondition getRecordImplicitCondition();

  SqlCondition getSourceRecordImplicitCondition();

}
