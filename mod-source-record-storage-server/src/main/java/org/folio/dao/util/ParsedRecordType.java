package org.folio.dao.util;

import org.folio.dao.sql.SqlCondition;
import org.folio.rest.jaxrs.model.Record;

/**
 * Interface for operations with separate parsed record tables.
 */
public interface ParsedRecordType {

  /**
   * Sets the formatted content of the parsed record: the text form of the record, for display.
   */
  void formatRecord(Record rec) throws FormatRecordException;

  /**
   * Checks that the record can be read as this type, without formatting it: done before a parsed record is
   * written, so that a record that cannot be read is saved as an error record.
   *
   * @param rec  the record, for the types that check its raw record
   * @param parsedContent the content of the parsed record as JSON text, may be null
   * @throws FormatRecordException when the record cannot be read
   */
  void validateRecord(Record rec, String parsedContent) throws FormatRecordException;

  SqlCondition getRecordImplicitCondition();

  SqlCondition getSourceRecordImplicitCondition();
}
