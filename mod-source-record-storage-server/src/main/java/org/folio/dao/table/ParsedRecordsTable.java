package org.folio.dao.table;

/**
 * Names of the columns of the parsed record tables, {@code marc_records_lb} and {@code edifact_records_lb}:
 * the table of a record type is {@link org.folio.dao.util.RecordType#getTableName()}.
 */
public final class ParsedRecordsTable {

  public static final String ID = "id";
  /**
   * jsonb
   */
  public static final String CONTENT = "content";

  private ParsedRecordsTable() {
  }
}
