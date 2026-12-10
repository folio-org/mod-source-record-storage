package org.folio.dao.util;

import static org.folio.dao.util.RecordDaoUtil.filterRecordByType;
import static org.folio.dao.table.RecordsTable.LEADER_RECORD_STATUS;
import static org.folio.dao.table.RecordsTable.qualified;

import java.io.IOException;
import java.util.Objects;
import io.xlate.edi.stream.EDIStreamException;
import org.folio.dao.sql.SqlCondition;

import org.folio.rest.jaxrs.model.Record;

/**
 * Enum used to distingush table for parsed record and provide implementation
 * for specific funtionality per record type. Used to convert {@link Record} type
 * to parsed record database table.
 * <p>
 * Enum string value must match those of
 * {@link org.folio.rest.jaxrs.model.Record.RecordType}.
 */
public enum RecordType implements ParsedRecordType {

  MARC_BIB("marc_records_lb") {
    @Override
    public void formatRecord(Record record) throws FormatRecordException {
      formatMarcRecord(record);
    }

    @Override
    public void validateRecord(Record record, String parsedContent) throws FormatRecordException {
      validateMarcRecord(parsedContent);
    }

    @Override
    public SqlCondition getSourceRecordImplicitCondition() {
      return filterRecordByType(this.name()).and(SqlCondition.of(qualified(LEADER_RECORD_STATUS) + " IS NOT NULL"));
    }

    @Override
    public SqlCondition getRecordImplicitCondition() {
      return filterRecordByType(this.name());
    }

  },

  MARC_AUTHORITY("marc_records_lb") {
    @Override
    public void formatRecord(Record record) throws FormatRecordException {
      formatMarcRecord(record);
    }

    @Override
    public void validateRecord(Record record, String parsedContent) throws FormatRecordException {
      validateMarcRecord(parsedContent);
    }

    @Override
    public SqlCondition getRecordImplicitCondition() {
      return filterRecordByType(this.name());
    }

    @Override
    public SqlCondition getSourceRecordImplicitCondition() {
      return filterRecordByType(this.name()).and(SqlCondition.of(qualified(LEADER_RECORD_STATUS) + " IS NOT NULL"));
    }

  },

  MARC_HOLDING("marc_records_lb") {
    @Override
    public void formatRecord(Record record) throws FormatRecordException {
      formatMarcRecord(record);
    }

    @Override
    public void validateRecord(Record record, String parsedContent) throws FormatRecordException {
      validateMarcRecord(parsedContent);
    }

    @Override
    public SqlCondition getRecordImplicitCondition() {
      return filterRecordByType(this.name());
    }

    @Override
    public SqlCondition getSourceRecordImplicitCondition() {
      return filterRecordByType(this.name()).and(SqlCondition.of(qualified(LEADER_RECORD_STATUS) + " IS NOT NULL"));
    }
  },

  EDIFACT("edifact_records_lb") {
    @Override
    public void formatRecord(Record record) throws FormatRecordException {
      // NOTE: formatting EDIFACT raw record
      if (Objects.nonNull(record.getRecordType()) && Objects.nonNull(record.getParsedRecord())
        && Objects.nonNull(record.getRawRecord()) && Objects.nonNull(record.getRawRecord().getContent())) {
        String content = record.getRawRecord().getContent();
        try {
          record.getParsedRecord().setFormattedContent(EdifactUtil.formatEdifact(content));
        } catch (IOException | EDIStreamException e) {
          throw new FormatRecordException(e);
        }
      }
    }

    @Override
    public void validateRecord(Record record, String parsedContent) throws FormatRecordException {
      // NOTE: EDIFACT is checked by reading its raw record, as it is formatted
      if (Objects.nonNull(record.getRawRecord()) && Objects.nonNull(record.getRawRecord().getContent())) {
        try {
          EdifactUtil.validateEdifact(record.getRawRecord().getContent());
        } catch (IOException | EDIStreamException e) {
          throw new FormatRecordException(e);
        }
      }
    }

    @Override
    public SqlCondition getRecordImplicitCondition() {
      return filterRecordByType(this.name());
    }

    @Override
    public SqlCondition getSourceRecordImplicitCondition() {
      return filterRecordByType(this.name());
    }

  };

  private String tableName;

  RecordType(String tableName) {
    this.tableName = tableName;
  }

  private static void validateMarcRecord(String parsedContent) throws FormatRecordException {
    if (Objects.isNull(parsedContent)) {
      throw new FormatRecordException("Parsed record has no content");
    }
    try {
      MarcUtil.validateMarcJson(parsedContent);
    } catch (IOException | RuntimeException e) {
      throw new FormatRecordException(e);
    }
  }

  private static void formatMarcRecord(Record record) throws FormatRecordException {
    if (Objects.nonNull(record.getRecordType()) && Objects.nonNull(record.getParsedRecord())
      && Objects.nonNull(record.getParsedRecord().getContent())) {
      String content = ParsedRecordDaoUtil.normalizeContent(record.getParsedRecord());
      try {
        record.getParsedRecord().setFormattedContent(MarcUtil.marcJsonToTxtMarc(content));
      } catch (IOException e) {
        throw new FormatRecordException(e);
      }
    }
  }

  public String getTableName() {
    return tableName;
  }

}
