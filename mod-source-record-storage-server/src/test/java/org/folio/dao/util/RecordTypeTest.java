package org.folio.dao.util;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.folio.TestUtil;
import org.folio.rest.jaxrs.model.ParsedRecord;
import org.folio.rest.jaxrs.model.Record;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class RecordTypeTest {

  private static final String PARSED_MARC_RECORD_CONTENT_SAMPLE_PATH = "src/test/resources/parsedMarcRecordContent.sample";

  @DisplayName("should accept a MARC record when its content is MARC json")
  @Test
  void shouldAcceptMarcRecord_whenContentIsMarcJson() {
    // arrange
    String content = TestUtil.readFileFromPath(PARSED_MARC_RECORD_CONTENT_SAMPLE_PATH);

    // act & assert
    assertThatCode(() -> RecordType.MARC_BIB.validateRecord(marcRecord(), content)).doesNotThrowAnyException();
  }

  @DisplayName("should reject a MARC record when its content is not MARC json")
  @Test
  void shouldRejectMarcRecord_whenContentIsNotMarcJson() {
    // act & assert
    assertThatThrownBy(() -> RecordType.MARC_BIB.validateRecord(marcRecord(), "not json"))
      .isInstanceOf(FormatRecordException.class);
  }

  @DisplayName("should reject a MARC record when it has no content")
  @Test
  void shouldRejectMarcRecord_whenContentIsMissing() {
    // act & assert
    assertThatThrownBy(() -> RecordType.MARC_BIB.validateRecord(marcRecord(), null))
      .isInstanceOf(FormatRecordException.class)
      .hasMessage("Parsed record has no content");
  }

  @DisplayName("should not format a MARC record when it is validated")
  @Test
  void shouldNotFormatMarcRecord_whenValidated() throws Exception {
    // arrange
    String content = TestUtil.readFileFromPath(PARSED_MARC_RECORD_CONTENT_SAMPLE_PATH);
    Record marcRecord = marcRecord();

    // act
    RecordType.MARC_BIB.validateRecord(marcRecord, content);

    // assert
    assertThat(marcRecord.getParsedRecord().getFormattedContent()).isNull();
  }

  private static Record marcRecord() {
    return new Record()
      .withRecordType(Record.RecordType.MARC_BIB)
      .withParsedRecord(new ParsedRecord());
  }
}
