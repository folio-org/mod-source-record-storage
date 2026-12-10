package org.folio.dao.sql;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Date;
import java.util.UUID;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullAndEmptySource;

class SqlValuesTest {

  @DisplayName("should parse the UUID when the text is a UUID")
  @Test
  void shouldParseUuid_whenTextIsUuid() {
    // arrange
    UUID uuid = UUID.randomUUID();

    // act & assert
    assertThat(SqlValues.uuidOrNull(uuid.toString())).isEqualTo(uuid);
  }

  @DisplayName("should return null when the UUID text is null or empty")
  @ParameterizedTest(name = "text=[{0}]")
  @NullAndEmptySource
  void shouldReturnNull_whenUuidTextIsNullOrEmpty(String text) {
    // act & assert
    assertThat(SqlValues.uuidOrNull(text)).isNull();
  }

  @DisplayName("should convert the date to UTC when a date is given")
  @Test
  void shouldConvertDateToUtc_whenDateIsGiven() {
    // arrange
    Date date = new Date(0);

    // act & assert
    assertThat(SqlValues.toOffsetDateTime(date)).isEqualTo(OffsetDateTime.of(1970, 1, 1, 0, 0, 0, 0, ZoneOffset.UTC));
  }

  @DisplayName("should return null when the date is null")
  @Test
  void shouldReturnNull_whenDateIsNull() {
    // act & assert
    assertThat(SqlValues.toOffsetDateTime(null)).isNull();
  }
}
