package org.folio.dao.sql;

import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Date;
import java.util.UUID;
import org.apache.commons.lang3.StringUtils;

/**
 * Conversions of the values of the API models to the values bound to the columns.
 */
public final class SqlValues {

  private SqlValues() {
  }

  /**
   * @param uuid UUID text, may be null or empty
   * @return the UUID, or null when the text is null or empty
   * @throws IllegalArgumentException when the text is not a UUID
   */
  public static UUID uuidOrNull(String uuid) {
    return StringUtils.isNotEmpty(uuid) ? UUID.fromString(uuid) : null;
  }

  /**
   * @param date date, may be null
   * @return the date in UTC, for a {@code timestamptz} column, or null when the date is null
   */
  public static OffsetDateTime toOffsetDateTime(Date date) {
    return date != null ? date.toInstant().atOffset(ZoneOffset.UTC) : null;
  }
}
