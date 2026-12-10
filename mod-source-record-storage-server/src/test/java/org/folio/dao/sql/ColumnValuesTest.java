package org.folio.dao.sql;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Arrays;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class ColumnValuesTest {

  @DisplayName("should leave out columns set to null when skipping nulls")
  @Test
  void shouldLeaveOutNullColumns_whenSkippingNulls() {
    // act
    var values = ColumnValues.skippingNulls()
      .set("a", 1)
      .set("b", null)
      .set("c", null, "some_type");

    // assert
    assertThat(values.columns()).containsExactly("a");
  }

  @DisplayName("should write columns set to null when keeping nulls")
  @Test
  void shouldWriteNullColumns_whenKeepingNulls() {
    // act
    var values = ColumnValues.withNulls()
      .set("a", 1)
      .set("b", null);

    // assert
    assertThat(values.toValuesRow().toPostgres()).isEqualTo("($1, $2)");
    assertThat(values.toValuesRow().params()).containsExactly(1, null);
  }

  @DisplayName("should cast the placeholder when a column has a sql type")
  @Test
  void shouldCastPlaceholder_whenColumnHasSqlType() {
    // act
    var insert = ColumnValues.withNulls()
      .set("id", 1)
      .set("status", "ACTUAL", "record_state")
      .toInsert("t");

    // assert
    assertThat(insert.toPostgres()).isEqualTo("INSERT INTO t (\"id\", \"status\") VALUES ($1, $2::record_state)");
    assertThat(insert.params()).containsExactly(1, "ACTUAL");
  }

  @DisplayName("should update every column but the key to the inserted values when an upsert conflicts")
  @Test
  void shouldUpdateEveryColumnButKeyToInsertedValues_whenUpsertConflicts() {
    // act
    var upsert = ColumnValues.withNulls()
      .set("id", 1)
      .set("order", 2)
      .toUpsert("t", "id");

    // assert
    assertThat(upsert.toPostgres()).isEqualTo(
      "INSERT INTO t (\"id\", \"order\") VALUES ($1, $2) ON CONFLICT (\"id\") DO UPDATE SET \"order\" = $3");
    assertThat(upsert.params()).containsExactly(1, 2, 2);
  }

  @DisplayName("should set the key to itself when the key is the only column of an upsert")
  @Test
  void shouldSetKeyToItself_whenKeyIsOnlyColumnOfUpsert() {
    // act
    var upsert = ColumnValues.withNulls()
      .set("id", 1)
      .toUpsert("t", "id");

    // assert
    assertThat(upsert.toPostgres()).endsWith("ON CONFLICT (\"id\") DO UPDATE SET \"id\" = $2");
  }

  @DisplayName("should bind assignments before the condition when an update is rendered")
  @Test
  void shouldBindAssignmentsBeforeCondition_whenUpdateIsRendered() {
    // act
    var update = ColumnValues.withNulls()
      .set("a", "x")
      .set("b", null)
      .toUpdate("t", SqlCondition.of("id = ?", 7));

    // assert
    assertThat(update.toPostgres()).isEqualTo("UPDATE t SET \"a\" = $1, \"b\" = $2 WHERE id = $3");
    assertThat(update.params()).containsExactlyElementsOf(Arrays.asList("x", null, 7));
  }
}
