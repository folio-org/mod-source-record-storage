package org.folio.dao.sql;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class SqlTest {

  @DisplayName("should number placeholders in order when pieces are appended")
  @Test
  void shouldNumberPlaceholdersInOrder_whenPiecesAreAppended() {
    // arrange
    var sql = Sql.of("SELECT * FROM t WHERE a = ?", 1)
      .append(" AND b = ?", "x")
      .append(Sql.of(" LIMIT ?", 10));

    // act
    var postgres = sql.toPostgres();

    // assert
    assertThat(postgres).isEqualTo("SELECT * FROM t WHERE a = $1 AND b = $2 LIMIT $3");
    assertThat(sql.params()).containsExactly(1, "x", 10);
  }

  @DisplayName("should keep question marks when they are inside literals or quoted identifiers")
  @Test
  void shouldKeepQuestionMarks_whenInsideLiteralsOrQuotedIdentifiers() {
    // arrange
    var sql = Sql.of("SELECT '?' AS \"what?\" FROM t WHERE a = ?", 1);

    // act
    var postgres = sql.toPostgres();

    // assert
    assertThat(postgres).isEqualTo("SELECT '?' AS \"what?\" FROM t WHERE a = $1");
  }

  @DisplayName("should join pieces with their values when joined with a separator")
  @Test
  void shouldJoinPiecesWithTheirValues_whenJoinedWithSeparator() {
    // act
    var sql = Sql.join(", ", List.of(Sql.of("(?, ?)", 1, 2), Sql.of("(?, ?)", 3, 4)));

    // assert
    assertThat(sql.toPostgres()).isEqualTo("($1, $2), ($3, $4)");
    assertThat(sql.params()).containsExactly(1, 2, 3, 4);
  }

  @DisplayName("should reject SQL when placeholders and values differ in number")
  @Test
  void shouldRejectSql_whenPlaceholdersAndValuesDifferInNumber() {
    // act + assert
    assertThatThrownBy(() -> Sql.of("a = ? AND b = ?", 1))
      .isInstanceOf(IllegalArgumentException.class)
      .hasMessageContaining("2 placeholders but 1 values");
  }

  @DisplayName("should bind null when a value is null")
  @Test
  void shouldBindNull_whenValueIsNull() {
    // act
    var tuple = Sql.of("a = ?", (Object) null).toTuple();

    // assert
    assertThat(tuple.size()).isEqualTo(1);
    assertThat(tuple.getValue(0)).isNull();
  }

  @DisplayName("should double a double quote when an identifier is quoted")
  @Test
  void shouldDoubleDoubleQuote_whenIdentifierIsQuoted() {
    // act
    var quoted = Sql.quote("a\"b");

    // assert
    assertThat(quoted).isEqualTo("\"a\"\"b\"");
  }

  @DisplayName("should quote table and column when a column is qualified")
  @Test
  void shouldQuoteTableAndColumn_whenColumnIsQualified() {
    // act
    var column = Sql.column("records_lb", "order");

    // assert
    assertThat(column).isEqualTo("\"records_lb\".\"order\"");
  }
}
