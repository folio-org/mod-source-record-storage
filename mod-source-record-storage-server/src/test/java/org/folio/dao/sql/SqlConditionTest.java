package org.folio.dao.sql;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class SqlConditionTest {

  @DisplayName("should yield the other condition when none is combined with it")
  @Test
  void shouldYieldOtherCondition_whenNoneIsCombinedWithIt() {
    // arrange
    var other = SqlCondition.of("a = ?", 1);

    // act
    var and = SqlCondition.none().and(other);
    var or = other.or(SqlCondition.none());

    // assert
    assertThat(and).isSameAs(other);
    assertThat(or).isSameAs(other);
  }

  @DisplayName("should parenthesize operands when conditions are combined")
  @Test
  void shouldParenthesizeOperands_whenConditionsAreCombined() {
    // act
    var condition = SqlCondition.of("a = ?", 1)
      .or(SqlCondition.of("b = ?", 2))
      .and(SqlCondition.of("c = ?", 3));

    // assert
    assertThat(condition.toSql().toPostgres()).isEqualTo("((a = $1) OR (b = $2)) AND (c = $3)");
    assertThat(condition.toSql().params()).containsExactly(1, 2, 3);
  }

  @DisplayName("should render no where clause when there is no condition")
  @Test
  void shouldRenderNoWhereClause_whenThereIsNoCondition() {
    // act
    var none = SqlCondition.none();

    // assert
    assertThat(none.toWhere().isEmpty()).isTrue();
    assertThat(none.toSql().text()).isEqualTo("TRUE");
  }

  @DisplayName("should render a where clause when there is a condition")
  @Test
  void shouldRenderWhereClause_whenThereIsCondition() {
    // act
    var where = SqlCondition.of("a = ?", 1).toWhere();

    // assert
    assertThat(where.toPostgres()).isEqualTo(" WHERE a = $1");
  }
}
