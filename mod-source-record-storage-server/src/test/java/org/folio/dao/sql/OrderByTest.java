package org.folio.dao.sql;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import java.util.Set;
import javax.ws.rs.BadRequestException;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class OrderByTest {

  private static final Set<String> COLUMNS = Set.of("id", "order", "processing_started_date");

  @DisplayName("should sort by quoted snake case columns when orderBy names camel case properties")
  @Test
  void shouldSortByQuotedSnakeCaseColumns_whenOrderByNamesCamelCaseProperties() {
    // act
    var orderBy = OrderBy.parse(List.of("processingStartedDate,DESC", "order,DEFAULT", "id"), COLUMNS, false, "id");

    // assert
    assertThat(orderBy.toSql().text()).isEqualTo(" ORDER BY \"processing_started_date\" DESC, \"order\", \"id\"");
  }

  @DisplayName("should sort by id when orderBy is empty for offset paging")
  @Test
  void shouldSortById_whenOrderByIsEmptyForOffsetPaging() {
    // act
    var orderBy = OrderBy.parse(List.of(), COLUMNS, true, "id");

    // assert
    assertThat(orderBy.terms()).containsExactly("\"id\" ASC");
  }

  @DisplayName("should not sort when orderBy is empty and not for offset paging")
  @Test
  void shouldNotSort_whenOrderByIsEmptyAndNotForOffsetPaging() {
    // act
    var orderBy = OrderBy.parse(List.of(), COLUMNS, false, "id");

    // assert
    assertThat(orderBy.toSql().isEmpty()).isTrue();
  }

  @DisplayName("should reject orderBy when it is not an allowed column or direction")
  @ParameterizedTest
  @ValueSource(strings = {"unknown,ASC", "id; drop table snapshots_lb,ASC", "order,asc", "order,SIDEWAYS"})
  void shouldRejectOrderBy_whenNotAllowedColumnOrDirection(String order) {
    // act + assert
    var orderBy = List.of(order);
    assertThatThrownBy(() -> OrderBy.parse(orderBy, COLUMNS, false, "id"))
      .isInstanceOf(BadRequestException.class)
      .hasMessage("Invalid order by " + order);
  }
}
