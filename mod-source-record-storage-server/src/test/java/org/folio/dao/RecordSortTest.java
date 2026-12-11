package org.folio.dao;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import javax.ws.rs.BadRequestException;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class RecordSortTest {

  @DisplayName("should sort by record columns when orderBy names record properties")
  @Test
  void shouldSortByRecordColumns_whenOrderByNamesRecordProperties() {
    // act
    var sort = RecordSort.parse(List.of("order,DESC", "matchedId"), false);

    // assert
    assertThat(sort.toOrderBy().terms())
      .containsExactly("\"records_lb\".\"order\" DESC", "\"records_lb\".\"matched_id\"");
  }

  @DisplayName("should sort by id when orderBy is empty for offset paging")
  @Test
  void shouldSortById_whenOrderByIsEmptyForOffsetPaging() {
    // act
    var sort = RecordSort.parse(List.of(), true);

    // assert
    assertThat(sort.toOrderBy().terms()).containsExactly("\"records_lb\".\"id\" ASC");
  }

  @DisplayName("should reject orderBy when it names an unknown property")
  @Test
  void shouldRejectOrderBy_whenItNamesUnknownProperty() {
    // act + assert
    var invalidOrderBy = List.of("id; drop table records_lb,ASC");
    assertThatThrownBy(() -> RecordSort.parse(invalidOrderBy, false))
      .isInstanceOf(BadRequestException.class)
      .hasMessage("Invalid order by id; drop table records_lb,ASC");
  }

  @DisplayName("should reject orderBy when its direction is unknown")
  @Test
  void shouldRejectOrderBy_whenDirectionIsUnknown() {
    // act + assert
    var invalidOrderBy = List.of("order,SIDEWAYS");
    assertThatThrownBy(() -> RecordSort.parse(invalidOrderBy, false))
      .isInstanceOf(BadRequestException.class);
  }
}
