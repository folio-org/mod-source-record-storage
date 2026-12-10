package org.folio.dao;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.folio.rest.jooq.Tables.RECORDS_LB;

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
    assertThat(sort.toOrderFields())
      .containsExactly(RECORDS_LB.ORDER.desc(), RECORDS_LB.MATCHED_ID.sortDefault());
  }

  @DisplayName("should sort by id when orderBy is empty for offset paging")
  @Test
  void shouldSortById_whenOrderByIsEmptyForOffsetPaging() {
    // act
    var sort = RecordSort.parse(List.of(), true);

    // assert
    assertThat(sort.toOrderFields()).containsExactly(RECORDS_LB.ID.asc());
  }

  @DisplayName("should reject orderBy when it names an unknown property")
  @Test
  void shouldRejectOrderBy_whenItNamesUnknownProperty() {
    // act + assert
    assertThatThrownBy(() -> RecordSort.parse(List.of("id; drop table records_lb,ASC"), false))
      .isInstanceOf(BadRequestException.class)
      .hasMessage("Invalid order by id; drop table records_lb,ASC");
  }

  @DisplayName("should reject orderBy when its direction is unknown")
  @Test
  void shouldRejectOrderBy_whenDirectionIsUnknown() {
    // act + assert
    assertThatThrownBy(() -> RecordSort.parse(List.of("order,SIDEWAYS"), false))
      .isInstanceOf(BadRequestException.class);
  }
}
