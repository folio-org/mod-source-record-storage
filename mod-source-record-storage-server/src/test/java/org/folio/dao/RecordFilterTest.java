package org.folio.dao;

import static org.assertj.core.api.Assertions.assertThat;
import static org.folio.dao.util.RecordDaoUtil.filterRecordBySnapshotId;
import static org.folio.dao.util.RecordDaoUtil.filterRecordByState;
import static org.folio.rest.jooq.Tables.RECORDS_LB;

import java.util.List;
import org.folio.rest.jooq.enums.RecordState;
import org.jooq.impl.DSL;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class RecordFilterTest {

  private static final String SNAPSHOT_ID = "ee561342-3098-47a8-ab6e-0f3eba120b04";

  @DisplayName("should not filter anything when criteria have empty values")
  @Test
  void shouldNotFilter_whenCriteriaHaveEmptyValues() {
    // act
    var filter = RecordFilter.all()
      .withRecordId(null)
      .withSnapshotId("")
      .withIds(List.of())
      .withUpdatedDateRange(null, null);

    // assert
    assertThat(filter.toCondition()).hasToString(DSL.noCondition().toString());
  }

  @DisplayName("should require every criterion when criteria are combined")
  @Test
  void shouldRequireEveryCriterion_whenCriteriaAreCombined() {
    // arrange
    var expected = filterRecordBySnapshotId(SNAPSHOT_ID).and(filterRecordByState("ACTUAL"));

    // act
    var filter = RecordFilter.all().withSnapshotId(SNAPSHOT_ID).withState("ACTUAL");

    // assert
    assertThat(filter.toCondition()).hasToString(expected.toString());
  }

  @DisplayName("should exclude old records when deleted is not specified")
  @Test
  void shouldExcludeOldRecords_whenDeletedIsNotSpecified() {
    // act
    var filter = RecordFilter.all().withDeleted(null);

    // assert
    assertThat(filter.toCondition())
      .hasToString(RECORDS_LB.STATE.in(RecordState.ACTUAL, RecordState.DELETED).toString());
  }

  @DisplayName("should leave the original filter unchanged when a criterion is added")
  @Test
  void shouldLeaveOriginalFilterUnchanged_whenCriterionIsAdded() {
    // arrange
    var original = RecordFilter.all();

    // act
    original.withSnapshotId(SNAPSHOT_ID);

    // assert
    assertThat(original.toCondition()).hasToString(DSL.noCondition().toString());
  }
}
