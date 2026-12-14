package org.folio.services.util.parser.lexeme.operand;

import org.folio.services.util.parser.lexeme.Lexicon;

import java.util.Map;
import java.util.Set;

import static java.lang.String.format;
import static org.folio.dao.table.RecordsTable.LEADER_RECORD_STATUS;
import static org.folio.services.util.parser.lexeme.Lexicon.BINARY_OPERATOR_EQUALS;
import static org.folio.services.util.parser.lexeme.Lexicon.BINARY_OPERATOR_NOT_EQUALS;

/**
 * Given: "leader": "01542ccm a2200361   4500". Available search cases:
 * p_05 = 'c'           - simple equality
 * p_00_04 not= '01542' - not equals
 * Available leader positions:
 * p_00_04, p_05, p_06, p_07, p_08, p_09, p_10, p_11, p_12_16, p_17, p_18, p_19, p_20, p_21, p_22
 */
public class LeaderBinaryOperand extends BinaryOperandLexeme {

  private static final Map<String, String> LEADER_POSITIONS_TO_INDEXED_COLUMNS =
    Map.of("p_05", LEADER_RECORD_STATUS);

  private static final Set<String> LEADER_COLUMNS = Set.of("p_00_04", "p_05", "p_06", "p_07", "p_08", "p_09",
    "p_10", "p_11", "p_12_16", "p_17", "p_18", "p_19", "p_20", "p_21", "p_22");

  private final boolean indexedFieldOperand;

  public LeaderBinaryOperand(String key, Lexicon operator, String value) {
    super(key, operator, value);
    indexedFieldOperand = LEADER_POSITIONS_TO_INDEXED_COLUMNS.containsKey(key);
  }

  /**
   * @return whether the key is a column of {@code marc_indexers_leader}: the key is written into the SQL as
   *   the column name, so only these are accepted
   */
  public static boolean matches(String key) {
    return LEADER_COLUMNS.contains(key);
  }

  public boolean isIndexedFieldOperand() {
    return indexedFieldOperand;
  }

  @Override
  public String toSqlRepresentation() {
    String columnName = LEADER_POSITIONS_TO_INDEXED_COLUMNS.getOrDefault(key, key);
    if (BINARY_OPERATOR_EQUALS.equals(getOperator())) {
      return columnName + " = ?";
    } else if (BINARY_OPERATOR_NOT_EQUALS.equals(getOperator())) {
      return columnName + " <> ?";
    }
    throw new IllegalArgumentException(format("Operator [%s] is not supported for the given Leader operand. Supported operators: [%s]", getOperator().getSearchValue(), BINARY_OPERATOR_EQUALS.getSearchValue()));
  }
}
