package org.folio.dao.util;

import static org.assertj.core.api.Assertions.assertThat;

import io.vertx.core.json.JsonObject;
import java.util.Map;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class ParsedRecordDaoUtilTest {

  @DisplayName("should use the content as it is when the content is JSON text")
  @Test
  void shouldUseContentAsIs_whenContentIsJsonText() {
    // arrange
    String content = "{\"leader\":\"00000cam a2200277   4500\"}";

    // act
    String json = ParsedRecordDaoUtil.contentAsJson(content);

    // assert
    assertThat(json).isSameAs(content);
  }

  @DisplayName("should encode the content when the content is a map")
  @Test
  void shouldEncodeContent_whenContentIsMap() {
    // act
    String json = ParsedRecordDaoUtil.contentAsJson(Map.of("leader", "00000cam a2200277   4500"));

    // assert
    assertThat(new JsonObject(json).getString("leader")).isEqualTo("00000cam a2200277   4500");
  }

  @DisplayName("should encode the content when the content is a JSON object")
  @Test
  void shouldEncodeContent_whenContentIsJsonObject() {
    // act
    String json = ParsedRecordDaoUtil.contentAsJson(new JsonObject().put("leader", "00000cam a2200277   4500"));

    // assert
    assertThat(new JsonObject(json).getString("leader")).isEqualTo("00000cam a2200277   4500");
  }

  @DisplayName("should return null when there is no content")
  @Test
  void shouldReturnNull_whenThereIsNoContent() {
    // act & assert
    assertThat(ParsedRecordDaoUtil.contentAsJson(null)).isNull();
  }
}
