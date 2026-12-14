package org.folio.dao.util;

import static org.assertj.core.api.Assertions.assertThat;

import org.folio.CollectingWriteStream;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class MappedWriteStreamTest {

  @DisplayName("should write the mapped item to the destination when an item is written")
  @Test
  void shouldWriteMappedItem_whenItemIsWritten() {
    // arrange
    CollectingWriteStream<String> destination = CollectingWriteStream.collecting();
    var stream = new MappedWriteStream<Integer, String>(destination, item -> "item " + item);

    // act
    var result = stream.write(1);

    // assert
    assertThat(result.succeeded()).isTrue();
    assertThat(destination.items()).containsExactly("item 1");
  }

  @DisplayName("should fail the write and write nothing when the mapping fails")
  @Test
  void shouldFailWrite_whenMappingFails() {
    // arrange
    CollectingWriteStream<String> destination = CollectingWriteStream.collecting();
    var stream = new MappedWriteStream<Integer, String>(destination, item -> {
      throw new IllegalStateException("cannot map " + item);
    });

    // act
    var result = stream.write(1);

    // assert
    assertThat(result.cause()).isInstanceOf(IllegalStateException.class).hasMessage("cannot map 1");
    assertThat(destination.items()).isEmpty();
  }

  @DisplayName("should end the destination when the stream is ended")
  @Test
  void shouldEndDestination_whenStreamIsEnded() {
    // arrange
    CollectingWriteStream<String> destination = CollectingWriteStream.collecting();
    var stream = new MappedWriteStream<Integer, String>(destination, String::valueOf);

    // act
    stream.end();

    // assert
    assertThat(destination.ended()).isTrue();
  }
}
