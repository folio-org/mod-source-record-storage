package org.folio;

import io.vertx.core.Future;
import io.vertx.core.Handler;
import io.vertx.core.streams.WriteStream;
import java.util.ArrayList;
import java.util.List;

/**
 * A {@link WriteStream} for tests that keeps the items written to it. It can fail the writes after a number of
 * items, as a response does when its client goes away.
 */
public final class CollectingWriteStream<T> implements WriteStream<T> {

  private final List<T> items = new ArrayList<>();
  private final int acceptedWrites;
  private boolean ended;

  private CollectingWriteStream(int acceptedWrites) {
    this.acceptedWrites = acceptedWrites;
  }

  /**
   * A stream that accepts every write.
   */
  public static <T> CollectingWriteStream<T> collecting() {
    return new CollectingWriteStream<>(Integer.MAX_VALUE);
  }

  /**
   * A stream that accepts the given number of writes, and fails the following ones.
   */
  public static <T> CollectingWriteStream<T> failingAfter(int acceptedWrites) {
    return new CollectingWriteStream<>(acceptedWrites);
  }

  public List<T> items() {
    return items;
  }

  public boolean ended() {
    return ended;
  }

  @Override
  public Future<Void> write(T item) {
    if (items.size() >= acceptedWrites) {
      return Future.failedFuture(new IllegalStateException("The stream accepts no more writes"));
    }
    items.add(item);
    return Future.succeededFuture();
  }

  @Override
  public Future<Void> end() {
    ended = true;
    return Future.succeededFuture();
  }

  @Override
  public WriteStream<T> exceptionHandler(Handler<Throwable> handler) {
    return this;
  }

  @Override
  public WriteStream<T> setWriteQueueMaxSize(int maxSize) {
    return this;
  }

  @Override
  public boolean writeQueueFull() {
    return false;
  }

  @Override
  public WriteStream<T> drainHandler(Handler<Void> handler) {
    return this;
  }
}
