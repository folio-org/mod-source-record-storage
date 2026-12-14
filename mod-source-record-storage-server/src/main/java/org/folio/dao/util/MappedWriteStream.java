package org.folio.dao.util;

import io.vertx.core.Future;
import io.vertx.core.Handler;
import io.vertx.core.streams.WriteStream;
import java.util.function.Function;

/**
 * A {@link WriteStream} that maps each item and writes it to another stream: the end, the back pressure and the
 * failures are those of the other stream. A failure of the mapping fails the write of the item.
 *
 * @param <S> type of the items written to this stream
 * @param <T> type of the items written to the other stream
 */
public final class MappedWriteStream<S, T> implements WriteStream<S> {

  private final WriteStream<T> destination;
  private final Function<S, T> mapper;

  public MappedWriteStream(WriteStream<T> destination, Function<S, T> mapper) {
    this.destination = destination;
    this.mapper = mapper;
  }

  @Override
  public Future<Void> write(S item) {
    T mapped;
    try {
      mapped = mapper.apply(item);
    } catch (RuntimeException e) {
      return Future.failedFuture(e);
    }
    return destination.write(mapped);
  }

  @Override
  public Future<Void> end() {
    return destination.end();
  }

  @Override
  public WriteStream<S> exceptionHandler(Handler<Throwable> handler) {
    destination.exceptionHandler(handler);
    return this;
  }

  @Override
  public WriteStream<S> setWriteQueueMaxSize(int maxSize) {
    destination.setWriteQueueMaxSize(maxSize);
    return this;
  }

  @Override
  public boolean writeQueueFull() {
    return destination.writeQueueFull();
  }

  @Override
  public WriteStream<S> drainHandler(Handler<Void> handler) {
    destination.drainHandler(handler);
    return this;
  }
}
