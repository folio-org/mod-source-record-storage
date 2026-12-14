package org.folio.dao;

import io.vertx.core.Vertx;

/**
 * Creates {@link PostgresClientFactory} instances with settings the tests need to change.
 */
public final class PostgresClientFactoryTestSupport {

  private PostgresClientFactoryTestSupport() {
  }

  /**
   * Creates a factory for the test database whose pools hold at most {@code maxPoolSize} connections. The caller
   * closes its pools with {@link PostgresClientFactory#closeAll()}.
   *
   * @param vertx       the Vert.x instance of the test
   * @param maxPoolSize the most connections a pool of the factory holds
   * @return the factory
   */
  public static PostgresClientFactory withMaxPoolSize(Vertx vertx, int maxPoolSize) {
    var factory = new PostgresClientFactory(vertx);
    factory.getConfig().put(PostgresClientFactory.DB_MAXPOOLSIZE, maxPoolSize);
    return factory;
  }
}
