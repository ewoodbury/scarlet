package externaluser

import org.scalatest.funsuite.AnyFunSuite

/**
 * Runs the real Java consumer tests of [[JavaEmbeddingConsumerTest]] — plain Java, only `java.*`
 * types plus the public facade — from the `externaluser` package, as part of `sbt test`. The Java
 * file holds the assertions; this suite only invokes each method so a mismatch fails the build.
 */
class TestExternalUserJavaEmbedding extends AnyFunSuite:

  test("nullable columns read back as Java nulls, presence bits, and unscaled decimals") {
    JavaEmbeddingConsumerTest.nullsRoundTrip()
  }

  test("float32, decimal, and SQL-cast DATE/TIMESTAMP values round-trip with their Java boxes") {
    JavaEmbeddingConsumerTest.valueRoundTrips()
  }

  test("the error contract surfaces as IllegalArgumentException and the classified traits") {
    JavaEmbeddingConsumerTest.errorContract()
  }

  test("a pre-cancelled handle and an elapsed timeout fail, and the engine stays usable") {
    JavaEmbeddingConsumerTest.cancellationAndTimeout()
  }

  test("engine and cursor closes are idempotent and bound results refuse after close") {
    JavaEmbeddingConsumerTest.closeAndLifecycle()
  }

  test("one engine and one table serve many sequential queries with stable results") {
    JavaEmbeddingConsumerTest.multiQueryReuse()
  }

  test("Engine.sql and Engine.explain run a grouped query and close the engine") {
    JavaEmbeddingConsumerTest.engineSqlAndExplain()
  }

end TestExternalUserJavaEmbedding
