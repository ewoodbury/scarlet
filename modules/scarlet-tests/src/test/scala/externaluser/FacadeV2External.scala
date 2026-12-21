package externaluser

import org.scalatest.funsuite.AnyFunSuite

/**
 * Runs [[FacadeV2Test]] from the `externaluser` package so `sbt test` executes the Java facade.
 * The Java file holds the assertions.
 */
class TestExternalUserFacadeV2 extends AnyFunSuite:

  test("CSV and NDJSON round-trip through the Java facade") {
    FacadeV2Test.textRoundTrip()
  }

  test("Parquet round-trips uncompressed and Snappy through the Java facade") {
    FacadeV2Test.parquetRoundTrip()
  }

  test("a Java TableSource feeds collect and SQL") {
    FacadeV2Test.tableSource()
  }

  test("row accessors return BigDecimal, java.time, UUID, bytes, and null") {
    FacadeV2Test.typedAccessors()
  }

  test("a SQL row result streams and a scalar does not") {
    FacadeV2Test.rowStream()
  }

  test("measured actions and a metrics listener observe the run") {
    FacadeV2Test.measuredAndListener()
  }

end TestExternalUserFacadeV2
