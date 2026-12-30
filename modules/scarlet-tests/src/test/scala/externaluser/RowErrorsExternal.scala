package externaluser

import org.scalatest.funsuite.AnyFunSuite

/**
 * Runs [[RowErrorsTest]] from the `externaluser` package so `sbt test` executes the Java facade.
 * The Java file holds the assertions.
 */
class TestExternalUserRowErrors extends AnyFunSuite:

  test("a typed getter on the wrong column kind refuses by name") {
    RowErrorsTest.wrongGetterOnWrongKind()
  }

  test("an ordinal outside the row refuses in either direction") {
    RowErrorsTest.ordinalOutsideWidth()
  }

end TestExternalUserRowErrors
