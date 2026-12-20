package com.ewoodbury.scarlet.javaapi

import org.scalatest.funsuite.AnyFunSuite

/**
 * Runs the real Java interop tests of [[JavaApiInteropTest]] — plain Java, only `java.*` types
 * plus the facade — as part of `sbt test`. The Java file holds the assertions; this suite only
 * invokes each method so a mismatch fails the build.
 */
class JavaApiInteropSuite extends AnyFunSuite:

  test("builds a table from primitive arrays and runs engine actions") {
    JavaApiInteropTest.buildTableFromArrays()
  }

  test("runs SQL filter, group, and a scalar count(*) through the facade") {
    JavaApiInteropTest.sqlFilterAndGroup()
  }

  test("reads columnar batches through a cursor, nulls included") {
    JavaApiInteropTest.cursorReadsBatches()
  }

  test("applies timeout, memory-limit, and cancellation options") {
    JavaApiInteropTest.timeoutAndCancellationOptions()
  }

  test("closes the engine idempotently and keeps a borrowed pool running") {
    JavaApiInteropTest.engineCloseSemantics()
  }
