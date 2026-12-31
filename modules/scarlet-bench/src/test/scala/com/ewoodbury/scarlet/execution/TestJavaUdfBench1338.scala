package com.ewoodbury.scarlet.execution

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

final class TestJavaUdfBench1338 extends AnyFunSuite with Matchers:

  test("bench UDF shapes match their reference math") {
    JavaUdfBench1338.risk(100.0, 0.1) shouldBe 100.0 * 0.9 + Math.exp(-0.5)
    JavaUdfBench1338.riskCountry(100.0, "US") shouldBe 1.0 + 2.0 * 0.001
    JavaUdfBench1338.riskCountry(100.0, "DE") shouldBe 1.0 + 2.0 * 0.001
    JavaUdfBench1338.positive(0.01) shouldBe true
    JavaUdfBench1338.positive(-0.01) shouldBe false
    JavaUdfBench1338.positive(0.0) shouldBe false
  }

  test("bench correctness check passes on generated data") {
    noException should be thrownBy JavaUdfBench1338.verifyCorrectnessForTest()
  }
