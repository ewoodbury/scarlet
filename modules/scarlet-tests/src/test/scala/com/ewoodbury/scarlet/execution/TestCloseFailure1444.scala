package com.ewoodbury.scarlet.execution

import java.util.concurrent.atomic.AtomicReference

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** Assignment 1444: the first scan-close failure is rethrown, without an allocating wrapper. */
final class TestCloseFailure1444 extends AnyFlatSpec with Matchers:

  "close failure" should "rethrow the first error and keep a later one suppressed" in {
    val failure = new AtomicReference[Throwable]()
    val boom = new OutOfMemoryError("close")
    val later = new IllegalStateException("later")
    TableScanRun.CloseFailure.keep(failure, boom)
    TableScanRun.CloseFailure.keep(failure, later)
    val thrown = intercept[OutOfMemoryError] {
      TableScanRun.CloseFailure.rethrow(failure)
    }
    thrown should be theSameInstanceAs (boom)
    thrown.getSuppressed.toSeq should contain(later)
  }
