package com.ewoodbury.scarlet.execution

import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.ScarletConf
import com.ewoodbury.scarlet.runtime.ScarletRuntime

/** Row path for the long and string sort-merge suites. Columnar execution is restored after. */
trait SortMergeRow extends Matchers:

  protected def row[A](body: => A): A =
    val saved = ScarletConf.get
    try
      ScarletConf.set(saved.copy(columnarExecution = false))
      ScarletRuntime.get.shuffle.clear()
      body
    finally
      ScarletConf.set(saved)
      ScarletRuntime.get.shuffle.clear()
