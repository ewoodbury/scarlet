package com.ewoodbury.scarlet.execution

import org.scalatest.Assertions

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.ScarletConf
import com.ewoodbury.scarlet.runtime.ScarletRuntime

/** Shared collect helpers that switch columnar execution off for the row-path oracle. */
trait RowPathSupport extends Assertions:

  protected def collect[A](collection: DistCollection[A]): Seq[A] =
    ScarletRuntime.get.shuffle.clear()
    collection.collect().toSeq

  protected def rowCollect[A](collection: DistCollection[A]): Seq[A] =
    rowAction(collection.collect().toSeq)

  protected def rowTake[A](collection: DistCollection[A], count: Int): List[A] =
    rowAction(collection.take(count))

  protected def row[A](body: => A): A =
    rowAction(body)

  protected def rowAction[A](body: => A): A =
    val saved = ScarletConf.get
    try
      ScarletConf.set(saved.copy(columnarExecution = false))
      ScarletRuntime.get.shuffle.clear()
      body
    finally
      ScarletConf.set(saved)
      ScarletRuntime.get.shuffle.clear()
