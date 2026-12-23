package com.ewoodbury.scarlet.execution

import org.scalatest.Assertions

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.runtime.ScarletRuntime

/** Shared collect helpers that switch columnar execution off for the row-path oracle. */
trait RowPathSupport extends Assertions:

  protected def collect[A](collection: Dataset[A]): Seq[A] =
    ScarletRuntime.get.shuffle.clear()
    collection.collect().toSeq

  protected def rowCollect[A](collection: Dataset[A]): Seq[A] =
    rowAction(collection.collect().toSeq)

  protected def rowTake[A](collection: Dataset[A], count: Int): List[A] =
    rowAction(collection.take(count))

  protected def row[A](body: => A): A =
    rowAction(body)

  protected def rowAction[A](body: => A): A =
    val saved = EngineConfig.get
    try
      EngineConfig.set(saved.copy(columnarExecution = false))
      ScarletRuntime.get.shuffle.clear()
      body
    finally
      EngineConfig.set(saved)
      ScarletRuntime.get.shuffle.clear()
