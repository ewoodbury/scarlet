package com.ewoodbury.scarlet.api.internal

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.internal.Plan
import com.ewoodbury.scarlet.core.{QueryOptions, Row}

/** Runs a collection for a writer, which needs each row once and does not keep it. */
private[scarlet] object EachRow:

  /** Gives each row of `collection` to `use`, under the options that `Sql.run` bound to it. */
  def of(collection: Dataset[Row])(use: Row => Unit): Unit =
    val plan: Plan[Row] = DatasetHandles.plan(collection)
    def run(): Unit = DatasetService.get.executeEach(plan)(use)
    RetainedQueryOptions.find(plan) match
      case Some(options) => QueryOptions.using(options)(run())
      case None => run()
