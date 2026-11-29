package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.{ScarletConf, WideRow}
import com.ewoodbury.scarlet.runtime.ScarletRuntime
import com.ewoodbury.scarlet.runtime.local.LocalTaskScheduler
import com.ewoodbury.scarlet.sql.{Sql, SqlResult}

/**
 * Prints one line for each published statement.
 *
 * A blocked statement names its operator and is not timed. Any other statement runs once, on the
 * columnar path. A value's elapsed time is [[Sql.run]], which already computed the long. A row's
 * elapsed time includes `collect().size`, because [[Sql.run]] only builds that plan. Elapsed
 * microseconds do not fail the process. [[PublishedWalk.failures]] is the correctness check.
 */
object PublishedRun:

  def main(args: Array[String]): Unit =
    val savedConf = ScarletConf.get
    val savedRuntime = ScarletRuntime.get
    val scheduler = new LocalTaskScheduler(2)
    try
      ScarletConf.set(
        savedConf.copy(
          threadPoolSize = 2,
          columnarBatchSize = 4,
          defaultShufflePartitions = 2,
          columnarExecution = true,
          spillEnabled = false,
        ),
      )
      ScarletRuntime.set(savedRuntime.copy(scheduler = scheduler))
      PublishedWalk.entries.foreach(report)
      val problems = PublishedWalk.failures()
      if problems.nonEmpty then
        problems.foreach(failure => System.err.println(failure))
        sys.exit(1)
    finally
      try scheduler.shutdown()
      finally
        ScarletConf.set(savedConf)
        ScarletRuntime.set(savedRuntime)

  private def report(entry: PublishedWalk.Entry): Unit =
    val id = entry.id
    entry.attempt match
      case PublishedWalk.Attempt.Block(_, _, operator) =>
        println(s"id $id blocked $operator")
      case PublishedWalk.Attempt.Value(sql, tables, _) =>
        time(id, sql, tables())
      case PublishedWalk.Attempt.Ordered(sql, tables, _) =>
        time(id, sql, tables())
      case PublishedWalk.Attempt.Bag(sql, tables, _) =>
        time(id, sql, tables())

  private def time(
      id: String,
      sql: String,
      tables: Map[String, DistCollection[WideRow]],
  ): Unit =
    val started = System.nanoTime()
    val result = Sql.run(sql, tables)
    val line = result match
      case SqlResult.Value(value, _) =>
        val elapsed = (System.nanoTime() - started) / 1000L
        s"id $id us $elapsed value $value"
      case SqlResult.Rows(rows) =>
        val count = rows.collect().size
        val elapsed = (System.nanoTime() - started) / 1000L
        s"id $id us $elapsed rows $count"
    println(line)
