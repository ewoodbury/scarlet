package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}
import com.ewoodbury.scarlet.support.Check

/** Runs one [[PublishedWalk]] entry on both paths. The checker does not sort an ordered row. */
private[execution] object PublishedWalkCheck:

  def check(entry: PublishedWalk.Entry, saved: EngineConfig): Option[String] =
    try
      entry.attempt match
        case PublishedWalk.Attempt.Block(sql, tables, operator) =>
          refused(entry.id, sql, tables(), operator)
        case PublishedWalk.Attempt.Value(sql, tables, expected) =>
          sameValue(entry.id, sql, tables(), expected(), saved)
        case PublishedWalk.Attempt.Ordered(sql, tables, expected) =>
          sameRows(entry.id, sql, tables(), expected(), saved, bag = false)
        case PublishedWalk.Attempt.Bag(sql, tables, expected) =>
          sameRows(entry.id, sql, tables(), expected(), saved, bag = true)
    catch
      case failed: IllegalArgumentException => Some(s"${entry.id} ${failed.getMessage}")
      case failed: RuntimeException =>
        Some(s"${entry.id} ${failed.getClass.getSimpleName}: ${failed.getMessage}")

  private def sameValue(
      id: String,
      sql: String,
      tables: Map[String, Dataset[Row]],
      expected: Long,
      saved: EngineConfig,
  ): Option[String] =
    val columnar = readValue(id, sql, tables, saved, columnar = true)
    val rows = readValue(id, sql, tables, saved, columnar = false)
    if columnar != expected then Some(s"$id columnar $columnar expected $expected")
    else if rows != expected then Some(s"$id rows $rows expected $expected")
    else None

  private def sameRows(
      id: String,
      sql: String,
      tables: Map[String, Dataset[Row]],
      expected: Vector[Vector[Cell]],
      saved: EngineConfig,
      bag: Boolean,
  ): Option[String] =
    val columnar = readRows(id, sql, tables, saved, columnar = true)
    val rows = readRows(id, sql, tables, saved, columnar = false)
    val columnarGap = differ(id, "columnar", columnar, expected, bag)
    val rowGap = differ(id, "rows", rows, expected, bag)
    (columnarGap, rowGap) match
      case (None, None) => None
      case _ => Some(List(columnarGap, rowGap).flatten.mkString("; "))

  private def differ(
      id: String,
      which: String,
      found: Vector[Vector[Cell]],
      expected: Vector[Vector[Cell]],
      bag: Boolean,
  ): Option[String] =
    val matched =
      if bag then Check.same(counted(found), counted(expected)) else Check.same(found, expected)
    if matched then None else Some(s"$id $which ${show(found)} expected ${show(expected)}")

  private def counted(rows: Vector[Vector[Cell]]): Map[String, Int] =
    rows.foldLeft(Map.empty[String, Int]) { (acc, row) =>
      val key = row.map(showCell).mkString("|")
      acc.updated(key, acc.getOrElse(key, 0) + 1)
    }

  private def readValue(
      id: String,
      sql: String,
      tables: Map[String, Dataset[Row]],
      saved: EngineConfig,
      columnar: Boolean,
  ): Long =
    EngineConfig.set(saved.copy(columnarExecution = columnar))
    Sql.run(sql, tables) match
      case QueryResult.Value(Some(result), rows) =>
        val plan = rows.plan
        if columnar && PhysicalPlanner.lower(plan).isEmpty then
          throw new IllegalArgumentException(s"$id did not lower")
        result
      case QueryResult.Value(None, _) =>
        throw new IllegalArgumentException(s"$id expected a value")
      case QueryResult.Rows(_) => throw new IllegalArgumentException(s"$id expected a value")

  private def readRows(
      id: String,
      sql: String,
      tables: Map[String, Dataset[Row]],
      saved: EngineConfig,
      columnar: Boolean,
  ): Vector[Vector[Cell]] =
    EngineConfig.set(saved.copy(columnarExecution = columnar))
    Sql.run(sql, tables) match
      case QueryResult.Rows(found) =>
        if columnar && PhysicalPlanner.lower(found.plan).isEmpty then
          throw new IllegalArgumentException(s"$id did not lower")
        found.collect().toVector.map(_.cells)
      case QueryResult.Value(Some(_), _) =>
        throw new IllegalArgumentException(s"$id expected rows")

      case QueryResult.Value(None, _) => throw new IllegalStateException("expected a scalar value")
  private def refused(
      id: String,
      sql: String,
      tables: Map[String, Dataset[Row]],
      operator: String,
  ): Option[String] =
    val thrown =
      try
        val _ = Sql.run(sql, tables)
        None
      catch case failed: IllegalArgumentException => Some(failed.getMessage)
    thrown match
      case None => Some(s"$id ran: $sql")
      case Some(message) if message.contains(operator) => None
      case Some(message) => Some(s"$id expected $operator but $message")

  private def show(rows: Vector[Vector[Cell]]): String =
    rows.map(row => row.map(showCell).mkString(",")).mkString(";")

  private def showCell(cell: Cell): String = cell match
    case Cell.Int32(value) => s"i32:$value"
    case Cell.Int64(value) => s"i64:$value"
    case Cell.Float64(value) => s"f64:$value"
    case Cell.Bool(value) => s"bool:$value"
    case Cell.Utf8(value) => s"s:$value"
    case Cell.Float32(value) => s"f32:$value"
    case Cell.Decimal(precision, scale, value) => s"dec:$precision:$scale:$value"
    case Cell.WideDecimal(precision, scale, value) => s"dec:$precision:$scale:$value"
    case Cell.Null => "null"
    case Cell.Date(_) => throw new IllegalArgumentException("Date is not supported")
    case Cell.Timestamp(_) => throw new IllegalArgumentException("Timestamp is not supported")
    case Cell.Time(_) => throw new IllegalArgumentException("Time is not supported")
    case Cell.Binary(_) => throw new IllegalArgumentException("Binary is not supported")
    case Cell.Uuid(_, _) => throw new IllegalArgumentException("Uuid is not supported")
    case Cell.Struct(_) | Cell.List(_) | Cell.Map(_) =>
      throw new IllegalArgumentException(s"$cell is not supported")
