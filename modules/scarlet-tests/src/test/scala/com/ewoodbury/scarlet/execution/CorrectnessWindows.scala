package com.ewoodbury.scarlet.execution

import java.util.Random

import com.ewoodbury.scarlet.execution.CorrectnessGen.ColumnData

/**
 * Window queries for one seed. Ranking keeps an `ORDER BY` that can tie. `row_number`, `lag`,
 * `lead`, and `ROWS` frames order by every column so two engines cannot pick different peers.
 */
@SuppressWarnings(Array("org.wartremover.warts.SeqApply"))
object CorrectnessWindows:

  def sql(rng: Random, columns: Array[ColumnData]): String =
    val part = columns(rng.nextInt(columns.length))
    val order = columns(rng.nextInt(columns.length))
    val measure = columns(rng.nextInt(columns.length))
    rng.nextInt(9) match
      case 0 => rowNumber(columns, part, order)
      case 1 => ranking("rank", part, order)
      case 2 => ranking("dense_rank", part, order)
      case 3 => aggregate("sum", measure, part, order, columns, rng)
      case 4 => aggregate("count", measure, part, order, columns, rng)
      case 5 => aggregate("min", measure, part, order, columns, rng)
      case 6 => aggregate("max", measure, part, order, columns, rng)
      case 7 => shift("lag", measure, part, order, columns, rng)
      case _ => shift("lead", measure, part, order, columns, rng)

  private def rowNumber(
      columns: Array[ColumnData],
      part: ColumnData,
      order: ColumnData,
  ): String =
    select(
      keys(part, order),
      s"row_number() over (partition by ${part.name} order by ${totalOrder(order, columns)}) as rn",
    )

  private def ranking(fn: String, part: ColumnData, order: ColumnData): String =
    select(
      keys(part, order),
      s"$fn() over (partition by ${part.name} order by ${order.name}) as rk",
    )

  private def aggregate(
      fn: String,
      measure: ColumnData,
      part: ColumnData,
      order: ColumnData,
      columns: Array[ColumnData],
      rng: Random,
  ): String =
    val arg = if fn == "count" && rng.nextBoolean() then "*" else measure.name
    val keys = if rng.nextInt(3) == 0 then Vector(part.name) else this.keys(part, order)
    val over = rng.nextInt(3) match
      case 0 => s"partition by ${part.name}"
      case 1 => s"partition by ${part.name} order by ${order.name}"
      case _ =>
        s"partition by ${part.name} order by ${totalOrder(order, columns)} ${frame(rng)}"
    select(keys, s"$fn($arg) over ($over) as w")

  private def shift(
      fn: String,
      measure: ColumnData,
      part: ColumnData,
      order: ColumnData,
      columns: Array[ColumnData],
      rng: Random,
  ): String =
    val offset = if rng.nextBoolean() then 1 else 2
    val alias = if fn == "lag" then "lg" else "ld"
    select(
      keys(part, order),
      s"$fn(${measure.name}, $offset) over (partition by ${part.name} " +
        s"order by ${totalOrder(order, columns)}) as $alias",
    )

  private def frame(rng: Random): String =
    Array(
      "rows between unbounded preceding and current row",
      "rows between 1 preceding and current row",
      "rows between current row and 1 following",
      "rows between unbounded preceding and unbounded following",
      "rows between current row and current row",
    )(rng.nextInt(5))

  /** Partition key, then the order key when it is a different column. */
  private def keys(part: ColumnData, order: ColumnData): Vector[String] =
    if part.name == order.name then Vector(part.name) else Vector(part.name, order.name)

  /** Preferred order key first, then every other column, so the order is total. */
  private def totalOrder(preferred: ColumnData, columns: Array[ColumnData]): String =
    val rest = columns.toVector.map(_.name).filterNot(_ == preferred.name)
    (preferred.name +: rest).mkString(", ")

  private def select(keyNames: Vector[String], window: String): String =
    val keys = keyNames.map(name => s"$name as $name").mkString(", ")
    s"select $keys, $window from t"
