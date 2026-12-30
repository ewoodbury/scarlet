package com.ewoodbury.scarlet.execution

import java.util.Random

/**
 * ORDER BY, LIMIT and OFFSET drawn on the columns of [[CorrectnessGen]].
 *
 * The order keys are columns, one to three of them, with mixed ASC/DESC and both NULLS LAST and
 * NULLS FIRST. Small tables (up to 1,024 rows) use NULLS LAST only, because Scarlet refuses NULLS
 * FIRST; larger seeds still draw it and the search reports the refusal.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
object CorrectnessOrder:

  def statement(rng: Random, columns: Array[CorrectnessGen.ColumnData]): String =
    val rows = if columns.isEmpty then 0 else columns(0).values.length
    val select = columns.map(_.name).mkString(", ")
    val keyCount = 1 + rng.nextInt(math.min(3, columns.length))
    val order = permute(columns.length, rng).take(keyCount)
    val descending = Array.fill(keyCount)(rng.nextBoolean())
    if keyCount > 1 then
      var allSame = true
      var at = 1
      while at < keyCount do
        if descending(at) != descending(0) then allSame = false
        at += 1
      if allSame then descending(keyCount - 1) = !descending(0)
    val nullsFirst =
      if rows <= 1024 then Array.fill(keyCount)(false)
      else Array.fill(keyCount)(rng.nextInt(4) == 0)
    val keys = order.zipWithIndex
      .map { (column, at) =>
        val dir = if descending(at) then "desc" else "asc"
        val nulls = if nullsFirst(at) then "nulls first" else "nulls last"
        s"${columns(column).name} $dir $nulls"
      }
      .mkString(", ")
    val limit = limitSql(rng, rows)
    s"select $select from t order by $keys$limit"

  private def limitSql(rng: Random, rows: Int): String =
    rng.nextInt(3) match
      case 0 => ""
      case 1 =>
        s" limit ${bound(rng, rows)}"
      case _ =>
        s" limit ${bound(rng, rows)} offset ${offset(rng, rows)}"

  private def bound(rng: Random, rows: Int): Int =
    rng.nextInt(7) match
      case 0 => 0
      case 1 => 1
      case 2 => 2
      case 3 => 3
      case 4 => 5
      case 5 => 10
      case _ => math.min(rows, 1 + rng.nextInt(math.max(1, rows)))

  private def offset(rng: Random, rows: Int): Int =
    rng.nextInt(6) match
      case 0 => 0
      case 1 => 1
      case 2 => 2
      case 3 => 3
      case 4 => 5
      case _ => if rows == 0 then 0 else rng.nextInt(rows + 1)

  private def permute(count: Int, rng: Random): Array[Int] =
    val idx = Array.tabulate(count)(identity)
    var at = count - 1
    while at > 0 do
      val swap = rng.nextInt(at + 1)
      val held = idx(at)
      idx(at) = idx(swap)
      idx(swap) = held
      at -= 1
    idx
