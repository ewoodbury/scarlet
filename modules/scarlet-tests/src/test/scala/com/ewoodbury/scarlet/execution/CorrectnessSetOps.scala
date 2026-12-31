package com.ewoodbury.scarlet.execution

import java.util.Random

/**
 * UNION, UNION ALL, INTERSECT and EXCEPT between two selects over the generated table, optionally
 * grouped by the first output column. Both arms use the same output columns so kinds and names
 * match; each arm gets its own optional filter so NULLs and duplicates appear on either side.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
object CorrectnessSetOps:

  def statement(rng: Random, columns: Array[CorrectnessGen.ColumnData]): String =
    val width = 1 + rng.nextInt(math.min(3, columns.length))
    val chosen = permute(columns.length, rng).take(width)
    val names = chosen.map(index => columns(index).name).mkString(", ")
    def arm(condition: String): String =
      s"select $names from t$condition"
    val op = Array("union", "union all", "intersect", "except")(rng.nextInt(4))
    val base = op match
      case "intersect" =>
        val condition = where(rng, columns, chosen)
        s"${arm(condition)} intersect ${arm("")}"
      case "except" =>
        val condition = where(rng, columns, chosen)
        s"${arm("")} except ${arm(condition)}"
      case _ =>
        val left = if rng.nextBoolean() then where(rng, columns, chosen) else ""
        val right = if rng.nextBoolean() then where(rng, columns, chosen) else ""
        s"${arm(left)} $op ${arm(right)}"
    if rng.nextInt(3) == 0 then
      val key = columns(chosen(0)).name
      val having = if rng.nextBoolean() then " having count(*) > 1" else ""
      s"select $key, count(*) as c from ($base) as g group by $key$having"
    else base

  private def where(
      rng: Random,
      columns: Array[CorrectnessGen.ColumnData],
      chosen: Array[Int],
  ): String =
    rng.nextInt(4) match
      case 0 => ""
      case 1 =>
        val col = columns(chosen(rng.nextInt(chosen.length)))
        s" where ${col.name} is null"
      case 2 =>
        val col = columns(chosen(rng.nextInt(chosen.length)))
        s" where ${col.name} is not null"
      case _ =>
        val col = columns(chosen(rng.nextInt(chosen.length)))
        s" where ${col.name} > ${lit(col, 0L)}"

  private def lit(col: CorrectnessGen.ColumnData, value: Long): String =
    if col.kind == CorrectnessGen.GenKind.Int32 then s"${value.toInt}"
    else if value == Long.MinValue then "(-9223372036854775807 - 1)"
    else s"$value"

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
