package com.ewoodbury.scarlet.execution

import java.util.Random

import CorrectnessGen.{ColumnData, GenKind}

/**
 * Subquery shapes for [[CorrectnessGen]]: `IN` / `NOT IN` over a second instance of the table,
 * correlated and uncorrelated `EXISTS` / `NOT EXISTS`, and scalar subqueries in the select list
 * and in `WHERE`. Both instances read the same generated table `t`, aliased `o` and `i`, so
 * `CorrectnessSearch` needs no second table. `NULL`s come from the drawn null mode, so `NOT IN`
 * and correlated equality see them on either side. The aliases are single letters because `outer`
 * and `inner` are JOIN keywords in DuckDB and in Scarlet's parser.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Var",
    "org.wartremover.warts.SeqApply",
  ),
)
object CorrectnessSubqueries:

  def statement(rng: Random, columns: Array[ColumnData]): String =
    rng.nextInt(6) match
      case 0 => inSubquery(rng, columns, negated = false)
      case 1 => inSubquery(rng, columns, negated = true)
      case 2 => existsSubquery(rng, columns, negated = false)
      case 3 => existsSubquery(rng, columns, negated = true)
      case 4 => scalarSelect(rng, columns)
      case _ => scalarWhere(rng, columns)

  private def inSubquery(rng: Random, columns: Array[ColumnData], negated: Boolean): String =
    val o = columns(rng.nextInt(columns.length))
    val i = columns(rng.nextInt(columns.length))
    val op = if negated then "not in" else "in"
    s"select ${selectList(rng, columns, "o")} from t as o " +
      s"where o.${o.name} $op (select i.${i.name} from t as i " +
      s"where ${innerPredicate(rng, i)})"

  private def existsSubquery(rng: Random, columns: Array[ColumnData], negated: Boolean): String =
    val o = columns(rng.nextInt(columns.length))
    val i = columns(rng.nextInt(columns.length))
    val extra = columns(rng.nextInt(columns.length))
    val op = if negated then "not exists" else "exists"
    val correlated =
      if rng.nextBoolean() then s"i.${i.name} = o.${o.name}" else ""
    val guard = rng.nextInt(3) match
      case 0 => s"i.${extra.name} > ${lit(extra, present(extra, rng))}"
      case 1 => s"i.${extra.name} is null"
      case _ => s"i.${extra.name} is not null"
    val where = (correlated, guard) match
      case ("", _) => guard
      case (_, "") => correlated
      case (left, right) => s"$left and $right"
    s"select ${selectList(rng, columns, "o")} from t as o where $op " +
      s"(select 1 from t as i where $where)"

  private def scalarSelect(rng: Random, columns: Array[ColumnData]): String =
    val key = columns(rng.nextInt(columns.length))
    val measure = columns(rng.nextInt(columns.length))
    val agg = if rng.nextBoolean() then "max" else "min"
    s"select ${selectList(rng, columns, "o")}, " +
      s"(select $agg(i.${measure.name}) from t as i " +
      s"where i.${key.name} = o.${key.name}) as sub from t as o"

  private def scalarWhere(rng: Random, columns: Array[ColumnData]): String =
    val key = columns(rng.nextInt(columns.length))
    val threshold = rng.nextInt(4)
    s"select ${selectList(rng, columns, "o")} from t as o " +
      s"where (select count(*) from t as i where i.${key.name} = o.${key.name}) > $threshold"

  private def selectList(rng: Random, columns: Array[ColumnData], alias: String): String =
    val count = columns.length
    val first = if count >= 2 && rng.nextBoolean() then 1 else 0
    val second = if count >= 2 && first == 0 then 1 else first
    val picked =
      if first == second then Vector(first) else Vector(first, second)
    picked
      .map(index => s"$alias.${columns(index).name} as ${columns(index).name}")
      .mkString(", ")

  /** A predicate on one inner column, with the literal drawn from a present value. */
  private def innerPredicate(rng: Random, col: ColumnData): String =
    rng.nextInt(4) match
      case 0 => s"i.${col.name} > ${lit(col, present(col, rng))}"
      case 1 => s"i.${col.name} is null"
      case 2 => s"i.${col.name} is not null"
      case _ =>
        val low = present(col, rng)
        val high = present(col, rng)
        s"i.${col.name} between ${lit(col, math.min(low, high))} " +
          s"and ${lit(col, math.max(low, high))}"

  /** A present value from the column, or 0 when the column has no present value. */
  private def present(col: ColumnData, rng: Random): Long =
    val count = col.values.length
    if count == 0 then 0L
    else
      val start = rng.nextInt(count)
      var row = 0
      var found = 0L
      var seen = false
      while row < count && !seen do
        val at = (start + row) % count
        if col.present(at) then
          found = col.values(at)
          seen = true
        row += 1
      if seen then found else 0L

  private def lit(col: ColumnData, value: Long): String =
    if col.kind == GenKind.Int32 then s"${value.toInt}"
    else if value == Long.MinValue then "(-9223372036854775807 - 1)"
    else s"$value"
