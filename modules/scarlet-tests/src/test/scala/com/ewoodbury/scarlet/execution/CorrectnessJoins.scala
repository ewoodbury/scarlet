package com.ewoodbury.scarlet.execution

import java.util.Random

/**
 * Second-table joins for [[CorrectnessGen]].
 *
 * One seed builds a second table `u` and an INNER or LEFT join on one or two Int32/Int64 keys,
 * then a project, filter or group on the joined rows. Keys carry duplicates and NULLs, and the
 * second-table key modulus is raised until the expected match count stays bounded, so a large
 * table never fans out into an unbounded result. Join keys stay on kinds the engine supports; text
 * keys are not drawn. The same seed builds the same case on every machine. `java.util.Random` is
 * the only source of choices.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Var",
    "org.wartremover.warts.SeqApply",
  ),
)
object CorrectnessJoins:

  private final case class Meta(
      index: Int,
      name: String,
      kind: CorrectnessGen.GenKind,
      pattern: Int,
      modulus: Int,
  )

  private val names: Array[String] = Array("k2", "v2", "a2", "b2")

  private val keyModuli: Array[Int] = Array(7, 100, 1000, 100000)

  /** The highest match count a join may draw, before the key modulus is raised. */
  private val maxMatches: Long = 2000000L

  def generate(
      seed: Long,
      rng: Random,
      rows: Int,
      settings: CorrectnessGen.Settings,
      first: Array[CorrectnessGen.ColumnData],
  ): CorrectnessGen.Generated =
    val secondRows = pickSecondRows(rng)
    val keyCount = if rng.nextBoolean() then 2 else 1
    val firstKeys = distinctIndices(rng, first.length, keyCount)
    val modulus = keyModulus(rng, rows, secondRows)
    val secondMeta = pickMeta(rng, keyCount, firstKeys, first, modulus)
    val secondNullMode = rng.nextInt(6)
    val second = secondMeta.map(meta => fill(meta, secondRows, secondNullMode, settings.batch))
    val sql = statement(rng, first, second, firstKeys)
    CorrectnessGen.Generated(
      seed = seed,
      rows = rows,
      shape = CorrectnessGen.Shape.Join,
      sql = sql,
      columns = first.toVector,
      settings = settings,
      secondColumns = second.toVector,
      secondRows = secondRows,
    )

  private def pickSecondRows(rng: Random): Int =
    rng.nextInt(20) match
      case 0 | 1 | 2 => 0
      case 3 | 4 => 1
      case 5 | 6 | 7 | 8 => Array(1024, 4096, 8192, 16384)(rng.nextInt(4))
      case 9 => 32768 + rng.nextInt(3) - 1
      case 10 => 65536 + rng.nextInt(3) - 1
      case _ => rng.nextInt(1025)

  /** `count` distinct column indices, in draw order. */
  private def distinctIndices(rng: Random, count: Int, wanted: Int): Vector[Int] =
    var taken = Vector.empty[Int]
    var left = wanted
    while left > 0 do
      val at = rng.nextInt(count)
      if !taken.contains(at) then
        taken = taken :+ at
        left -= 1
    taken

  /**
   * Key modulus for the second table: a drawn tier, raised while the expected match count
   * `rows * secondRows / modulus` exceeds the bound. Modulus 0 means identity keys, which match at
   * most `min(rows, secondRows)` times.
   */
  private def keyModulus(rng: Random, rows: Int, secondRows: Int): Int =
    var tier = rng.nextInt(keyModuli.length + 1)
    while tier < keyModuli.length && rows.toLong * secondRows.toLong / keyModuli(tier) > maxMatches
    do tier += 1
    if tier >= keyModuli.length then 0 else keyModuli(tier)

  private def pickMeta(
      rng: Random,
      keyCount: Int,
      firstKeys: Vector[Int],
      first: Array[CorrectnessGen.ColumnData],
      modulus: Int,
  ): Array[Meta] =
    val count = 2 + rng.nextInt(3)
    val order = permute(names.length, rng)
    Array.tabulate(count) { index =>
      if index < keyCount then
        Meta(index, names(order(index)), first(firstKeys(index)).kind, pattern = 1, modulus)
      else
        val kind =
          if rng.nextBoolean() then CorrectnessGen.GenKind.Int32 else CorrectnessGen.GenKind.Int64
        Meta(index, names(order(index)), kind, pattern = rng.nextInt(8), modulus = 0)
    }

  private def statement(
      rng: Random,
      first: Array[CorrectnessGen.ColumnData],
      second: Array[CorrectnessGen.ColumnData],
      firstKeys: Vector[Int],
  ): String =
    val on = firstKeys.zipWithIndex
      .map { case (firstIndex, ordinal) =>
        s"t.${first(firstIndex).name} = u.${second(ordinal).name}"
      }
      .mkString(" and ")
    val from = if rng.nextBoolean() then s"t left join u on $on" else s"t join u on $on"
    rng.nextInt(3) match
      case 0 => s"select ${projectList(rng, first, second)} from $from"
      case 1 =>
        s"select ${projectList(rng, first, second)} from $from where ${predicate(rng, first, second)}"
      case _ => groupSql(rng, first, second, from)

  /** Combined columns, first table then second, as (table, column) pairs. */
  private def combined(
      first: Array[CorrectnessGen.ColumnData],
      second: Array[CorrectnessGen.ColumnData],
  ): Vector[(String, CorrectnessGen.ColumnData)] =
    first.map(column => ("t", column)).toVector ++ second.map(column => ("u", column)).toVector

  private def projectList(
      rng: Random,
      first: Array[CorrectnessGen.ColumnData],
      second: Array[CorrectnessGen.ColumnData],
  ): String =
    val columns = combined(first, second)
    val count = 1 + rng.nextInt(math.min(3, columns.length))
    var used = Vector.empty[String]
    Vector
      .tabulate(count) { _ =>
        val (table, column) = columns(rng.nextInt(columns.length))
        val alias =
          if used.contains(column.name) then
            column.name + (used.count(_ == column.name) + 1).toString
          else column.name
        used = used :+ alias
        s"$table.${column.name} as $alias"
      }
      .mkString(", ")

  private def predicate(
      rng: Random,
      first: Array[CorrectnessGen.ColumnData],
      second: Array[CorrectnessGen.ColumnData],
  ): String =
    val columns = combined(first, second)
    val (table, column) = columns(rng.nextInt(columns.length))
    val ref = s"$table.${column.name}"
    rng.nextInt(4) match
      case 0 =>
        val op = Array(">", "<", ">=", "<=", "=", "<>")(rng.nextInt(6))
        s"$ref $op ${lit(column, aPresent(column, rng))}"
      case 1 =>
        if rng.nextBoolean() then s"$ref is null" else s"$ref is not null"
      case 2 =>
        val left = aPresent(column, rng)
        val right = aPresent(column, rng)
        s"$ref between ${lit(column, math.min(left, right))} and ${lit(column, math.max(left, right))}"
      case _ =>
        val lits = Vector.fill(3)(lit(column, aPresent(column, rng))).distinct
        s"$ref in (${lits.mkString(", ")})"

  private def groupSql(
      rng: Random,
      first: Array[CorrectnessGen.ColumnData],
      second: Array[CorrectnessGen.ColumnData],
      from: String,
  ): String =
    val columns = combined(first, second)
    val (keyTable, key) = columns(rng.nextInt(columns.length))
    val (measureTable, measure) = columns(rng.nextInt(columns.length))
    val having = rng.nextInt(3) match
      case 0 => ""
      case 1 => " having count(*) > 1"
      case _ => s" having $keyTable.${key.name} > ${lit(key, 0L)}"
    s"select $keyTable.${key.name} as ${key.name}, count(*) as c, " +
      s"min($measureTable.${measure.name}) as n, max($measureTable.${measure.name}) as x, " +
      s"sum($measureTable.${measure.name}) as s from $from group by $keyTable.${key.name}$having"

  private def fill(
      meta: Meta,
      rows: Int,
      nullMode: Int,
      batch: Int,
  ): CorrectnessGen.ColumnData =
    val values = new Array[Long](rows)
    val present = new Array[Boolean](rows)
    var row = 0
    while row < rows do
      values(row) = cellValue(row, rows, meta)
      present(row) = isPresent(row, rows, nullMode, batch)
      row += 1
    CorrectnessGen.ColumnData(meta.name, meta.kind, values, present)

  private def cellValue(row: Int, rows: Int, meta: Meta): Long =
    val raw =
      if meta.modulus > 0 then (row % meta.modulus).toLong + meta.index
      else
        meta.pattern match
          case 0 => (row % keyModuli(0)).toLong + meta.index
          case 1 => row.toLong + meta.index
          case 2 => (row % keyModuli(2)).toLong + meta.index
          case 3 =>
            if (row + meta.index) % 10 < 9 then 1L else row.toLong
          case 4 =>
            val base = if rows == 0 then 0L else (rows - 1 - row).toLong
            base * (meta.index + 1).toLong
          case 5 => (row % keyModuli(1)).toLong + meta.index
          case 6 =>
            if meta.kind == CorrectnessGen.GenKind.Int32 then
              (row.toLong * 97L + meta.index) % 100000L
            else row.toLong * 10007L + meta.index
          case _ =>
            (row + meta.index) % 5 match
              case 0 => 0L
              case 1 => -1L
              case 2 => 1L
              case 3 =>
                if meta.kind == CorrectnessGen.GenKind.Int32 then Int.MaxValue.toLong
                else Long.MaxValue
              case _ =>
                if meta.kind == CorrectnessGen.GenKind.Int32 then Int.MinValue.toLong
                else Long.MinValue
    if meta.kind == CorrectnessGen.GenKind.Int32 then clampInt(raw) else raw

  private def clampInt(value: Long): Long =
    if value > Int.MaxValue then Int.MaxValue.toLong
    else if value < Int.MinValue then Int.MinValue.toLong
    else value

  /** Nulls: none, all, about one in twenty, half, the first batch, or the last batch. */
  private def isPresent(row: Int, rows: Int, mode: Int, batch: Int): Boolean =
    val width = math.max(1, batch)
    mode match
      case 0 => true
      case 1 => false
      case 2 => (row * 17 + 3) % 20 != 0
      case 3 => row % 2 == 0
      case 4 => row >= width
      case _ => row < rows - width

  private def aPresent(col: CorrectnessGen.ColumnData, rng: Random): Long =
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
