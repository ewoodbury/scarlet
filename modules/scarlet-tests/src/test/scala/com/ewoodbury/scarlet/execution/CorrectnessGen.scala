package com.ewoodbury.scarlet.execution

import java.util.Random

import scala.annotation.tailrec

import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.Row

/**
 * One seed builds one case: tables, SQL, and settings.
 *
 * Step 1 of assignment 1196. The draw is projections, filters, and one group, on tables whose
 * lengths sit on the engine's chunk boundaries. The same seed builds the same case on every
 * machine. `java.util.Random` is the only source of choices.
 *
 * Not drawn yet, so a run cannot speak for them: set operations, subqueries, Parquet, text, dates,
 * timestamps, times, decimals, floats, bools, binary, uuid, and a memory limit. Rows above
 * 1,000,000 are not drawn. Of the 300,000 to 1,000,000 band, seven tenths stay at or below
 * 400,000.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Var",
    "org.wartremover.warts.SeqApply",
  ),
)
object CorrectnessGen:

  enum GenKind:
    case Int32, Int64, Utf8, Decimal, Date, Float64

  enum Shape:
    case Project, Filter, Group, Subqueries, SetOps, Join, Window, Order, Types, Star

  final case class ColMeta(
      index: Int,
      name: String,
      kind: GenKind,
      pattern: Int,
      precision: Int = 0,
      scale: Int = 0,
  )

  final case class ColumnData(
      name: String,
      kind: GenKind,
      values: Array[Long],
      present: Array[Boolean],
      precision: Int = 0,
      scale: Int = 0,
      texts: Array[String] = Array.empty[String],
  )

  final case class Settings(
      threads: Int,
      batch: Int,
      optimize: Boolean,
      columnar: Boolean,
      spill: Boolean,
      spillBudget: Long,
  ):
    def text: String =
      s"threads=$threads,batch=$batch,optimize=$optimize,columnar=$columnar," +
        s"spill=$spill,budget=$spillBudget"

  final case class Generated(
      seed: Long,
      rows: Int,
      shape: Shape,
      sql: String,
      columns: Vector[ColumnData],
      settings: Settings,
      parquet: Boolean = false,
      rowGroupSize: Int = 8192,
      dictionary: Boolean = true,
      secondColumns: Vector[ColumnData] = Vector.empty,
      secondRows: Int = 0,
      tolerantOrdinals: Vector[Int] = Vector.empty,
  ):
    def table: Dataset[Row] =
      Dataset.fromColumns(columns.map(scarletColumn))

    /** The second table, present only for [[Shape.Join]]. */
    def secondTable: Dataset[Row] =
      Dataset.fromColumns(secondColumns.map(scarletColumn))

    /** Every registered table: `t`, plus `u` for [[Shape.Join]]. */
    def tables: Map[String, Dataset[Row]] =
      if secondColumns.isEmpty then Map("t" -> table)
      else Map("t" -> table, "u" -> secondTable)

  final case class Preview(rows: Int, shape: String)

  /** Row count and shape only. Uses the same opening draws as [[generate]]. */
  def preview(seed: Long): Preview =
    val rng = new Random(seed)
    val rows = pickRows(rng)
    val _ = pickColumns(rng)
    val _ = rng.nextInt(6)
    Preview(rows, shapeName(pickShape(rng, seed)))

  def generate(seed: Long): Generated =
    val rng = new Random(seed)
    val rows = pickRows(rng)
    val meta = pickColumns(rng)
    val nullMode = rng.nextInt(6)
    val shape = pickShape(rng, seed)
    val settings = pickSettings(rng)
    if shape == Shape.Types then
      val typed = CorrectnessTypes.columns(rng, rows, nullMode, settings.batch)
      val (statement, tolerantOrdinals) = CorrectnessTypes.statement(rng, typed)
      Generated(
        seed,
        rows,
        shape,
        statement,
        typed.toVector,
        settings,
        tolerantOrdinals = tolerantOrdinals,
      )
    else
      val columns = meta.map(column => fill(column, rows, nullMode, settings.batch))
      if shape == Shape.Join then CorrectnessJoins.generate(seed, rng, rows, settings, columns)
      else
        val sql = statement(rng, shape, columns)
        // Drawn last so each seed keeps its previous columns and statement. One case in four reads
        // a Parquet file written by DuckDB instead of an in-memory table.
        val parquet = rng.nextInt(4) == 0
        val rowGroupSize = Array(1000, 8192, 100000)(rng.nextInt(3))
        val dictionary = rng.nextBoolean()
        Generated(
          seed,
          rows,
          shape,
          sql,
          columns.toVector,
          settings,
          parquet,
          rowGroupSize,
          dictionary,
        )

  /**
   * Eight seeds of at most 1,024 rows, four project seeds in (131072, 262145], and two `types`
   * seeds of at most 1,024 rows. The search stops at seed 4000 if those counts are not met.
   */
  def ciSeeds: Vector[Long] =
    @tailrec
    def collect(
        seed: Long,
        small: Vector[Long],
        large: Vector[Long],
        types: Vector[Long],
    ): Vector[Long] =
      if small.length >= 8 && large.length >= 4 && types.length >= 2 then
        (small ++ large ++ types).distinct
      else if seed > 4000L then
        throw new IllegalStateException(
          s"ci seeds stopped at $seed with ${small.length} small and ${large.length} large",
        )
      else
        val seen = preview(seed)
        val nextSmall =
          if small.length < 8 && seen.rows <= 1024 && seen.shape != "join" then small :+ seed
          else small
        val tookSmall = nextSmall.length != small.length
        val nextLarge =
          if !tookSmall && large.length < 4 && seen.rows > 131072 && seen.rows <= 262145 &&
            seen.shape == "project"
          then large :+ seed
          else large
        val nextTypes =
          if types.length < 2 && seen.rows <= 1024 && seen.shape == "types" then types :+ seed
          else types
        collect(seed + 1L, nextSmall, nextLarge, nextTypes)
    collect(1L, Vector.empty[Long], Vector.empty[Long], Vector.empty[Long])

  def shapeName(shape: Shape): String = shape match
    case Shape.Project => "project"
    case Shape.Filter => "filter"
    case Shape.Group => "group"
    case Shape.Subqueries => "subqueries"
    case Shape.SetOps => "setops"
    case Shape.Join => "join"
    case Shape.Window => "window"
    case Shape.Order => "order"
    case Shape.Types => "types"
    case Shape.Star => "star"

  private val edges: Array[Int] =
    Array(1024, 4096, 8192, 16384, 32768, 65536, 131072, 200000, 262144)

  private val names: Array[String] = Array("k", "v", "a", "b")

  private def pickRows(rng: Random): Int =
    val roll = rng.nextInt(20)
    if roll < 10 then
      val edge = edges(rng.nextInt(edges.length))
      math.max(0, edge + rng.nextInt(3) - 1)
    else if roll < 13 then if rng.nextBoolean() then 0 else 1
    else if roll < 16 then
      val edge = if rng.nextBoolean() then 131072 else 262144
      math.max(0, edge + rng.nextInt(3) - 1)
    else if roll < 18 then math.max(0, 200000 + rng.nextInt(3) - 1)
    else if rng.nextInt(10) < 7 then 300000 + rng.nextInt(100001)
    else 300000 + rng.nextInt(700001)

  private def pickColumns(rng: Random): Array[ColMeta] =
    val count = 2 + rng.nextInt(3)
    val order = permute(names.length, rng, move = false)
    Array.tabulate(count) { index =>
      val kind = if rng.nextBoolean() then GenKind.Int32 else GenKind.Int64
      ColMeta(index, names(order(index)), kind, rng.nextInt(8))
    }

  // Buckets 4 and 5 are shared by the later shapes. Seed-derived side draws split them
  // without consuming the main draw, so a seed keeps its previous shape unless its own side
  // says otherwise. Types splits only the seeds that remain Order.
  private def pickShape(rng: Random, seed: Long): Shape =
    val joinSide = ((seed * 6364136223846793005L) >>> 32) % 2 == 0
    val setOpsSide = ((seed * 6364136223846793005L) >>> 21) % 2 == 0
    val subquerySide = ((seed * 6364136223846793005L) >>> 56) % 2 == 0
    val windowSide = ((seed * 1099511628211L) >>> 13) % 2 == 0
    val typesSide = ((seed * 2862933555777941757L) >>> 1) % 2 == 0
    val starSide = ((seed * 6364136223846793005L) >>> 7) % 2 == 0
    rng.nextInt(6) match
      case 0 | 1 => Shape.Project
      case 2 | 3 => if starSide then Shape.Star else Shape.Filter
      case 4 => if joinSide then Shape.Join else Shape.Group
      case _ =>
        if joinSide then Shape.Join
        else if setOpsSide then Shape.SetOps
        else if subquerySide then Shape.Subqueries
        else if windowSide then Shape.Window
        else if typesSide then Shape.Types
        else Shape.Order

  private def pickSettings(rng: Random): Settings =
    val threads = Array(1, 2, 4, 8)(rng.nextInt(4))
    val batch = Array(4, 1000, 8192)(rng.nextInt(3))
    val spill = rng.nextInt(5) == 0
    val budget = if rng.nextBoolean() then 1024L else 1024L * 1024L
    Settings(
      threads,
      batch,
      rng.nextBoolean(),
      rng.nextInt(4) != 0,
      spill,
      budget,
    )

  private def fill(meta: ColMeta, rows: Int, nullMode: Int, batch: Int): ColumnData =
    val values = new Array[Long](rows)
    val present = new Array[Boolean](rows)
    var row = 0
    while row < rows do
      values(row) = cellValue(row, rows, meta)
      present(row) = isPresent(row, rows, nullMode, batch)
      row += 1
    ColumnData(meta.name, meta.kind, values, present)

  private def cellValue(row: Int, rows: Int, meta: ColMeta): Long =
    val raw = meta.pattern match
      case 0 => row.toLong + meta.index
      case 1 => (row % 7).toLong + meta.index
      case 2 => if (row + meta.index) % 10 < 9 then 1L else row.toLong
      case 3 => row.toLong + meta.index.toLong
      case 4 =>
        val base = if rows == 0 then 0L else (rows - 1 - row).toLong
        base * (meta.index + 1).toLong
      case 5 => (row % 100).toLong + meta.index
      case 6 =>
        if meta.kind == GenKind.Int32 then (row.toLong * 97L + meta.index) % 100000L
        else row.toLong * 10007L + meta.index
      case _ =>
        (row + meta.index) % 5 match
          case 0 => 0L
          case 1 => -1L
          case 2 => 1L
          case 3 =>
            if meta.kind == GenKind.Int32 then Int.MaxValue.toLong else Long.MaxValue
          case _ =>
            if meta.kind == GenKind.Int32 then Int.MinValue.toLong else Long.MinValue
    if meta.kind == GenKind.Int32 then clampInt(raw) else raw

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

  private def statement(rng: Random, shape: Shape, columns: Array[ColumnData]): String =
    shape match
      case Shape.Project =>
        s"select ${selectList(rng, columns)} from ${q("t")}"
      case Shape.Filter =>
        s"select ${selectList(rng, columns)} from ${q("t")} where ${predicate(rng, columns)}"
      case Shape.Star =>
        s"select * from ${q("t")} where ${predicate(rng, columns)}"
      case Shape.Group =>
        groupSql(rng, columns)
      case Shape.Subqueries =>
        CorrectnessSubqueries.statement(rng, columns)
      case Shape.SetOps =>
        CorrectnessSetOps.statement(rng, columns)
      case Shape.Join =>
        throw new IllegalStateException("join shapes build their own statement")
      case Shape.Window =>
        CorrectnessWindows.sql(rng, columns)
      case Shape.Order =>
        CorrectnessOrder.statement(rng, columns)
      case Shape.Types =>
        throw new IllegalStateException("Types statements are built by CorrectnessTypes")

  private def selectList(rng: Random, columns: Array[ColumnData]): String =
    val qualified = rng.nextBoolean()
    items(rng, columns).map(item => itemSql(item, columns, qualified)).mkString(", ")

  private def items(rng: Random, columns: Array[ColumnData]): Vector[(Int, String)] =
    val count = columns.length
    rng.nextInt(4) match
      case 0 =>
        permute(count, rng, move = true).toVector.map { source =>
          (source, columns(source).name)
        }
      case 1 =>
        val source = if count >= 2 then 1 else 0
        Vector((source, columns(source).name))
      case 2 =>
        val second = if count >= 2 then 1 else 0
        Vector(
          (second, columns(second).name),
          (0, columns(0).name),
          (second, columns(second).name + "2"),
        )
      case _ =>
        if count >= 2 then Vector((1, columns(0).name), (0, columns(1).name))
        else Vector((0, columns(0).name))

  private def itemSql(
      item: (Int, String),
      columns: Array[ColumnData],
      qualified: Boolean,
  ): String =
    val source = columns(item._1).name
    val ref = if qualified then s"${q("t")}.${q(source)}" else q(source)
    s"$ref as ${q(item._2)}"

  private def predicate(rng: Random, columns: Array[ColumnData]): String =
    rng.nextInt(6) match
      case 0 => compare(rng, columns)
      case 1 =>
        val col = columns(rng.nextInt(columns.length))
        if rng.nextBoolean() then s"${q(col.name)} is null" else s"${q(col.name)} is not null"
      case 2 => between(rng, columns)
      case 3 => inList(rng, columns)
      case 4 => s"not (${compare(rng, columns)})"
      case _ =>
        val op = if rng.nextBoolean() then "and" else "or"
        s"${compare(rng, columns)} $op ${compare(rng, columns)}"

  private def compare(rng: Random, columns: Array[ColumnData]): String =
    val col = columns(rng.nextInt(columns.length))
    val op = Array(">", "<", ">=", "<=", "=", "<>")(rng.nextInt(6))
    s"${q(col.name)} $op ${lit(col, aPresent(col, rng))}"

  private def between(rng: Random, columns: Array[ColumnData]): String =
    val col = columns(rng.nextInt(columns.length))
    val left = aPresent(col, rng)
    val right = aPresent(col, rng)
    val low = math.min(left, right)
    val high = math.max(left, right)
    s"${q(col.name)} between ${lit(col, low)} and ${lit(col, high)}"

  private def inList(rng: Random, columns: Array[ColumnData]): String =
    val col = columns(rng.nextInt(columns.length))
    val lits = Vector.fill(3)(lit(col, aPresent(col, rng))).distinct
    s"${q(col.name)} in (${lits.mkString(", ")})"

  private def groupSql(rng: Random, columns: Array[ColumnData]): String =
    val key = columns(rng.nextInt(columns.length))
    val measure = columns(rng.nextInt(columns.length))
    val having = rng.nextInt(3) match
      case 0 => ""
      case 1 => " having count(*) > 1"
      case _ => s" having ${q(key.name)} > ${lit(key, 0L)}"
    s"select ${q(key.name)} as ${q(key.name)}, count(*) as ${q("c")}, " +
      s"min(${q(measure.name)}) as ${q("n")}, max(${q(measure.name)}) as ${q("x")}, " +
      s"sum(${q(measure.name)}) as ${q("s")} from ${q("t")} group by ${q(key.name)}$having"

  private def aPresent(col: ColumnData, rng: Random): Long =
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

  private def permute(count: Int, rng: Random, move: Boolean): Array[Int] =
    val idx = Array.tabulate(count)(identity)
    var at = count - 1
    while at > 0 do
      val swap = rng.nextInt(at + 1)
      val held = idx(at)
      idx(at) = idx(swap)
      idx(swap) = held
      at -= 1
    if move && count >= 2 && isIdentity(idx) then
      val held = idx(0)
      idx(0) = idx(1)
      idx(1) = held
    idx

  private def isIdentity(idx: Array[Int]): Boolean =
    var at = 0
    var same = true
    while at < idx.length && same do
      if idx(at) != at then same = false
      at += 1
    same

  private def scarletColumn(col: ColumnData): Column =
    val filled = allPresent(col.present)
    col.kind match
      case GenKind.Int32 =>
        val values = Array.tabulate(col.values.length)(row => col.values(row).toInt)
        if filled then Column.int32(col.name, values)
        else Column.nullableInt32(col.name, values, col.present)
      case GenKind.Int64 =>
        if filled then Column.int64(col.name, col.values)
        else Column.nullableInt64(col.name, col.values, col.present)
      case GenKind.Utf8 =>
        if filled then Column.utf8(col.name, col.texts)
        else Column.nullableUtf8(col.name, col.texts, col.present)
      case GenKind.Decimal =>
        if filled then Column.decimal(col.name, col.precision, col.scale, col.values)
        else Column.nullableDecimal(col.name, col.precision, col.scale, col.values, col.present)
      case GenKind.Date =>
        val days = Array.tabulate(col.values.length)(row => col.values(row).toInt)
        if filled then Column.date(col.name, days)
        else Column.nullableDate(col.name, days, col.present)
      case GenKind.Float64 =>
        val values = Array.tabulate(col.values.length)(row =>
          java.lang.Double.longBitsToDouble(col.values(row)),
        )
        if filled then Column.float64(col.name, values)
        else Column.nullableFloat64(col.name, values, col.present)

  private def allPresent(bits: Array[Boolean]): Boolean =
    var at = 0
    var filled = true
    while at < bits.length && filled do
      if !bits(at) then filled = false
      at += 1
    filled

  /**
   * Every generated name is a lowercase identifier. Quotes would be part of the name Scarlet looks
   * up, so `from "t"` does not find the registered table `t`.
   */
  private def q(name: String): String = name
