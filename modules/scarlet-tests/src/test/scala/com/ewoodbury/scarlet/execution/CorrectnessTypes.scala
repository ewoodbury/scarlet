package com.ewoodbury.scarlet.execution

import java.util.Random

import CorrectnessGen.{ColumnData, GenKind}

/**
 * The `types` shape (assignment 1273): Utf8, Decimal(p, s) with p at most 18, Date and Float64
 * columns alongside the int kinds, all with the usual null modes. Registered as `Shape.Types` in
 * [[CorrectnessGen]]; everything else stays in that object.
 *
 * `values` carries the unscaled decimal, the epoch days, or the double bits; `texts` carries the
 * Utf8 values row by row. Float64 SUM and AVG outputs are reported through the returned tolerant
 * ordinals so `CorrectnessSearch` compares them with a relative tolerance of 1e-9 and every other
 * Float64 value exactly.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Var",
    "org.wartremover.warts.SeqApply",
  ),
)
object CorrectnessTypes:

  private val names: Array[String] = Array("k", "v", "a", "b")

  private val pool: Array[String] =
    Array("", "a", "ada", "z", "é", "héllo", "日本", "x y", "it's", "line", "aa", "zz", "9", "0")

  private val kinds: Array[GenKind] =
    Array(
      GenKind.Utf8,
      GenKind.Decimal,
      GenKind.Date,
      GenKind.Float64,
      GenKind.Int32,
      GenKind.Int64,
    )

  private val newKinds: Array[GenKind] =
    Array(GenKind.Utf8, GenKind.Decimal, GenKind.Date, GenKind.Float64)

  def columns(rng: Random, rows: Int, nullMode: Int, batch: Int): Array[ColumnData] =
    val count = 2 + rng.nextInt(3)
    val order = permute(names.length, rng, move = false)
    Array.tabulate(count) { index =>
      val kind =
        if index == 0 then newKinds(rng.nextInt(newKinds.length))
        else kinds(rng.nextInt(kinds.length))
      val (precision, scale) =
        if kind == GenKind.Decimal then decimalShape(rng) else (0, 0)
      fill(
        index,
        names(order(index)),
        kind,
        rng.nextInt(8),
        rows,
        nullMode,
        batch,
        precision,
        scale,
      )
    }

  private def decimalShape(rng: Random): (Int, Int) =
    val precision = Array(4, 6, 10, 18)(rng.nextInt(4))
    val scales = Array(0, 2, 4).filter(_ < precision)
    (precision, scales(rng.nextInt(scales.length)))

  private def fill(
      index: Int,
      name: String,
      kind: GenKind,
      pattern: Int,
      rows: Int,
      nullMode: Int,
      batch: Int,
      precision: Int,
      scale: Int,
  ): ColumnData =
    val values = new Array[Long](rows)
    val present = new Array[Boolean](rows)
    val texts = if kind == GenKind.Utf8 then new Array[String](rows) else Array.empty[String]
    var row = 0
    while row < rows do
      values(row) = cellValue(row, rows, index, kind, pattern, precision, scale)
      if kind == GenKind.Utf8 then texts(row) = textValue(row, pattern)
      present(row) = isPresent(row, rows, nullMode, batch)
      row += 1
    ColumnData(name, kind, values, present, precision, scale, texts)

  private def cellValue(
      row: Int,
      rows: Int,
      index: Int,
      kind: GenKind,
      pattern: Int,
      precision: Int,
      scale: Int,
  ): Long =
    kind match
      case GenKind.Utf8 =>
        row.toLong
      case GenKind.Decimal =>
        val limit = pow10(precision - scale) - 1L
        pattern match
          case 0 => (row.toLong + index) % (limit + 1L) - limit / 2L
          case 1 => (row % 7).toLong - 3L
          case 2 => if (row + index) % 10 < 9 then 1L else limit
          case 3 => -limit
          case 4 =>
            val base = if rows == 0 then 0L else (rows - 1 - row).toLong
            (base % (limit + 1L)) - limit / 2L
          case 5 => (row % 100).toLong - 50L
          case 6 => if row % 5 == 0 then limit else -limit
          case _ =>
            (row % 5) match
              case 0 => 0L
              case 1 => -1L
              case 2 => 1L
              case 3 => pow10(scale)
              case _ => -pow10(scale)
      case GenKind.Date =>
        clampDate(
          pattern match
            case 0 => row.toLong - 18262L
            case 1 => (row % 365).toLong - 182L
            case 2 => if (row + index) % 10 < 9 then 0L else 19723L
            case 3 => -row.toLong - index
            case 4 => if rows == 0 then 0L else (rows - 1 - row).toLong - 18262L
            case 5 => (row % 100).toLong - 50L
            case 6 => if row % 5 == 0 then 36525L else -36526L
            case _ =>
              (row % 5) match
                case 0 => 0L
                case 1 => -1L
                case 2 => 1L
                case 3 => 19723L
                case _ => -25567L,
        )
      case GenKind.Float64 =>
        java.lang.Double.doubleToLongBits(floatValue(row, pattern))
      case GenKind.Int32 =>
        clampInt((row.toLong * 97L + index) % 100000L)
      case GenKind.Int64 =>
        row.toLong * 10007L + index

  private def floatValue(row: Int, pattern: Int): Double =
    pattern match
      case 0 => (row % 100).toDouble / 10.0
      case 1 => row.toDouble
      case 2 => if row % 10 < 9 then 1.5 else row.toDouble
      case 3 => -row.toDouble
      case 4 => (row % 100).toDouble - 50.0
      case 5 => (row % 7).toDouble / 3.0
      case 6 => if row % 5 == 0 then Double.MaxValue else -Double.MaxValue
      case _ =>
        (row % 5) match
          case 0 => 0.0
          case 1 => -1.0
          case 2 => 0.5
          case 3 => Double.NaN
          case _ => Double.PositiveInfinity

  private def textValue(row: Int, pattern: Int): String =
    pattern match
      case 0 => pool(row % pool.length)
      case 1 => pool((row % 5))
      case 2 => if (row % 10) < 9 then "ada" else "日本"
      case 3 => pool((row % 3))
      case 4 => pool((pool.length - 1 - row % pool.length) % pool.length)
      case 5 => pool(row % 4)
      case 6 => if row % 5 == 0 then "" else "z"
      case _ =>
        (row % 5) match
          case 0 => ""
          case 1 => "é"
          case 2 => "héllo"
          case 3 => "it's"
          case _ => "x y"

  /** DuckDB `DATE` spans 1677-12-27 to 5882-12-31; generated days stay inside it. */
  private def clampDate(days: Long): Long =
    math.max(-10957L, math.min(2921920L, days))

  private def clampInt(value: Long): Long =
    if value > Int.MaxValue then Int.MaxValue.toLong
    else if value < Int.MinValue then Int.MinValue.toLong
    else value

  private def pow10(exponent: Int): Long =
    var out = 1L
    var at = 0
    while at < exponent do
      out *= 10L
      at += 1
    out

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

  /** Project, filter, or group over the typed columns. Returns the SQL and tolerant ordinals. */
  def statement(rng: Random, columns: Array[ColumnData]): (String, Vector[Int]) =
    rng.nextInt(6) match
      case 0 | 1 => (s"select ${selectList(rng, columns)} from t", Vector.empty[Int])
      case 2 | 3 =>
        (
          s"select ${selectList(rng, columns)} from t where ${predicate(rng, columns)}",
          Vector.empty[Int],
        )
      case _ => groupSql(rng, columns)

  private def selectList(rng: Random, columns: Array[ColumnData]): String =
    val qualified = rng.nextBoolean()
    val chosen = items(rng, columns)
    chosen.map(item => itemSql(item, columns, qualified)).mkString(", ")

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
    val ref = if qualified then s"t.$source" else source
    s"$ref as ${item._2}"

  private def groupSql(rng: Random, columns: Array[ColumnData]): (String, Vector[Int]) =
    val keys = columns.filter(_.kind != GenKind.Float64)
    val measures = columns.filter(isNumeric)
    if keys.isEmpty || measures.isEmpty then
      (s"select ${selectList(rng, columns)} from t", Vector.empty[Int])
    else
      val key = keys(rng.nextInt(keys.length))
      val measure = measures(rng.nextInt(measures.length))
      val having =
        if rng.nextInt(3) == 0 then ""
        else if rng.nextBoolean() then " having count(*) > 1"
        else if isNumeric(key) then s" having ${key.name} > ${lit(key, 0L)}"
        else ""
      val tolerant =
        if measure.kind == GenKind.Float64 then Vector(4, 5) else Vector.empty[Int]
      val sql =
        s"select ${key.name} as ${key.name}, count(*) as c, min(${measure.name}) as n, " +
          s"max(${measure.name}) as x, sum(${measure.name}) as s, avg(${measure.name}) as g " +
          s"from t group by ${key.name}$having"
      (sql, tolerant)

  private def isNumeric(column: ColumnData): Boolean =
    column.kind match
      case GenKind.Int32 | GenKind.Int64 | GenKind.Decimal | GenKind.Float64 => true
      case _ => false

  private def predicate(rng: Random, columns: Array[ColumnData]): String =
    rng.nextInt(6) match
      case 0 => compare(rng, columns)
      case 1 =>
        val col = columns(rng.nextInt(columns.length))
        if rng.nextBoolean() then s"${col.name} is null" else s"${col.name} is not null"
      case 2 => between(rng, columns)
      case 3 => inList(rng, columns)
      case 4 => s"not (${compare(rng, columns)})"
      case _ =>
        val op = if rng.nextBoolean() then "and" else "or"
        s"${compare(rng, columns)} $op ${compare(rng, columns)}"

  private def compare(rng: Random, columns: Array[ColumnData]): String =
    val col = columns(rng.nextInt(columns.length))
    val op = Array(">", "<", ">=", "<=", "=", "<>")(rng.nextInt(6))
    s"${col.name} $op ${lit(col, aPresent(col, rng))}"

  private def between(rng: Random, columns: Array[ColumnData]): String =
    val col = columns(rng.nextInt(columns.length))
    val left = aPresent(col, rng)
    val right = aPresent(col, rng)
    val low = math.min(left, right)
    val high = math.max(left, right)
    s"${col.name} between ${lit(col, low)} and ${lit(col, high)}"

  private def inList(rng: Random, columns: Array[ColumnData]): String =
    val col = columns(rng.nextInt(columns.length))
    val lits = Vector.fill(3)(lit(col, aPresent(col, rng))).distinct
    s"${col.name} in (${lits.mkString(", ")})"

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
    col.kind match
      case GenKind.Int32 => s"${value.toInt}"
      case GenKind.Int64 =>
        if value == Long.MinValue then "(-9223372036854775807 - 1)" else s"$value"
      case GenKind.Decimal => decimalLiteral(value, col.scale)
      case GenKind.Date => s"DATE '${java.time.LocalDate.ofEpochDay(value).toString}'"
      case GenKind.Float64 =>
        val decoded = java.lang.Double.longBitsToDouble(value)
        if decoded.isNaN then "0.0"
        else if decoded.isInfinite then "0.0"
        else s"$decoded"
      case GenKind.Utf8 => quote(textAt(col, value))

  private def textAt(col: ColumnData, value: Long): String =
    if col.texts.isEmpty || value < 0 || value >= col.texts.length then ""
    else col.texts(value.toInt)

  private def quote(text: String): String =
    "'" + text.replace("'", "''") + "'"

  private def decimalLiteral(unscaled: Long, scale: Int): String =
    val sign = if unscaled < 0 then "-" else ""
    val digits = math.abs(unscaled).toString
    if scale == 0 then sign + digits
    else
      val padded = ("0" * math.max(0, scale + 1 - digits.length)) + digits
      val split = padded.length - scale
      sign + padded.substring(0, split) + "." + padded.substring(split)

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
