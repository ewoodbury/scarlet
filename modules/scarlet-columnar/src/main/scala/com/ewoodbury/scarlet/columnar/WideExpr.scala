package com.ewoodbury.scarlet.columnar

import com.ewoodbury.scarlet.core.*

/**
 * Appends one computed column to a wide batch.
 *
 * Arithmetic uses the wider input: double, then float, then long, then int. A compare yields bool.
 * A null input leaves an arithmetic, compare, cast, or function result null, and that slot unread.
 * `AND` is false when either side is false, and `OR` is true when either side is true. `NOT` of
 * null is null. Divide uses that same widening and refuses a present zero divisor. A decimal add,
 * subtract, or multiply stays exact. An int or a long beside a decimal is promoted, and a decimal
 * beside a float becomes a double. A decimal divide stores 18 digits at a scale from 4 through 8
 * and rounds half away from zero. `length` of a string is that string's UTF-16 length. `substring`
 * uses those same units, and a start past the end is empty. A string compare uses
 * [[com.ewoodbury.scarlet.core.CompareOp.text]], including `LIKE`. A searched case reads the
 * chosen arm: a null condition yields null, and the unchosen arm is not read. Casts are the same
 * Java conversions the row path uses. A literal fills every row and is never null. `IS NULL` is a
 * bool that is never null: true when the input is null, false when it is present.
 */
object WideExpr:

  def append(
      batch: ColumnBatch,
      fields: Vector[ColumnField],
      expr: ColumnExpr,
      name: String,
  ): (Vector[ColumnField], ColumnBatch) =
    val kind = ColumnExpr.checked(expr, fields, name)
    val column = build(batch, expr, kind)
    val outFields = fields :+ ColumnField(name, kind)
    val columns = batch.columns :+ column
    (outFields, new ColumnBatch(columns.map(_.logicalType), columns, batch.length))

  private def build(batch: ColumnBatch, expr: ColumnExpr, kind: ColumnKind): Column =
    val length = batch.length
    expr match
      case ColumnExpr.Add(left, right) =>
        arithmetic(batch, left, right, kind, length, add = true, sub = false, div = false)
      case ColumnExpr.Sub(left, right) =>
        arithmetic(batch, left, right, kind, length, add = false, sub = true, div = false)
      case ColumnExpr.Mul(left, right) =>
        arithmetic(batch, left, right, kind, length, add = false, sub = false, div = false)
      case ColumnExpr.Div(left, right) =>
        arithmetic(batch, left, right, kind, length, add = false, sub = false, div = true)
      case ColumnExpr.Lit(value) =>
        literal(value, length)
      case ColumnExpr.Compare(op, left, right) =>
        compare(batch, op, left, right, length)
      case ColumnExpr.And(left, right) =>
        bools(batch, left, right, length, and = true)
      case ColumnExpr.Or(left, right) =>
        bools(batch, left, right, length, and = false)
      case ColumnExpr.Not(input) =>
        negate(batch, input, length)
      case ColumnExpr.Cast(input, to) =>
        cast(at(batch, input), to, length)
      case ColumnExpr.Len(input) =>
        WideText.length(at(batch, input), length)
      case ColumnExpr.Substr(input, start, units) =>
        WideText.slice(at(batch, input), start, units, length)
      case ColumnExpr.Host(input) =>
        WideText.host(at(batch, input), length)
      case ColumnExpr.Upper(input) =>
        WideText.upper(at(batch, input), length)
      case ColumnExpr.Lower(input) =>
        WideText.lower(at(batch, input), length)
      case ColumnExpr.Trim(input, end, None) =>
        WideText.trim(at(batch, input), end, length)
      case ColumnExpr.Trim(input, end, Some(chars)) =>
        WideText.trim(at(batch, input), at(batch, chars), end, length)
      case ColumnExpr.Concat(left, right, skipNull) =>
        WideText.concat(at(batch, left), at(batch, right), skipNull, length)
      case ColumnExpr.ConcatWs(sep, parts) =>
        WideText.concatWs(at(batch, sep), parts.map(part => at(batch, part)), length)
      case ColumnExpr.Left(input, count) =>
        WideText.left(at(batch, input), at(batch, count), length)
      case ColumnExpr.Right(input, count) =>
        WideText.right(at(batch, input), at(batch, count), length)
      case ColumnExpr.StartsWith(input, prefix) =>
        WideText.startsWith(at(batch, input), at(batch, prefix), length)
      case ColumnExpr.EndsWith(input, suffix) =>
        WideText.endsWith(at(batch, input), at(batch, suffix), length)
      case ColumnExpr.Contains(input, needle) =>
        WideText.contains(at(batch, input), at(batch, needle), length)
      case ColumnExpr.Position(input, needle) =>
        WideText.position(at(batch, input), at(batch, needle), length)
      case ColumnExpr.Replace(input, from, to) =>
        WideText.replace(at(batch, input), at(batch, from), at(batch, to), length)
      case ColumnExpr.Translate(input, from, to) =>
        WideText.translate(at(batch, input), at(batch, from), at(batch, to), length)
      case ColumnExpr.Ascii(input) =>
        WideText.ascii(at(batch, input), length)
      case ColumnExpr.Chr(input) =>
        WideText.chr(at(batch, input), length)
      case ColumnExpr.SplitPart(input, delim, index) =>
        WideText.splitPart(at(batch, input), at(batch, delim), at(batch, index), length)
      case ColumnExpr.Repeat(input, count) =>
        WideText.repeat(at(batch, input), at(batch, count), length)
      case ColumnExpr.Reverse(input) =>
        WideText.reverse(at(batch, input), length)
      case ColumnExpr.Lpad(input, width, pad) =>
        WideText.lpad(at(batch, input), at(batch, width), at(batch, pad), length)
      case ColumnExpr.Rpad(input, width, pad) =>
        WideText.rpad(at(batch, input), at(batch, width), at(batch, pad), length)
      case ColumnExpr.Minute(input) =>
        WideEpoch.minute(at(batch, input), length)
      case ColumnExpr.TruncMinute(input) =>
        WideEpoch.truncate(at(batch, input), length)
      case ColumnExpr.Year(input) =>
        WideDate.year(at(batch, input), length)
      case ColumnExpr.Month(input) =>
        WideDate.month(at(batch, input), length)
      case ColumnExpr.Day(input) =>
        WideDate.day(at(batch, input), length)
      case ColumnExpr.Hour(input) =>
        WideDate.hour(at(batch, input), length)
      case ColumnExpr.Second(input) =>
        WideDate.second(at(batch, input), length)
      case ColumnExpr.Dow(input) =>
        WideDate.dow(at(batch, input), length)
      case ColumnExpr.Doy(input) =>
        WideDate.doy(at(batch, input), length)
      case ColumnExpr.Quarter(input) =>
        WideDate.quarter(at(batch, input), length)
      case ColumnExpr.Week(input) =>
        WideDate.week(at(batch, input), length)
      case ColumnExpr.Isodow(input) =>
        WideDate.isodow(at(batch, input), length)
      case ColumnExpr.Isoyear(input) =>
        WideDate.isoyear(at(batch, input), length)
      case ColumnExpr.Case(condition, thenArm, elseArm) =>
        WideCase.column(batch, condition, thenArm, elseArm, kind, length)
      case ColumnExpr.IsNull(input) =>
        isNull(at(batch, input), length)
      case ColumnExpr.IsTrue(input) =>
        isTrue(at(batch, input), length)

  private def arithmetic(
      batch: ColumnBatch,
      left: Int,
      right: Int,
      kind: ColumnKind,
      length: Int,
      add: Boolean,
      sub: Boolean,
      div: Boolean,
  ): Column = kind match
    case ColumnKind.Int32 =>
      int32(at(batch, left), at(batch, right), length, add, sub, div)
    case ColumnKind.Int64 =>
      int64(at(batch, left), at(batch, right), length, add, sub, div)
    case ColumnKind.Float32 =>
      float32(at(batch, left), at(batch, right), length, add, sub, div)
    case ColumnKind.Float64 =>
      float64(at(batch, left), at(batch, right), length, add, sub, div)
    case ColumnKind.Decimal(_, _) =>
      val op: (Long, Int, Int, Long, Int, Int) => (Long, ColumnKind) =
        if (add) then DecimalRules.add
        else if (sub) then DecimalRules.subtract
        else if (div) then DecimalRules.divide
        else DecimalRules.multiply
      WideDecimal.arithmetic(
        asDecimal(at(batch, left), length),
        asDecimal(at(batch, right), length),
        kind,
        length,
        op,
      )
    case _ =>
      throw new IllegalArgumentException(s"arithmetic result $kind")

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def int32(
      left: Column,
      right: Column,
      length: Int,
      add: Boolean,
      sub: Boolean,
      div: Boolean,
  ): Column =
    val lv = ints(left, length)
    val rv = ints(right, length)
    val lp = presence(left, length)
    val rp = presence(right, length)
    val out = new Array[Int](length)
    val present = new Array[Boolean](length)
    var row = 0
    while (row < length) {
      if (lp(row) && rp(row)) then
        present(row) = true
        out(row) =
          if (add) then lv(row) + rv(row)
          else if (sub) then lv(row) - rv(row)
          else if (div) then divInt(lv(row), rv(row))
          else lv(row) * rv(row)
      row += 1
    }
    Int32Column.of(out, packed(present), length)

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def int64(
      left: Column,
      right: Column,
      length: Int,
      add: Boolean,
      sub: Boolean,
      div: Boolean,
  ): Column =
    val lv = longs(left, length)
    val rv = longs(right, length)
    val lp = presence(left, length)
    val rp = presence(right, length)
    val out = new Array[Long](length)
    val present = new Array[Boolean](length)
    var row = 0
    while (row < length) {
      if (lp(row) && rp(row)) then
        present(row) = true
        out(row) =
          if (add) then lv(row) + rv(row)
          else if (sub) then lv(row) - rv(row)
          else if (div) then divLong(lv(row), rv(row))
          else lv(row) * rv(row)
      row += 1
    }
    Int64Column.of(out, packed(present), length)

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def float32(
      left: Column,
      right: Column,
      length: Int,
      add: Boolean,
      sub: Boolean,
      div: Boolean,
  ): Column =
    val lv = floats(left, length)
    val rv = floats(right, length)
    val lp = presence(left, length)
    val rp = presence(right, length)
    val out = new Array[Float](length)
    val present = new Array[Boolean](length)
    var row = 0
    while (row < length) {
      if (lp(row) && rp(row)) then
        present(row) = true
        out(row) =
          if (add) then lv(row) + rv(row)
          else if (sub) then lv(row) - rv(row)
          else if (div) then divFloat(lv(row), rv(row))
          else lv(row) * rv(row)
      row += 1
    }
    Float32Column.of(out, packed(present), length)

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def float64(
      left: Column,
      right: Column,
      length: Int,
      add: Boolean,
      sub: Boolean,
      div: Boolean,
  ): Column =
    val lv = doubles(left, length)
    val rv = doubles(right, length)
    val lp = presence(left, length)
    val rp = presence(right, length)
    val out = new Array[Double](length)
    val present = new Array[Boolean](length)
    var row = 0
    while (row < length) {
      if (lp(row) && rp(row)) then
        present(row) = true
        out(row) =
          if (add) then lv(row) + rv(row)
          else if (sub) then lv(row) - rv(row)
          else if (div) then divDouble(lv(row), rv(row))
          else lv(row) * rv(row)
      row += 1
    }
    Float64Column.of(out, packed(present), length)

  private def divInt(left: Int, right: Int): Int =
    if (right == 0) then refuseZero() else left / right

  private def divLong(left: Long, right: Long): Long =
    if (right == 0L) then refuseZero() else left / right

  private def divFloat(left: Float, right: Float): Float =
    if (right == 0.0f) then refuseZero() else left / right

  private def divDouble(left: Double, right: Double): Double =
    if (right == 0.0) then refuseZero() else left / right

  private def refuseZero(): Nothing =
    throw new IllegalArgumentException("divide by zero")

  private def literal(value: ColumnLiteral, length: Int): Column =
    val present = Validity.allValid(length)
    value match
      case ColumnLiteral.Int32(number) =>
        Int32Column.of(Array.tabulate(length)(_ => number), present, length)
      case ColumnLiteral.Int64(number) =>
        Int64Column.of(Array.tabulate(length)(_ => number), present, length)
      case ColumnLiteral.Float64(number) =>
        Float64Column.of(Array.tabulate(length)(_ => number), present, length)
      case ColumnLiteral.Bool(flag) =>
        val byte: Byte = if (flag) then 1.toByte else 0.toByte
        BoolColumn.of(Array.tabulate(length)(_ => byte), present, length)
      case ColumnLiteral.Decimal(precision, scale, number) =>
        DecimalColumn.of(precision, scale, Array.tabulate(length)(_ => number), present, length)
      case ColumnLiteral.Utf8(text) =>
        require(text != null, "a string literal must not be null")
        DictUtf8Column.allValid(Array.fill(length)(text))
      case ColumnLiteral.Int32s(_) | ColumnLiteral.Int64s(_) | ColumnLiteral.Float64s(_) |
          ColumnLiteral.Bools(_) | ColumnLiteral.Utf8s(_) | ColumnLiteral.Decimals(_, _, _) =>
        throw new IllegalArgumentException("a list is not a computed column")

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def compare(
      batch: ColumnBatch,
      op: CompareOp,
      left: Int,
      right: Int,
      length: Int,
  ): Column =
    val leftColumn = at(batch, left)
    val rightColumn = at(batch, right)
    if (exactDecimal(leftColumn, rightColumn)) then
      return WideDecimal.compare(
        asDecimal(leftColumn, length),
        asDecimal(rightColumn, length),
        op,
        length,
      )
    (leftColumn, rightColumn) match
      case (leftText: DictUtf8Column, rightText: DictUtf8Column) =>
        return WideText.compare(leftText, rightText, op, length)
      case _ => ()
    val kind =
      if (decimalFloat(leftColumn, rightColumn)) then ColumnKind.Float64
      else
        ColumnExpr
          .wider(kindOf(leftColumn), kindOf(rightColumn))
          .getOrElse(throw new IllegalArgumentException(s"$op is not numeric"))
    val out = new Array[Byte](length)
    val present = new Array[Boolean](length)
    val lp = presence(leftColumn, length)
    val rp = presence(rightColumn, length)
    kind match
      case ColumnKind.Int32 =>
        val lv = ints(leftColumn, length)
        val rv = ints(rightColumn, length)
        var row = 0
        while (row < length) {
          if (lp(row) && rp(row)) then
            present(row) = true
            if (relate(op, lv(row), rv(row))) then out(row) = 1.toByte
          row += 1
        }
      case ColumnKind.Int64 =>
        val lv = longs(leftColumn, length)
        val rv = longs(rightColumn, length)
        var row = 0
        while (row < length) {
          if (lp(row) && rp(row)) then
            present(row) = true
            if (relate(op, lv(row), rv(row))) then out(row) = 1.toByte
          row += 1
        }
      case ColumnKind.Float32 =>
        val lv = floats(leftColumn, length)
        val rv = floats(rightColumn, length)
        var row = 0
        while (row < length) {
          if (lp(row) && rp(row)) then
            present(row) = true
            if (relate(op, lv(row), rv(row))) then out(row) = 1.toByte
          row += 1
        }
      case ColumnKind.Float64 =>
        val lv = doubles(leftColumn, length)
        val rv = doubles(rightColumn, length)
        var row = 0
        while (row < length) {
          if (lp(row) && rp(row)) then
            present(row) = true
            if (relate(op, lv(row), rv(row))) then out(row) = 1.toByte
          row += 1
        }
      case _ =>
        throw new IllegalArgumentException(s"compare result $kind")
    BoolColumn.of(out, packed(present), length)

  private def relate(op: CompareOp, left: Int, right: Int): Boolean = op match
    case CompareOp.Gt => left > right
    case CompareOp.Ge => left >= right
    case CompareOp.Lt => left < right
    case CompareOp.Le => left <= right
    case CompareOp.Eq => left == right
    case CompareOp.Ne => left != right
    case CompareOp.Like | CompareOp.Unlike =>
      throw new IllegalArgumentException("a pattern is not ordered")

  private def relate(op: CompareOp, left: Long, right: Long): Boolean = op match
    case CompareOp.Gt => left > right
    case CompareOp.Ge => left >= right
    case CompareOp.Lt => left < right
    case CompareOp.Le => left <= right
    case CompareOp.Eq => left == right
    case CompareOp.Ne => left != right
    case CompareOp.Like | CompareOp.Unlike =>
      throw new IllegalArgumentException("a pattern is not ordered")

  private def relate(op: CompareOp, left: Float, right: Float): Boolean = op match
    case CompareOp.Gt => left > right
    case CompareOp.Ge => left >= right
    case CompareOp.Lt => left < right
    case CompareOp.Le => left <= right
    case CompareOp.Eq => left == right
    case CompareOp.Ne => left != right
    case CompareOp.Like | CompareOp.Unlike =>
      throw new IllegalArgumentException("a pattern is not ordered")

  private def relate(op: CompareOp, left: Double, right: Double): Boolean = op match
    case CompareOp.Gt => left > right
    case CompareOp.Ge => left >= right
    case CompareOp.Lt => left < right
    case CompareOp.Le => left <= right
    case CompareOp.Eq => left == right
    case CompareOp.Ne => left != right
    case CompareOp.Like | CompareOp.Unlike =>
      throw new IllegalArgumentException("a pattern is not ordered")

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def bools(
      batch: ColumnBatch,
      left: Int,
      right: Int,
      length: Int,
      and: Boolean,
  ): Column =
    val lv = boolBytes(at(batch, left), length)
    val rv = boolBytes(at(batch, right), length)
    val lp = presence(at(batch, left), length)
    val rp = presence(at(batch, right), length)
    val out = new Array[Byte](length)
    val present = new Array[Boolean](length)
    var row = 0
    while (row < length) {
      val leftOn = lp(row)
      val rightOn = rp(row)
      if (and) then
        if ((leftOn && !flag(lv(row))) || (rightOn && !flag(rv(row)))) then present(row) = true
        else if (leftOn && rightOn) then
          present(row) = true
          out(row) = 1.toByte
      else if ((leftOn && flag(lv(row))) || (rightOn && flag(rv(row)))) then
        present(row) = true
        out(row) = 1.toByte
      else if (leftOn && rightOn) then present(row) = true
      row += 1
    }
    BoolColumn.of(out, packed(present), length)

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def negate(batch: ColumnBatch, input: Int, length: Int): Column =
    val values = boolBytes(at(batch, input), length)
    val live = presence(at(batch, input), length)
    val out = new Array[Byte](length)
    var row = 0
    while (row < length) {
      if (live(row) && !flag(values(row))) then out(row) = 1.toByte
      row += 1
    }
    BoolColumn.of(out, packed(live), length)

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def cast(column: Column, to: ColumnKind, length: Int): Column =
    val live = presence(column, length)
    to match
      case ColumnKind.Int32 =>
        val out = new Array[Int](length)
        var row = 0
        while (row < length) {
          if (live(row)) then out(row) = castInt(column, row)
          row += 1
        }
        Int32Column.of(out, packed(live), length)
      case ColumnKind.Int64 =>
        val out = new Array[Long](length)
        var row = 0
        while (row < length) {
          if (live(row)) then out(row) = castLong(column, row)
          row += 1
        }
        Int64Column.of(out, packed(live), length)
      case ColumnKind.Float32 =>
        val out = new Array[Float](length)
        var row = 0
        while (row < length) {
          if (live(row)) then out(row) = castFloat(column, row)
          row += 1
        }
        Float32Column.of(out, packed(live), length)
      case ColumnKind.Float64 =>
        val out = new Array[Double](length)
        var row = 0
        while (row < length) {
          if (live(row)) then out(row) = castDouble(column, row)
          row += 1
        }
        Float64Column.of(out, packed(live), length)
      case ColumnKind.Decimal(precision, scale) =>
        WideDecimal.castFrom(column, precision, scale, length)
      case ColumnKind.Utf8 =>
        DictUtf8Column.fromNullable(
          (0 until length).map(row => if live(row) then Some(castText(column, row)) else None),
        )
      case _ =>
        throw new IllegalArgumentException(s"cannot cast to $to")

  private def castText(column: Column, row: Int): String = column match
    case values: Int32Column => values.values(row).toString
    case values: Int64Column => values.values(row).toString
    case values: BoolColumn => (values.values(row) != 0).toString
    case texts: DictUtf8Column => texts.dictionary(texts.codes(row))
    case _ => throw new IllegalArgumentException(s"cannot cast ${column.logicalType} to varchar")

  private def castInt(column: Column, row: Int): Int = column match
    case values: Int32Column => values.values(row)
    case values: Int64Column => values.values(row).toInt
    case values: Float32Column => values.values(row).toInt
    case values: Float64Column => values.values(row).toInt
    case _ => throw new IllegalArgumentException(s"cannot cast ${column.logicalType} to int")

  private def castLong(column: Column, row: Int): Long = column match
    case values: Int32Column => values.values(row).toLong
    case values: Int64Column => values.values(row)
    case values: Float32Column => values.values(row).toLong
    case values: Float64Column => values.values(row).toLong
    case values: DecimalColumn => DecimalRules.toLong(values.values(row), values.scale)
    case _ => throw new IllegalArgumentException(s"cannot cast ${column.logicalType} to long")

  private def asDecimal(column: Column, length: Int): Column = column match
    case values: DecimalColumn => values
    case _: Int32Column =>
      WideDecimal.castFrom(column, DecimalRules.Int32Precision, 0, length)
    case _: Int64Column =>
      WideDecimal.castFrom(column, DecimalRules.MaxPrecision, 0, length)
    case other =>
      throw new IllegalArgumentException(s"expected a decimal, found ${other.logicalType}")

  private def exactDecimal(left: Column, right: Column): Boolean =
    decimalFamily(left) && decimalFamily(right) && (isDecimalColumn(left) || isDecimalColumn(
      right,
    ))

  private def decimalFamily(column: Column): Boolean = column match
    case _: DecimalColumn | _: Int32Column | _: Int64Column => true
    case _ => false

  private def isDecimalColumn(column: Column): Boolean = column match
    case _: DecimalColumn => true
    case _ => false

  private def decimalFloat(left: Column, right: Column): Boolean =
    (isDecimalColumn(left) && isFloatColumn(right)) ||
      (isDecimalColumn(right) && isFloatColumn(left))

  private def isFloatColumn(column: Column): Boolean = column match
    case _: Float64Column | _: Float32Column => true
    case _ => false

  private def castFloat(column: Column, row: Int): Float = column match
    case values: Int32Column => values.values(row).toFloat
    case values: Int64Column => values.values(row).toFloat
    case values: Float32Column => values.values(row)
    case values: Float64Column => values.values(row).toFloat
    case _ => throw new IllegalArgumentException(s"cannot cast ${column.logicalType} to float")

  private def castDouble(column: Column, row: Int): Double = column match
    case values: Int32Column => values.values(row).toDouble
    case values: Int64Column => values.values(row).toDouble
    case values: Float32Column => values.values(row).toDouble
    case values: Float64Column => values.values(row)
    case values: DecimalColumn => DecimalRules.toDouble(values.values(row), values.scale)
    case _ => throw new IllegalArgumentException(s"cannot cast ${column.logicalType} to double")

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def ints(column: Column, length: Int): Array[Int] = column match
    case values: Int32Column =>
      val out = new Array[Int](length)
      var row = 0
      while (row < length) {
        out(row) = values.values(row)
        row += 1
      }
      out
    case _ =>
      throw new IllegalArgumentException(s"expected an int, found ${column.logicalType}")

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def longs(column: Column, length: Int): Array[Long] = column match
    case values: Int64Column =>
      val out = new Array[Long](length)
      var row = 0
      while (row < length) {
        out(row) = values.values(row)
        row += 1
      }
      out
    case values: Int32Column =>
      val out = new Array[Long](length)
      var row = 0
      while (row < length) {
        out(row) = values.values(row).toLong
        row += 1
      }
      out
    case _ =>
      throw new IllegalArgumentException(s"expected an int or long, found ${column.logicalType}")

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def floats(column: Column, length: Int): Array[Float] = column match
    case values: Float32Column =>
      val out = new Array[Float](length)
      var row = 0
      while (row < length) {
        out(row) = values.values(row)
        row += 1
      }
      out
    case values: Int32Column =>
      val out = new Array[Float](length)
      var row = 0
      while (row < length) {
        out(row) = values.values(row).toFloat
        row += 1
      }
      out
    case values: Int64Column =>
      val out = new Array[Float](length)
      var row = 0
      while (row < length) {
        out(row) = values.values(row).toFloat
        row += 1
      }
      out
    case _ =>
      throw new IllegalArgumentException(s"expected a float input, found ${column.logicalType}")

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def doubles(column: Column, length: Int): Array[Double] = column match
    case values: Float64Column =>
      val out = new Array[Double](length)
      var row = 0
      while (row < length) {
        out(row) = values.values(row)
        row += 1
      }
      out
    case values: Float32Column =>
      val out = new Array[Double](length)
      var row = 0
      while (row < length) {
        out(row) = values.values(row).toDouble
        row += 1
      }
      out
    case values: Int64Column =>
      val out = new Array[Double](length)
      var row = 0
      while (row < length) {
        out(row) = values.values(row).toDouble
        row += 1
      }
      out
    case values: Int32Column =>
      val out = new Array[Double](length)
      var row = 0
      while (row < length) {
        out(row) = values.values(row).toDouble
        row += 1
      }
      out
    case values: DecimalColumn =>
      val out = new Array[Double](length)
      var row = 0
      while (row < length) {
        out(row) = DecimalRules.toDouble(values.values(row), values.scale)
        row += 1
      }
      out
    case _ =>
      throw new IllegalArgumentException(s"expected a numeric input, found ${column.logicalType}")

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def boolBytes(column: Column, length: Int): Array[Byte] = column match
    case values: BoolColumn =>
      val out = new Array[Byte](length)
      var row = 0
      while (row < length) {
        out(row) = values.values(row)
        row += 1
      }
      out
    case _ =>
      throw new IllegalArgumentException(s"expected a bool, found ${column.logicalType}")

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def isNull(column: Column, length: Int): Column =
    val live = presence(column, length)
    val out = new Array[Byte](length)
    var row = 0
    while (row < length) {
      if (!live(row)) then out(row) = 1.toByte
      row += 1
    }
    BoolColumn.of(out, Validity.allValid(length), length)

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def isTrue(column: Column, length: Int): Column = column match
    case flags: BoolColumn =>
      val out = new Array[Byte](length)
      var row = 0
      while row < length do
        if flags.isValid(row) && flags.values(row) == 1.toByte then out(row) = 1.toByte
        row += 1
      BoolColumn.of(out, Validity.allValid(length), length)
    case _ =>
      throw new IllegalArgumentException(s"expected a bool, found ${column.logicalType}")

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def presence(column: Column, length: Int): Array[Boolean] =
    val bits = new Array[Boolean](length)
    var row = 0
    while (row < length) {
      bits(row) = column.isValid(row)
      row += 1
    }
    bits

  private def packed(bits: Array[Boolean]): Validity =
    Validity.pack(bits.length, row => bits(row))

  private def flag(byte: Byte): Boolean = byte match
    case 1 => true
    case 0 => false
    case other => throw new IllegalArgumentException(s"bool byte $other is not 0 or 1")

  private def at(batch: ColumnBatch, ordinal: Int): Column =
    require(
      ordinal >= 0 && ordinal < batch.columns.size,
      s"column $ordinal outside width ${batch.columns.size}",
    )
    batch.columns(ordinal)

  private def kindOf(column: Column): ColumnKind = column.logicalType match
    case LogicalType.Int32 => ColumnKind.Int32
    case LogicalType.Int64 => ColumnKind.Int64
    case LogicalType.Float64 => ColumnKind.Float64
    case LogicalType.Bool => ColumnKind.Bool
    case LogicalType.Utf8Dict => ColumnKind.Utf8
    case LogicalType.Float32 => ColumnKind.Float32
    case LogicalType.Decimal(precision, scale) => ColumnKind.Decimal(precision, scale)
