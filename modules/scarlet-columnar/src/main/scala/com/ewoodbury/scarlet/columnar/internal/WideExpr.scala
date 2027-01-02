package com.ewoodbury.scarlet.columnar.internal

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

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
 * [[com.ewoodbury.scarlet.core.internal.CompareOp.text]], including `LIKE`. A date compare orders
 * days, a timestamp compare orders microseconds, and a null on either side leaves the result null.
 * A binary or uuid compare is equality or inequality only and refuses an ordered operator by name.
 * A cast to DATE or TIMESTAMP parses the I/O text forms, truncates a timestamp toward its day,
 * flooring before the epoch. A searched case reads the chosen arm: a null condition yields null
 * and the unchosen arm is not read. Casts are the same Java conversions the row path uses. A
 * literal fills every row and `IS NULL` is never null.
 */
private[scarlet] object WideExpr:

  def append(
      batch: ColumnBatch,
      fields: Vector[ColumnField],
      expr: ColumnExpr,
      name: String,
  ): (Vector[ColumnField], ColumnBatch) =
    if NarrowPipeline.fuses(fields, expr) then
      return NarrowPipeline.run(fields, batch, Vector(NarrowPipeline.Step.Compute(expr, name)))
    val kind = ColumnExpr.checked(expr, fields, name)
    val column = Decimal128Expr.build(batch, expr, kind).getOrElse(build(batch, expr, kind))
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
      case ColumnExpr.Mean(sum, count) =>
        DecimalMean.column(at(batch, sum), at(batch, count), length)
      case ColumnExpr.Round(input, digits) =>
        round(at(batch, input), digits, kind, length)
      case ColumnExpr.Sqrt(input) =>
        mathUnary(at(batch, input), length, value => Math.sqrt(value))
      case ColumnExpr.Power(left, right) =>
        mathBinary(at(batch, left), at(batch, right), length, Math.pow)
      case ColumnExpr.Ln(input) =>
        mathUnary(at(batch, input), length, value => Math.log(value))
      case ColumnExpr.Log10(input) =>
        mathUnary(at(batch, input), length, value => Math.log10(value))
      case ColumnExpr.Log2(input) =>
        mathUnary(at(batch, input), length, value => Math.log(value) / Math.log(2.0))
      case ColumnExpr.Cbrt(input) =>
        mathUnary(at(batch, input), length, value => Math.cbrt(value))
      case ColumnExpr.LogBase(base, value) =>
        mathBinary(at(batch, base), at(batch, value), length, (b, v) => Math.log(v) / Math.log(b))
      case ColumnExpr.Exp(input) =>
        mathUnary(at(batch, input), length, value => Math.exp(value))
      case ColumnExpr.Lit(value) =>
        literal(value, length)
      case ColumnExpr.ListLit(kind, values) =>
        WideList.literal(kind, values, length)
      case ColumnExpr.ListBuild(kind, elements) =>
        WideList.build(kind, elements.map(element => at(batch, element)), length)
      case ColumnExpr.ListConcat(kind, inputs, skipNull) =>
        ListKernels.concat(kind, inputs.map(at(batch, _)), skipNull, length)
      case ColumnExpr.ListAppend(kind, input, value, front) =>
        ListKernels.append(kind, at(batch, input), at(batch, value), front, length)
      case ColumnExpr.ListFlatten(kind, input) =>
        ListKernels.flatten(kind, at(batch, input), length)
      case ColumnExpr.ListResize(kind, input, count, fill) =>
        ListKernels.resize(
          kind,
          at(batch, input),
          at(batch, count),
          fill.map(at(batch, _)),
          length,
        )
      case ColumnExpr.ListReverse(kind, input) =>
        ListKernels.reverse(kind, at(batch, input), length)
      case ColumnExpr.ListRepeat(kind, input, count) =>
        ListKernels.repeat(kind, at(batch, input), at(batch, count), length)
      case ColumnExpr.Compare(op, left, right) =>
        compare(batch, op, left, right, length)
      case ColumnExpr.Cast(input, to) =>
        WideCast.cast(at(batch, input), to, length)
      case ColumnExpr.TryCast(input, to) =>
        WideTryCast.tryCast(at(batch, input), to, length)
      case ColumnExpr.Len(input) =>
        WideText.length(at(batch, input), length)
      case ColumnExpr.Substr(input, start, units) =>
        WideText.slice(at(batch, input), start, units, length)
      case ColumnExpr.Host(input) =>
        WideText.host(at(batch, input), length)
      case ColumnExpr.RegexpMatches(input, pattern) =>
        WideText.regexpMatches(at(batch, input), pattern, length)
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
      case ColumnExpr.Md5(input) =>
        WideText.md5(at(batch, input), length)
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
      case ColumnExpr.DateDiff(part, left, right) =>
        WideDate.diff(at(batch, left), at(batch, right), part, length)
      case ColumnExpr.MakeDate(year, month, day) =>
        WideDate.makeDate(at(batch, year), at(batch, month), at(batch, day), length)
      case ColumnExpr.LastDay(input) =>
        WideDate.lastDay(at(batch, input), length)
      case ColumnExpr.MicrosOf(input) =>
        WideDate.epochMicros(at(batch, input), length)
      case ColumnExpr.ToTimestamp(input) =>
        WideDate.epochTimestamp(at(batch, input), length)
      case ColumnExpr.UserCall(function, args, mask) =>
        WideUserCall.column(batch, function, args, mask, length)
      case ColumnExpr.Case(condition, thenArm, elseArm) =>
        WideCase.column(batch, condition, thenArm, elseArm, kind, length)
      case ColumnExpr.IsNull(input) =>
        isNull(at(batch, input), length)
      case ColumnExpr.IsTrue(input) =>
        isTrue(at(batch, input), length)
      case ColumnExpr.Floor(input) =>
        rounding(at(batch, input), length, floor = true)
      case ColumnExpr.Ceil(input) =>
        rounding(at(batch, input), length, floor = false)
      case ColumnExpr.Sign(input) =>
        signOf(at(batch, input), length)
      case ColumnExpr.Field(input, place) =>
        NestedAccess.field(at(batch, input), place, length)
      case ColumnExpr.Element(input, index) =>
        NestedAccess.element(at(batch, input), at(batch, index), length)
      case ColumnExpr.Lookup(input, key) =>
        NestedAccess.lookup(at(batch, input), at(batch, key), length)
      case ColumnExpr.Size(input) =>
        NestedAccess.size(at(batch, input), length)
      case ColumnExpr.HasElement(input, value) =>
        NestedAccess.hasElement(at(batch, input), at(batch, value), length)
      case ColumnExpr.And(_, _) | ColumnExpr.Or(_, _) | ColumnExpr.Not(_) | ColumnExpr.Half(_, _) |
          ColumnExpr.Rem(_, _) =>
        throw new IllegalStateException(s"$expr is computed by NarrowPipeline")

  /** Half away from zero to `digits` fractional digits; a negative count rounds to tens. */
  private def round(column: Column, digits: Int, kind: ColumnKind, length: Int): Column =
    column match
      case values: Int32Column if kind == ColumnKind.Int32 => roundInts(values, digits, length)
      case values: Int64Column if kind == ColumnKind.Int64 => roundLongs(values, digits, length)
      case values: Float32Column if kind == ColumnKind.Float32 =>
        roundFloats(values, digits, length)
      case values: Float64Column if kind == ColumnKind.Float64 =>
        roundDoubles(values, digits, length)
      case values: DecimalColumn =>
        kind match
          case ColumnKind.Decimal(precision, _) =>
            roundDecimal(values, digits, precision, values.scale, length)
          case other => throw new IllegalArgumentException(s"round result $other")
      case _ => throw new IllegalArgumentException(s"round result $kind")

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def roundInts(column: Int32Column, digits: Int, length: Int): Column =
    if digits >= 0 then Int32Column.of(column.values.clone(), column.validity, length)
    else
      val live = presence(column)
      val out = new Array[Int](length)
      var row = 0
      while (row < length) {
        if (live.isValid(row)) then
          out(row) =
            try roundToPower(column.values(row).toLong, -digits).intValueExact()
            catch
              case _: ArithmeticException =>
                throw new IllegalArgumentException(
                  s"round of ${column.values(row)} to tens does not fit an int",
                )
        row += 1
      }
      Int32Column.of(out, live, length)

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def roundLongs(column: Int64Column, digits: Int, length: Int): Column =
    if digits >= 0 then Int64Column.of(column.values.clone(), column.validity, length)
    else
      val live = presence(column)
      val out = new Array[Long](length)
      var row = 0
      while (row < length) {
        if (live.isValid(row)) then
          out(row) =
            try roundToPower(column.values(row), -digits).longValueExact()
            catch
              case _: ArithmeticException =>
                throw new IllegalArgumentException(
                  s"round of ${column.values(row)} to tens does not fit a long",
                )
        row += 1
      }
      Int64Column.of(out, live, length)

  /** `value` rounded half away from zero to a multiple of `10^places`, in exact arithmetic. */
  private def roundToPower(value: Long, places: Int): java.math.BigInteger =
    val factor = java.math.BigInteger.TEN.pow(places)
    val whole = java.math.BigInteger.valueOf(value)
    val parts = whole.divideAndRemainder(factor)
    val quotient = parts(0)
    val remainder = parts(1)
    val half = factor.divide(java.math.BigInteger.TWO)
    val adjusted =
      if remainder.abs().compareTo(half) >= 0 then
        if whole.signum() < 0 then quotient.subtract(java.math.BigInteger.ONE)
        else quotient.add(java.math.BigInteger.ONE)
      else quotient
    adjusted.multiply(factor)

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def roundFloats(column: Float32Column, digits: Int, length: Int): Column =
    val live = presence(column)
    val out = new Array[Float](length)
    var row = 0
    while (row < length) {
      if (live.isValid(row)) then
        val value = column.values(row)
        out(row) =
          if !java.lang.Float.isFinite(value) then value
          else
            java.math.BigDecimal
              .valueOf(value.toDouble)
              .setScale(digits, java.math.RoundingMode.HALF_UP)
              .floatValue()
      row += 1
    }
    Float32Column.of(out, live, length)

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def roundDoubles(column: Float64Column, digits: Int, length: Int): Column =
    val live = presence(column)
    val out = new Array[Double](length)
    var row = 0
    while (row < length) {
      if (live.isValid(row)) then
        val value = column.values(row)
        out(row) =
          if !java.lang.Double.isFinite(value) then value
          else
            // The number itself and not its shortest text: 8.575 is below the tie, as in DuckDB.
            new java.math.BigDecimal(value)
              .setScale(digits, java.math.RoundingMode.HALF_UP)
              .doubleValue()
      row += 1
    }
    Float64Column.of(out, live, length)

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def roundDecimal(
      column: DecimalColumn,
      digits: Int,
      precision: Int,
      scale: Int,
      length: Int,
  ): Column =
    val targetScale = math.min(scale, math.max(digits, 0))
    if digits >= scale then
      DecimalColumn.of(precision, scale, column.values.clone(), column.validity, length)
    else
      val gap = scale - targetScale
      val live = presence(column)
      val out = new Array[Long](length)
      if gap > DecimalRules.MaxPrecision then
        // Every stored value is below half a step of the target power, so it rounds to zero.
        var row = 0
        while (row < length) {
          out(row) = 0L
          row += 1
        }
      else
        val divisor = DecimalRules.pow10(gap)
        var row = 0
        while (row < length) {
          if (live.isValid(row)) then
            val value = column.values(row)
            val quotient = value / divisor
            val remainder = value % divisor
            val adjusted =
              if (math.abs(remainder) * 2L >= divisor) then
                if value < 0 then quotient - 1L else quotient + 1L
              else quotient
            if !DecimalRules.fits(adjusted, precision) then
              throw new IllegalArgumentException(
                s"decimal value does not fit precision $precision",
              )
            out(row) = adjusted
          row += 1
        }
      DecimalColumn.of(precision, targetScale, out, live, length)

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
    case ColumnKind.Float32 =>
      float32(at(batch, left), at(batch, right), length, add, sub, div)
    case ColumnKind.Decimal(_, _) =>
      val op: DecimalRules.Op =
        if (add) then DecimalRules.Op.AddCapped
        else if (sub) then DecimalRules.Op.SubtractCapped
        else if (div) then DecimalRules.Op.Divide
        else DecimalRules.Op.Multiply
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
    val lp = presence(left)
    val rp = presence(right)
    val out = new Array[Float](length)
    val present = new Array[Boolean](length)
    var row = 0
    while (row < length) {
      if (lp.isValid(row) && rp.isValid(row)) then
        present(row) = true
        out(row) =
          if (add) then lv(row) + rv(row)
          else if (sub) then lv(row) - rv(row)
          else if (div) then lv(row) / rv(row)
          else lv(row) * rv(row)
      row += 1
    }
    Float32Column.of(out, Validity.packed(present), length)

  /**
   * A `Math` function of one int or float column; a null input stays null, and domain violations
   * keep the Java result (NaN or infinity), as DuckDB returns.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def mathUnary(input: Column, length: Int, fn: Double => Double): Column =
    val out = new Array[Double](length)
    val present = new Array[Boolean](length)
    val live = presence(input)
    var row = 0
    while row < length do
      if live.isValid(row) then
        present(row) = true
        out(row) = fn(castDouble(input, row))
      row += 1
    Float64Column.of(out, Validity.packed(present), length)

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def mathBinary(
      left: Column,
      right: Column,
      length: Int,
      fn: (Double, Double) => Double,
  ): Column =
    val out = new Array[Double](length)
    val present = new Array[Boolean](length)
    val leftLive = presence(left)
    val rightLive = presence(right)
    var row = 0
    while row < length do
      if leftLive.isValid(row) && rightLive.isValid(row) then
        present(row) = true
        out(row) = fn(castDouble(left, row), castDouble(right, row))
      row += 1
    Float64Column.of(out, Validity.packed(present), length)

  // The constant binary fill walks the rows by index; a while loop avoids an iterator allocation.
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def literal(value: ColumnLiteral, length: Int): Column =
    val present = Validity.allValid(length)
    value match
      case ColumnLiteral.Int32(number) =>
        val values = new Array[Int](length)
        java.util.Arrays.fill(values, number)
        Int32Column.of(values, present, length)
      case ColumnLiteral.Int64(number) =>
        val values = new Array[Long](length)
        java.util.Arrays.fill(values, number)
        Int64Column.of(values, present, length)
      case ColumnLiteral.Float64(number) =>
        val values = new Array[Double](length)
        java.util.Arrays.fill(values, number)
        Float64Column.of(values, present, length)
      case ColumnLiteral.Float32(number) =>
        val values = new Array[Float](length)
        java.util.Arrays.fill(values, number)
        Float32Column.of(values, present, length)
      case ColumnLiteral.Bool(flag) =>
        val byte: Byte = if (flag) then 1.toByte else 0.toByte
        val values = new Array[Byte](length)
        java.util.Arrays.fill(values, byte)
        BoolColumn.of(values, present, length)
      case ColumnLiteral.Decimal(precision, scale, number) =>
        val values = new Array[Long](length)
        java.util.Arrays.fill(values, number)
        DecimalColumn.of(precision, scale, values, present, length)
      case ColumnLiteral.Utf8(text) =>
        require(text != null, "a string literal must not be null")
        if length == 0 then DictUtf8Column.of(Array.empty[String], Array.emptyIntArray, present, 0)
        else DictUtf8Column.of(Array(text), new Array[Int](length), present, length)
      case ColumnLiteral.Date(days) =>
        val values = new Array[Int](length)
        java.util.Arrays.fill(values, days)
        DateColumn.of(values, present, length)
      case ColumnLiteral.Timestamp(micros) =>
        val values = new Array[Long](length)
        java.util.Arrays.fill(values, micros)
        TimestampColumn.of(values, present, length)
      case ColumnLiteral.Time(micros) =>
        val values = new Array[Long](length)
        java.util.Arrays.fill(values, micros)
        TimeColumn.of(values, present, length)
      case ColumnLiteral.Binary(value) =>
        val bytes = value.toArray
        val size = bytes.length
        val offsets = Array.tabulate(length + 1)(row => row * size)
        val flat = new Array[Byte](length * size)
        var row = 0
        while (row < length) {
          System.arraycopy(bytes, 0, flat, row * size, size)
          row += 1
        }
        BinaryColumn.of(offsets, flat, present, length)
      case ColumnLiteral.Uuid(msb, lsb) =>
        UuidColumn.of(
          Array.tabulate(length)(_ => msb),
          Array.tabulate(length)(_ => lsb),
          present,
          length,
        )
      case ColumnLiteral.Int32s(_) | ColumnLiteral.Int64s(_) | ColumnLiteral.Float64s(_) |
          ColumnLiteral.Float32s(_) | ColumnLiteral.Bools(_) | ColumnLiteral.Utf8s(_) |
          ColumnLiteral.Dates(_) | ColumnLiteral.Timestamps(_) | ColumnLiteral.Times(_) |
          ColumnLiteral.Binaries(_) | ColumnLiteral.Uuids(_, _) | ColumnLiteral.Decimals(_, _, _) |
          ColumnLiteral.WideDecimal(_, _, _) =>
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
      case (leftDates: DateColumn, rightDates: DateColumn) =>
        return compareDays(op, leftDates, rightDates, length)
      case (leftStamps: TimestampColumn, rightStamps: TimestampColumn) =>
        return compareLongs(
          op,
          leftStamps,
          leftStamps.values,
          rightStamps,
          rightStamps.values,
          length,
        )
      case (leftTimes: TimeColumn, rightTimes: TimeColumn) =>
        return compareLongs(op, leftTimes, leftTimes.values, rightTimes, rightTimes.values, length)
      case (leftBinary: BinaryColumn, rightBinary: BinaryColumn) =>
        return compareBinary(op, leftBinary, rightBinary, length)
      case (leftUuid: UuidColumn, rightUuid: UuidColumn) =>
        return compareUuid(op, leftUuid, rightUuid, length)
      case _ => ()
    val kind = ColumnExpr.wider(kindOf(leftColumn), kindOf(rightColumn))
    if (!kind.contains(ColumnKind.Float32)) then
      throw new IllegalArgumentException(s"compare result $kind")
    val out = new Array[Byte](length)
    val present = new Array[Boolean](length)
    val lp = presence(leftColumn)
    val rp = presence(rightColumn)
    val lv = floats(leftColumn, length)
    val rv = floats(rightColumn, length)
    var row = 0
    while (row < length) {
      if (lp.isValid(row) && rp.isValid(row)) then
        present(row) = true
        if (FloatOrder.passes(op, lv(row).toDouble, rv(row).toDouble)) then out(row) = 1.toByte
      row += 1
    }
    BoolColumn.of(out, Validity.packed(present), length)

  /**
   * A date compares with a date and a timestamp with a timestamp, in storage units. A null on
   * either side leaves the result null. A pattern compare is refused, as it is for every kind.
   */
  private def orderedDays(op: CompareOp, left: Int, right: Int): Boolean = op match
    case CompareOp.Gt => left > right
    case CompareOp.Ge => left >= right
    case CompareOp.Lt => left < right
    case CompareOp.Le => left <= right
    case CompareOp.Eq => left == right
    case CompareOp.Ne => left != right
    case CompareOp.Like | CompareOp.Unlike =>
      throw new IllegalArgumentException("a pattern is not ordered")

  private def orderedLongs(op: CompareOp, left: Long, right: Long): Boolean = op match
    case CompareOp.Gt => left > right
    case CompareOp.Ge => left >= right
    case CompareOp.Lt => left < right
    case CompareOp.Le => left <= right
    case CompareOp.Eq => left == right
    case CompareOp.Ne => left != right
    case CompareOp.Like | CompareOp.Unlike =>
      throw new IllegalArgumentException("a pattern is not ordered")

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def compareDays(
      op: CompareOp,
      left: DateColumn,
      right: DateColumn,
      length: Int,
  ): Column =
    val out = new Array[Byte](length)
    val lv = left.values
    val rv = right.values
    val leftAll = Validity.livePresent(left.validity, length)
    val rightAll = Validity.livePresent(right.validity, length)
    if leftAll && rightAll then
      var row = 0
      while row < length do
        if orderedDays(op, lv(row), rv(row)) then out(row) = 1.toByte
        row += 1
      BoolColumn.of(out, Validity.allValid(length), length)
    else
      val lw = left.validity.words
      val rw = right.validity.words
      val present = new Array[Boolean](length)
      var row = 0
      while row < length do
        if (leftAll || Validity.isSet(lw, row)) && (rightAll || Validity.isSet(rw, row)) then
          present(row) = true
          if orderedDays(op, lv(row), rv(row)) then out(row) = 1.toByte
        row += 1
      BoolColumn.of(out, Validity.packed(present), length)

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def compareLongs(
      op: CompareOp,
      left: Column,
      leftValues: Array[Long],
      right: Column,
      rightValues: Array[Long],
      length: Int,
  ): Column =
    val out = new Array[Byte](length)
    val leftAll = Validity.livePresent(left.validity, length)
    val rightAll = Validity.livePresent(right.validity, length)
    if leftAll && rightAll then
      var row = 0
      while row < length do
        if orderedLongs(op, leftValues(row), rightValues(row)) then out(row) = 1.toByte
        row += 1
      BoolColumn.of(out, Validity.allValid(length), length)
    else
      val lw = left.validity.words
      val rw = right.validity.words
      val present = new Array[Boolean](length)
      var row = 0
      while row < length do
        if (leftAll || Validity.isSet(lw, row)) && (rightAll || Validity.isSet(rw, row)) then
          present(row) = true
          if orderedLongs(op, leftValues(row), rightValues(row)) then out(row) = 1.toByte
        row += 1
      BoolColumn.of(out, Validity.packed(present), length)

  // The compare fills the bool bytes by index; a while loop avoids an iterator allocation.
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def compareBinary(
      op: CompareOp,
      left: BinaryColumn,
      right: BinaryColumn,
      length: Int,
  ): Column =
    if op != CompareOp.Eq && op != CompareOp.Ne then
      throw ScarletFailure.unsupported(s"$op on Binary is not supported")
    val out = new Array[Byte](length)
    val present = new Array[Boolean](length)
    val lp = presence(left)
    val rp = presence(right)
    val equality = op == CompareOp.Eq
    var row = 0
    while (row < length) {
      if (lp.isValid(row) && rp.isValid(row)) then
        present(row) = true
        val same = java.util.Arrays.equals(
          left.bytes,
          left.offsets(row),
          left.offsets(row + 1),
          right.bytes,
          right.offsets(row),
          right.offsets(row + 1),
        )
        if (if equality then same else !same) then out(row) = 1.toByte
      row += 1
    }
    BoolColumn.of(out, Validity.packed(present), length)

  // The compare fills the bool bytes by index; a while loop avoids an iterator allocation.
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def compareUuid(
      op: CompareOp,
      left: UuidColumn,
      right: UuidColumn,
      length: Int,
  ): Column =
    if op != CompareOp.Eq && op != CompareOp.Ne then
      throw ScarletFailure.unsupported(s"$op on Uuid is not supported")
    val out = new Array[Byte](length)
    val present = new Array[Boolean](length)
    val lp = presence(left)
    val rp = presence(right)
    val equality = op == CompareOp.Eq
    var row = 0
    while (row < length) {
      if (lp.isValid(row) && rp.isValid(row)) then
        present(row) = true
        val same = left.msbs(row) == right.msbs(row) && left.lssbs(row) == right.lssbs(row)
        if (if equality then same else !same) then out(row) = 1.toByte
      row += 1
    }
    BoolColumn.of(out, Validity.packed(present), length)

  private def asDecimal(column: Column, length: Int): Column =
    WideCast.asDecimal(column, length)

  private def exactDecimal(left: Column, right: Column): Boolean =
    WideCast.exactDecimal(left, right)

  private def castDouble(column: Column, row: Int): Double =
    WideCast.castDouble(column, row)

  private[scarlet] def textAt(column: Column, row: Int): String = column match
    case texts: DictUtf8Column => texts.texts(texts.codes(row))
    case other =>
      throw ScarletFailure.user(s"cannot cast ${other.logicalType} to an integer")

  private[scarlet] def intOf(text: String): Int =
    try whole(text).intValueExact()
    catch case _: ArithmeticException => outOfRange(text, "INT32")

  private[scarlet] def longOf(text: String): Long =
    try whole(text).longValueExact()
    catch case _: ArithmeticException => outOfRange(text, "INT64")

  private def whole(text: String): java.math.BigDecimal =
    val body = trimmed(text)
    if body.isEmpty then notNumber(text)
    WideNumberText.wholeOf(body).getOrElse(notNumber(text))

  private inline def parseOf[A](text: String)(inline parse: String => A): A =
    try parse(bodyOf(text))
    catch case _: NumberFormatException => notNumber(text)

  private[scarlet] def doubleOf(text: String): Double =
    parseOf(text) { body =>
      WideTryCastSources.named(body).getOrElse(java.lang.Double.parseDouble(body))
    }

  private[scarlet] def floatOf(text: String): Float =
    parseOf(text) { body =>
      WideTryCastSources.named(body).map(_.toFloat).getOrElse(java.lang.Float.parseFloat(body))
    }

  private def bodyOf(text: String): String =
    val body = trimmed(text)
    if body.isEmpty then notNumber(text) else body

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def trimmed(text: String): String =
    var start = 0
    var end = text.length
    while start < end && Character.isWhitespace(text.charAt(start)) do start += 1
    while end > start && Character.isWhitespace(text.charAt(end - 1)) do end -= 1
    if start == 0 && end == text.length then text else text.substring(start, end)

  private def notNumber(text: String): Nothing =
    throw ScarletFailure.user(s"$text is not a number")

  private def outOfRange(text: String, kind: String): Nothing =
    throw ScarletFailure.user(s"$text does not fit in an $kind")

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def floats(column: Column, length: Int): Array[Float] = column match
    case values: Float32Column => values.values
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

  /**
   * Floor or ceil of one numeric column. An int or long becomes a double, a float or double rounds
   * in its own kind, and a decimal drops its scale. A null stays null.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def rounding(column: Column, length: Int, floor: Boolean): Column =
    val live = presence(column)
    column match
      case values: Int32Column =>
        val out = new Array[Double](length)
        var row = 0
        while (row < length) {
          if (live.isValid(row)) then
            out(row) =
              if (floor) then math.floor(values.values(row).toDouble)
              else math.ceil(values.values(row).toDouble)
          row += 1
        }
        Float64Column.of(out, live, length)
      case values: Int64Column =>
        val out = new Array[Double](length)
        var row = 0
        while (row < length) {
          if (live.isValid(row)) then
            out(row) =
              if (floor) then math.floor(values.values(row).toDouble)
              else math.ceil(values.values(row).toDouble)
          row += 1
        }
        Float64Column.of(out, live, length)
      case values: Float32Column =>
        val out = new Array[Float](length)
        var row = 0
        while (row < length) {
          if (live.isValid(row)) then
            out(row) =
              if (floor) then math.floor(values.values(row).toDouble).toFloat
              else math.ceil(values.values(row).toDouble).toFloat
          row += 1
        }
        Float32Column.of(out, live, length)
      case values: Float64Column =>
        val out = new Array[Double](length)
        var row = 0
        while (row < length) {
          if (live.isValid(row)) then
            out(row) =
              if (floor) then math.floor(values.values(row)) else math.ceil(values.values(row))
          row += 1
        }
        Float64Column.of(out, live, length)
      case values: DecimalColumn =>
        val divisor = DecimalRules.pow10(values.scale)
        val out = new Array[Long](length)
        var row = 0
        while (row < length) {
          if (live.isValid(row)) then
            val unscaled = values.values(row)
            val quotient = unscaled / divisor
            val rest = unscaled % divisor
            out(row) =
              if (floor && rest != 0L && unscaled < 0L) then quotient - 1L
              else if (!floor && rest != 0L && unscaled > 0L) then quotient + 1L
              else quotient
          row += 1
        }
        DecimalColumn.of(values.precision, 0, out, live, length)
      case other =>
        throw new IllegalArgumentException(
          s"floor or ceil of ${other.logicalType} is not supported",
        )

  /** -1, 0, or 1 for a negative, zero, or positive numeric column, as int32. A null stays null. */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def signOf(column: Column, length: Int): Column =
    val live = presence(column)
    val out = new Array[Int](length)
    var row = 0
    while (row < length) {
      if (live.isValid(row)) then
        out(row) = column match
          case values: Int32Column =>
            if (values.values(row) < 0) then -1 else if (values.values(row) > 0) then 1 else 0
          case values: Int64Column =>
            if (values.values(row) < 0L) then -1 else if (values.values(row) > 0L) then 1 else 0
          case values: Float32Column =>
            if (values.values(row) < 0.0f) then -1
            else if (values.values(row) > 0.0f) then 1
            else 0
          case values: Float64Column =>
            if (values.values(row) < 0.0) then -1 else if (values.values(row) > 0.0) then 1 else 0
          case values: DecimalColumn =>
            if (values.values(row) < 0L) then -1 else if (values.values(row) > 0L) then 1 else 0
          case other =>
            throw new IllegalArgumentException(s"sign of ${other.logicalType} is not supported")
      row += 1
    }
    Int32Column.of(out, live, length)

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def isNull(column: Column, length: Int): Column =
    val live = presence(column)
    val out = new Array[Byte](length)
    var row = 0
    while (row < length) {
      if (!live.isValid(row)) then out(row) = 1.toByte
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

  /** The column's own validity. Callers read it with `isValid(row)`; no copy is made. */
  private[scarlet] def presence(column: Column): Validity = column.validity

  /**
   * The column's validity over its first `length` rows. Shares the column's words when its
   * capacity already fits; a longer validity is trimmed to `length` so a column factory built for
   * `length` rows accepts it.
   */
  private[scarlet] def presence(column: Column, length: Int): Validity =
    if (column.validity.capacity <= length) then column.validity
    else Validity.prefix(column.validity, length)

  private def at(batch: ColumnBatch, ordinal: Int): Column =
    batch.columns
      .lift(ordinal)
      .getOrElse(
        throw new IllegalArgumentException(s"column $ordinal outside width ${batch.columns.size}"),
      )

  private[internal] def kindOf(column: Column): ColumnKind = column.logicalType match
    case LogicalType.Int32 => ColumnKind.Int32
    case LogicalType.Int64 => ColumnKind.Int64
    case LogicalType.Float64 => ColumnKind.Float64
    case LogicalType.Bool => ColumnKind.Bool
    case LogicalType.Utf8Dict => ColumnKind.Utf8
    case LogicalType.Float32 => ColumnKind.Float32
    case LogicalType.Date => ColumnKind.Date
    case LogicalType.Timestamp => ColumnKind.Timestamp
    case LogicalType.Time => ColumnKind.Time
    case LogicalType.Binary => ColumnKind.Binary
    case LogicalType.Uuid => ColumnKind.Uuid
    case LogicalType.Decimal(precision, scale) => ColumnKind.Decimal(precision, scale)
    case LogicalType.Nested(kind) => kind
