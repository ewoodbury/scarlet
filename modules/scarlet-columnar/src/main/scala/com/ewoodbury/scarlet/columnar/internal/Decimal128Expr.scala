package com.ewoodbury.scarlet.columnar.internal

import java.math.{BigDecimal, BigInteger, RoundingMode}

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

/**
 * Expressions and filters over decimal columns whose kind has more than 18 digits, as a sum has.
 *
 * [[WideExpr]] and [[NarrowPipeline]] send every step here that reads or makes such a column. The
 * rules are those of [[WideDecimal]] with 38 digits in place of 18: add, subtract and multiply are
 * exact, a divide keeps a scale from 4 through 8 and rounds half away from zero, and a result past
 * 38 digits refuses. A function that works on doubles reads the closest double. Columns whose
 * values all fit one long use one-long loops when no result can pass 18 digits.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var", "org.wartremover.warts.Null"))
private[columnar] object Decimal128Expr:

  /** True when the declared precision of this kind is past 18 digits. */
  def long(kind: ColumnKind): Boolean = kind match
    case ColumnKind.Decimal(precision, _) => precision > DecimalRules.MaxPrecision
    case _ => false

  def long(column: Column): Boolean = column match
    case decimal: DecimalColumn => decimal.precision > DecimalRules.MaxPrecision
    case _ => false

  /** The computed column, or None when `expr` neither reads nor makes a decimal of this kind. */
  def build(batch: ColumnBatch, expr: ColumnExpr, kind: ColumnKind): Option[Column] =
    val reads = ColumnExpr.operands(expr).exists(at => batch.columns.lift(at).exists(long))
    Option.when(reads || long(kind))(column(batch, expr, kind))

  private def column(batch: ColumnBatch, expr: ColumnExpr, kind: ColumnKind): Column =
    val length = batch.length
    def at(ordinal: Int): Column = ColumnKernel.columnAt(batch, ordinal)
    (expr, kind) match
      case (ColumnExpr.Add(left, right), ColumnKind.Decimal(precision, scale)) =>
        add(exact(at(left)), exact(at(right)), 1L, precision, scale, length)
      case (ColumnExpr.Sub(left, right), ColumnKind.Decimal(precision, scale)) =>
        add(exact(at(left)), exact(at(right)), -1L, precision, scale, length)
      case (ColumnExpr.Mul(left, right), ColumnKind.Decimal(precision, scale)) =>
        multiply(exact(at(left)), exact(at(right)), precision, scale, length)
      case (ColumnExpr.Div(left, right), ColumnKind.Decimal(precision, scale)) =>
        divide(exact(at(left)), exact(at(right)), precision, scale, length)
      case (ColumnExpr.Mean(sum, count), ColumnKind.Float64) =>
        DecimalMean.column(at(sum), at(count), length)
      case (ColumnExpr.Compare(op, left, right), _) if whole(at(left)) && whole(at(right)) =>
        compare(op, exact(at(left)), exact(at(right)), length)
      case (ColumnExpr.Round(input, digits), ColumnKind.Decimal(precision, scale)) =>
        rounded(exact(at(input)), digits, precision, scale, length)
      case (ColumnExpr.Floor(input), ColumnKind.Decimal(precision, _)) =>
        rescaled(exact(at(input)), precision, 0, RoundingMode.FLOOR, length)
      case (ColumnExpr.Ceil(input), ColumnKind.Decimal(precision, _)) =>
        rescaled(exact(at(input)), precision, 0, RoundingMode.CEILING, length)
      case (ColumnExpr.Sign(input), _) => sign(exact(at(input)), length)
      case (ColumnExpr.Case(condition, thenArm, elseArm), ColumnKind.Decimal(precision, scale)) =>
        choose(at(condition), thenArm.map(at), elseArm.map(at), precision, scale, length)
      case (ColumnExpr.Lit(literal), ColumnKind.Decimal(precision, scale)) =>
        val value = LiteralFold.cellOf(literal).flatMap(Decimal38.decimalOf).map(_.unscaledValue)
        Decimal128.build(precision, scale, length)(_ => value.orNull)
      case (ColumnExpr.Cast(input, to), _) => cast(at(input), to, length)
      case (ColumnExpr.TryCast(input, to), _) => tryCast(at(input), to, length)
      case _ => overDoubles(batch, expr)

  /** Runs `expr` with each such input as the closest double. */
  private def overDoubles(batch: ColumnBatch, expr: ColumnExpr): Column =
    val columns = batch.columns.map {
      case decimal: DecimalColumn if long(decimal) => doubles(decimal, batch.length)
      case other => other
    }
    val schema = columns.map(_.logicalType)
    val fields = schema.map(logical => ColumnField("c", WideBatch.kindOfType(logical))).toVector
    val (_, out) =
      WideExpr.append(new ColumnBatch(schema, columns, batch.length), fields, expr, "result")
    ColumnKernel.columnAt(out, columns.length)

  private def whole(column: Column): Boolean = column match
    case _: DecimalColumn | _: Int32Column | _: Int64Column => true
    case _ => false

  /** A decimal column, or an int column as a decimal of scale 0. */
  private def exact(column: Column): DecimalColumn = column match
    case decimal: DecimalColumn => decimal
    case ints: Int32Column =>
      val out = new Array[Long](ints.length)
      var row = 0
      while row < out.length do
        if ints.validity.isValid(row) then out(row) = ints.values(row).toLong
        row += 1
      DecimalColumn.of(DecimalRules.Int32Precision, 0, out, ints.validity, ints.length)
    case longs: Int64Column =>
      val lows = java.util.Arrays.copyOf(longs.values, longs.length)
      Decimal128.column(
        Decimal38.MaxPrecision,
        0,
        lows.map(_ >> 63),
        lows,
        longs.validity,
        longs.length,
      )
    case other =>
      throw new IllegalArgumentException(s"expected a decimal, found ${other.logicalType}")

  private def both(left: Column, right: Column, length: Int): Validity =
    val whole =
      Validity.livePresent(left.validity, length) && Validity.livePresent(right.validity, length)
    if whole then Validity.allValid(length)
    else Validity.pack(length, row => left.validity.isValid(row) && right.validity.isValid(row))

  /** `10^gap` times the largest magnitude, or -1 when either is not known to stay in 18 digits. */
  private def bound(column: DecimalColumn, gap: Int): Long =
    if column.isWide || gap > DecimalRules.MaxPrecision then -1L
    else
      val factor = DecimalRules.pow10(gap)
      if column.magnitude < 0L || column.magnitude > Decimal38.NarrowLimit / factor then -1L
      else column.magnitude * factor

  private def add(
      left: DecimalColumn,
      right: DecimalColumn,
      sign: Long,
      precision: Int,
      scale: Int,
      length: Int,
  ): Column =
    val validity = both(left, right, length)
    val leftBound = bound(left, scale - left.scale)
    val rightBound = bound(right, scale - right.scale)
    if leftBound >= 0L && rightBound >= 0L && leftBound + rightBound < Decimal38.NarrowLimit then
      val leftFactor = DecimalRules.pow10(scale - left.scale)
      val rightFactor = DecimalRules.pow10(scale - right.scale) * sign
      longs(precision, scale, validity, length)((a, b) => a * leftFactor + b * rightFactor)(
        left.values,
        right.values,
      )
    else if left.scale == right.scale then
      val highs = new Array[Long](length)
      val lows = new Array[Long](length)
      var row = 0
      while row < length do
        if validity.isValid(row) then
          val low = right.lows(row) * sign
          // The negation of a 128-bit value carries into the high half only from a low half of 0.
          val high =
            if sign > 0L then right.highAt(row)
            else ~right.highAt(row) + (if low == 0L then 1L else 0L)
          highs(row) = Decimal38.addHigh(left.highAt(row), left.lows(row), high, low)
          lows(row) = left.lows(row) + low
        row += 1
      Decimal128.column(precision, scale, highs, lows, validity, length)
    else
      Decimal128.build(precision, scale, length) { row =>
        if !validity.isValid(row) then null
        else
          val a = Decimal38.rescale(left.bigAt(row), scale - left.scale)
          val b = Decimal38.rescale(right.bigAt(row), scale - right.scale)
          if sign > 0L then a.add(b) else a.subtract(b)
      }

  private inline def longs(precision: Int, scale: Int, validity: Validity, length: Int)(
      inline value: (Long, Long) => Long,
  )(left: Array[Long], right: Array[Long]): Column =
    val out = new Array[Long](length)
    var row = 0
    while row < length do
      out(row) = value(left(row), right(row))
      row += 1
    // A slot without a value holds zero.
    if !Validity.livePresent(validity, length) then
      row = 0
      while row < length do
        if !validity.isValid(row) then out(row) = 0L
        row += 1
    DecimalColumn.trusted(precision, scale, out, validity, length)

  private def multiply(
      left: DecimalColumn,
      right: DecimalColumn,
      precision: Int,
      scale: Int,
      length: Int,
  ): Column =
    val validity = both(left, right, length)
    val (a, b) = (bound(left, 0), bound(right, 0))
    if a >= 0L && b >= 0L && a <= (Decimal38.NarrowLimit - 1L) / math.max(b, 1L) then
      longs(precision, scale, validity, length)(_ * _)(left.values, right.values)
    else
      Decimal128.build(precision, scale, length) { row =>
        if validity.isValid(row) then left.bigAt(row).multiply(right.bigAt(row)) else null
      }

  private def divide(
      left: DecimalColumn,
      right: DecimalColumn,
      precision: Int,
      scale: Int,
      length: Int,
  ): Column =
    val validity = both(left, right, length)
    Decimal128.build(precision, scale, length) { row =>
      if !validity.isValid(row) then null
      else
        val divisor = right.bigAt(row)
        if divisor.signum == 0 then throw new IllegalArgumentException("divide by zero")
        new BigDecimal(left.bigAt(row), left.scale)
          .divide(new BigDecimal(divisor, right.scale), scale, RoundingMode.HALF_UP)
          .unscaledValue
    }

  private def compare(
      op: CompareOp,
      left: DecimalColumn,
      right: DecimalColumn,
      length: Int,
  ): Column =
    val scale = math.max(left.scale, right.scale)
    if bound(left, scale - left.scale) >= 0L && bound(right, scale - right.scale) >= 0L then
      WideDecimal.compare(left, right, op, length)
    else
      val validity = both(left, right, length)
      val out = new Array[Byte](length)
      var row = 0
      while row < length do
        if validity.isValid(row) && CompareOp.signed(op, orderAt(left, row, right, row)) then
          out(row) = 1.toByte
        row += 1
      BoolColumn.of(out, validity, length)

  /** The order of two present values of any scales. */
  def orderAt(left: DecimalColumn, leftRow: Int, right: DecimalColumn, rightRow: Int): Int =
    if left.scale == right.scale then
      Decimal38.compare(
        left.highAt(leftRow),
        left.lows(leftRow),
        right.highAt(rightRow),
        right.lows(rightRow),
      )
    else Decimal38.compare(left.bigAt(leftRow), left.scale, right.bigAt(rightRow), right.scale)

  /** The value of each row at another scale. */
  private def rescaled(
      column: DecimalColumn,
      precision: Int,
      scale: Int,
      mode: RoundingMode,
      length: Int,
  ): DecimalColumn =
    if column.scale == scale then Decimal128.retyped(column, precision, scale)
    else
      Decimal128.build(precision, scale, length) { row =>
        if column.validity.isValid(row) then
          decimalAt(column, row).setScale(scale, mode).unscaledValue
        else null
      }

  private def decimalAt(column: DecimalColumn, row: Int): BigDecimal =
    new BigDecimal(column.bigAt(row), column.scale)

  /** Half away from zero. A negative count of digits rounds to a power of ten. */
  private def rounded(
      column: DecimalColumn,
      digits: Int,
      precision: Int,
      scale: Int,
      length: Int,
  ): Column =
    if digits >= 0 then rescaled(column, precision, scale, RoundingMode.HALF_UP, length)
    else
      Decimal128.build(precision, scale, length) { row =>
        if column.validity.isValid(row) then
          decimalAt(column, row).setScale(digits, RoundingMode.HALF_UP).setScale(0).unscaledValue
        else null
      }

  private def sign(column: DecimalColumn, length: Int): Column =
    val out = new Array[Int](length)
    var row = 0
    while row < length do
      if column.validity.isValid(row) then
        val high = column.highAt(row)
        out(row) = if high < 0L then -1 else if high != 0L || column.lows(row) != 0L then 1 else 0
      row += 1
    Int32Column.of(out, Validity.pack(length, column.validity.isValid), length)

  private def choose(
      condition: Column,
      thenArm: Option[Column],
      elseArm: Option[Column],
      precision: Int,
      scale: Int,
      length: Int,
  ): Column =
    val flags = condition match
      case found: BoolColumn => found
      case other =>
        throw new IllegalArgumentException(s"expected a bool, found ${other.logicalType}")
    val highs = new Array[Long](length)
    val lows = new Array[Long](length)
    val words = Validity.allocate(length)
    def fill(arm: Option[Column], wanted: Byte): Unit = arm.foreach { source =>
      val column = exact(source)
      var row = 0
      while row < length do
        if flags.validity.isValid(row) && flags.values(row) == wanted &&
          column.validity.isValid(row)
        then
          highs(row) = column.highAt(row)
          lows(row) = column.lows(row)
          Validity.setBit(words, row)
        row += 1
    }
    fill(thenArm, 1.toByte)
    fill(elseArm, 0.toByte)
    Decimal128.column(precision, scale, highs, lows, Validity.fromWords(words, length), length)

  private def doubles(column: DecimalColumn, length: Int): Column =
    val out = new Array[Double](length)
    var row = 0
    while row < length do
      if column.validity.isValid(row) then
        out(row) =
          if column.isWide then
            Decimal38.toDouble(column.highs(row), column.lows(row), column.scale)
          else DecimalRules.toDouble(column.lows(row), column.scale)
      row += 1
    Float64Column.of(out, Validity.pack(length, column.validity.isValid), length)

  private def cast(column: Column, to: ColumnKind, length: Int): Column = (column, to) match
    case (decimal: DecimalColumn, ColumnKind.Float64) => doubles(decimal, length)
    case (decimal: DecimalColumn, ColumnKind.Int64) =>
      val out = new Array[Long](length)
      val live = decimal.validity
      var row = 0
      while row < length do
        if live.isValid(row) then
          out(row) =
            try
              decimalAt(decimal, row)
                .setScale(0, RoundingMode.HALF_UP)
                .unscaledValue
                .longValueExact()
            catch
              case _: ArithmeticException => unfit(decimalAt(decimal, row).toPlainString, "INT64")
        row += 1
      Int64Column.of(out, Validity.pack(length, live.isValid), length)
    case (decimal: DecimalColumn, ColumnKind.Int32) =>
      val out = new Array[Int](length)
      val live = decimal.validity
      var row = 0
      while row < length do
        if live.isValid(row) then
          out(row) =
            try
              decimalAt(decimal, row)
                .setScale(0, RoundingMode.HALF_UP)
                .unscaledValue
                .intValueExact()
            catch
              case _: ArithmeticException => unfit(decimalAt(decimal, row).toPlainString, "INT32")
        row += 1
      Int32Column.of(out, Validity.pack(length, live.isValid), length)
    case (decimal: DecimalColumn, ColumnKind.Utf8) => texts(decimal, length)
    case (_, ColumnKind.Decimal(precision, scale)) =>
      Decimal128.build(precision, scale, length) { row =>
        if column.isValid(row) then
          val value = decimalOf(column, row)
          val out = value.setScale(scale, RoundingMode.HALF_UP).unscaledValue
          if !Decimal38.fits(out, precision) then
            unfit(value.toPlainString, s"decimal($precision, $scale)")
          out
        else null
      }
    case (decimal: DecimalColumn, _) => cast(doubles(decimal, length), to, length)
    case (other, _) =>
      throw new IllegalArgumentException(s"cannot cast ${other.logicalType} to $to")

  private def texts(decimal: DecimalColumn, length: Int): Column =
    val out = new Array[String](length)
    var row = 0
    while row < length do
      if decimal.validity.isValid(row) then out(row) = decimalAt(decimal, row).toPlainString
      row += 1
    DictUtf8Column.fromIterable(out)

  private def unfit(value: String, target: String): Nothing =
    throw new IllegalArgumentException(s"$value does not fit $target")

  /** A present value as an exact decimal. */
  private def decimalOf(column: Column, row: Int): BigDecimal = column match
    case decimal: DecimalColumn => decimalAt(decimal, row)
    case ints: Int32Column => BigDecimal.valueOf(ints.values(row).toLong)
    case longs: Int64Column => BigDecimal.valueOf(longs.values(row))
    case floats: Float32Column => finite(floats.values(row).toDouble)
    case doubles: Float64Column => finite(doubles.values(row))
    case texts: DictUtf8Column =>
      val text = texts.texts(texts.codes(row))
      try new BigDecimal(text.trim)
      catch
        case _: NumberFormatException =>
          throw new IllegalArgumentException(s"$text is not a number")
    case other =>
      throw new IllegalArgumentException(s"cannot cast ${other.logicalType} to a decimal")

  private def finite(value: Double): BigDecimal =
    if value.isNaN || value.isInfinite then unfit(value.toString, "a decimal")
    else new BigDecimal(value)

  /** [[cast]], but rounding to an integer as DuckDB does, and null where a value does not fit. */
  private def tryCast(column: Column, to: ColumnKind, length: Int): Column = (column, to) match
    case (_, ColumnKind.Decimal(precision, scale)) =>
      Decimal128.build(precision, scale, length) { row =>
        if !column.isValid(row) then null
        else
          try
            val out = decimalOf(column, row).setScale(scale, RoundingMode.HALF_UP).unscaledValue
            if Decimal38.fits(out, precision) then out else null
          catch case _: IllegalArgumentException => null
      }
    case (decimal: DecimalColumn, ColumnKind.Int64 | ColumnKind.Int32) =>
      val out = new Array[Long](length)
      val present = new Array[Boolean](length)
      var row = 0
      while row < length do
        if decimal.validity.isValid(row) then
          val value = decimalAt(decimal, row).setScale(0, RoundingMode.HALF_UP).unscaledValue
          val limit = if to == ColumnKind.Int32 then 32 else 64
          if value.bitLength < limit then
            present(row) = true
            out(row) = value.longValue
        row += 1
      if to == ColumnKind.Int64 then Int64Column.of(out, Validity.packed(present), length)
      else Int32Column.of(out.map(_.toInt), Validity.packed(present), length)
    case (decimal: DecimalColumn, ColumnKind.Float32) =>
      WideTryCast.tryCast(doubles(decimal, length), to, length)
    case _ => cast(column, to, length)

  /** The rows whose decimal passes `compare`. Reads any precision on either side. */
  def filter(batch: ColumnBatch, ordinal: Int, compare: ColumnCompare): ColumnBatch =
    val column = exact(ColumnKernel.columnAt(batch, ordinal))
    val constants = compare.literal match
      case ColumnLiteral.Decimals(_, scale, values) =>
        values.map(value => BigDecimal.valueOf(value, scale))
      case literal =>
        LiteralFold.cellOf(literal).flatMap(Decimal38.decimalOf).toVector
    val listed = compare.literal match
      case _: ColumnLiteral.Decimals => true
      case _ => false
    val scale = constants.foldLeft(column.scale)((most, value) => math.max(most, value.scale))
    val targets: Array[BigInteger] = constants.map(_.setScale(scale).unscaledValue).toArray
    val same = scale == column.scale
    val highs = targets.map(Decimal38.highOf)
    val lows = targets.map(_.longValue)
    val kept = new Array[Int](batch.length)
    var count = 0
    var row = 0
    while row < batch.length do
      if column.validity.isValid(row) then
        var at = 0
        var keep = false
        while !keep && at < targets.length do
          val order =
            if same then
              Decimal38.compare(column.highAt(row), column.lows(row), highs(at), lows(at))
            else Decimal38.rescale(column.bigAt(row), scale - column.scale).compareTo(targets(at))
          keep = if listed then order == 0 else CompareOp.signed(compare.op, order)
          at += 1
        if keep then
          kept(count) = row
          count += 1
      row += 1
    val columns = batch.columns.map(ColumnBatches.gather(_, kept, count, count))
    new ColumnBatch(batch.schema, columns, count)
