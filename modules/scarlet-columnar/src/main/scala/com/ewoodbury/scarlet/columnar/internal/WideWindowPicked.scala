package com.ewoodbury.scarlet.columnar.internal

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

/**
 * Picked-value copies for [[WideWindow]]: `copyPicked` builds an output column from an array of
 * picked source rows (a lag/lead shift or a first/last value), substituting the call's default
 * wherever a pick is missing or null, and the `*Default` helpers extract that default from a
 * [[ColumnLiteral]] for each kind.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] object WideWindowPicked:

  private[columnar] def copyPicked(
      source: Column,
      picked: Array[Int],
      default: Option[ColumnLiteral],
  ): Column =
    val length = picked.length
    source match
      case ints: Int32Column =>
        val fallback = intDefault(default)
        val values = new Array[Int](length)
        val present = new Array[Boolean](length)
        var row = 0
        while row < length do
          val from = picked(row)
          if from >= 0 then
            if ints.isValid(from) then
              values(row) = ints.values(from)
              present(row) = true
          else
            fallback match
              case Some(value) =>
                values(row) = value
                present(row) = true
              case None => ()
          row += 1
        Int32Column.of(values, Validity.packed(present), length)
      case longs: Int64Column =>
        val fallback = longDefault(default)
        val values = new Array[Long](length)
        val present = new Array[Boolean](length)
        var row = 0
        while row < length do
          val from = picked(row)
          if from >= 0 then
            if longs.isValid(from) then
              values(row) = longs.values(from)
              present(row) = true
          else
            fallback match
              case Some(value) =>
                values(row) = value
                present(row) = true
              case None => ()
          row += 1
        Int64Column.of(values, Validity.packed(present), length)
      case reals: Float64Column =>
        val fallback = doubleDefault(default)
        val values = new Array[Double](length)
        val present = new Array[Boolean](length)
        var row = 0
        while row < length do
          val from = picked(row)
          if from >= 0 then
            if reals.isValid(from) then
              values(row) = reals.values(from)
              present(row) = true
          else
            fallback match
              case Some(value) =>
                values(row) = value
                present(row) = true
              case None => ()
          row += 1
        Float64Column.of(values, Validity.packed(present), length)
      case floats: Float32Column =>
        val fallback = floatDefault(default)
        val values = new Array[Float](length)
        val present = new Array[Boolean](length)
        var row = 0
        while row < length do
          val from = picked(row)
          if from >= 0 then
            if floats.isValid(from) then
              values(row) = floats.values(from)
              present(row) = true
          else
            fallback match
              case Some(value) =>
                values(row) = value
                present(row) = true
              case None => ()
          row += 1
        Float32Column.of(values, Validity.packed(present), length)
      case bools: BoolColumn =>
        val fallback = boolDefault(default)
        val values = new Array[Byte](length)
        val present = new Array[Boolean](length)
        var row = 0
        while row < length do
          val from = picked(row)
          if from >= 0 then
            if bools.isValid(from) then
              values(row) = bools.values(from)
              present(row) = true
          else
            fallback match
              case Some(value) =>
                values(row) = if value then 1.toByte else 0.toByte
                present(row) = true
              case None => ()
          row += 1
        BoolColumn.of(values, Validity.packed(present), length)
      case texts: DictUtf8Column =>
        val fallback = utf8Default(default)
        if fallback.isEmpty then
          // The same dictionary, so no text is copied.
          val codes = new Array[Int](length)
          val present = new Array[Boolean](length)
          var row = 0
          while row < length do
            val from = picked(row)
            if from >= 0 && texts.isValid(from) then
              codes(row) = texts.codes(from)
              present(row) = true
            row += 1
          texts.withCodes(codes, Validity.packed(present), length)
        else
          TextRows.of(length) { rows =>
            val source = rows.source(texts.texts)
            var row = 0
            while row < length do
              val from = picked(row)
              if from >= 0 then { if texts.isValid(from) then source.add(row, texts.codes(from)) }
              else
                fallback.foreach { value =>
                  val _ = rows.add(row, value)
                }
              row += 1
          }
      case decimals: DecimalColumn if Decimal128Expr.long(decimals) =>
        Decimal128.shift(decimals, picked, default, length)
      case decimals: DecimalColumn =>
        val fallback = decimalDefault(default, decimals.precision, decimals.scale)
        val values = new Array[Long](length)
        val present = new Array[Boolean](length)
        var row = 0
        while row < length do
          val from = picked(row)
          if from >= 0 then
            if decimals.isValid(from) then
              values(row) = decimals.values(from)
              present(row) = true
          else
            fallback.foreach { value =>
              values(row) = value
              present(row) = true
            }
          row += 1
        DecimalColumn.of(
          decimals.precision,
          decimals.scale,
          values,
          Validity.pack(length, row => present(row)),
          length,
        )
      case binary: BinaryColumn =>
        copyBinary(binary, picked, binaryDefault(default))
      case uuid: UuidColumn =>
        copyUuid(uuid, picked, uuidDefault(default))
      case dates: DateColumn =>
        copyInts(dates.values, dates.isValid, picked, dateDefault(default), DateColumn.of)
      case stamps: TimestampColumn =>
        copyLongs(
          stamps.values,
          stamps.isValid,
          picked,
          timestampDefault(default),
          TimestampColumn.of,
        )
      case times: TimeColumn =>
        copyLongs(times.values, times.isValid, picked, timeDefault(default), TimeColumn.of)
      case other =>
        throw new IllegalArgumentException(s"${other.logicalType} is not supported")

  private def scalarDefault[T](
      default: Option[ColumnLiteral],
      kind: String,
  )(extract: PartialFunction[ColumnLiteral, T]): Option[T] = default match
    case Some(literal) =>
      extract.lift(literal) match
        case Some(value) => Some(value)
        case None => throw new IllegalArgumentException(s"lag default $literal is not a $kind")
    case None => None

  private def intDefault(default: Option[ColumnLiteral]): Option[Int] =
    scalarDefault(default, "int") { case ColumnLiteral.Int32(value) => value }

  private def longDefault(default: Option[ColumnLiteral]): Option[Long] =
    scalarDefault(default, "long") { case ColumnLiteral.Int64(value) => value }

  private def dateDefault(default: Option[ColumnLiteral]): Option[Int] =
    scalarDefault(default, "date") { case ColumnLiteral.Date(value) => value }

  private def timestampDefault(default: Option[ColumnLiteral]): Option[Long] =
    scalarDefault(default, "timestamp") { case ColumnLiteral.Timestamp(value) => value }

  private def timeDefault(default: Option[ColumnLiteral]): Option[Long] =
    scalarDefault(default, "time") { case ColumnLiteral.Time(value) => value }

  /** Copies picked int slots, filling a missing pick from `fallback`. */
  private def copyInts(
      valuesIn: Array[Int],
      valid: Int => Boolean,
      picked: Array[Int],
      fallback: Option[Int],
      build: (Array[Int], Validity, Int) => Column,
  ): Column =
    val length = picked.length
    val values = new Array[Int](length)
    val present = new Array[Boolean](length)
    var row = 0
    while row < length do
      val from = picked(row)
      if from >= 0 then
        if valid(from) then
          values(row) = valuesIn(from)
          present(row) = true
      else
        fallback match
          case Some(value) =>
            values(row) = value
            present(row) = true
          case None => ()
      row += 1
    build(values, Validity.packed(present), length)

  /** Copies picked long slots, filling a missing pick from `fallback`. */
  private def copyLongs(
      valuesIn: Array[Long],
      valid: Int => Boolean,
      picked: Array[Int],
      fallback: Option[Long],
      build: (Array[Long], Validity, Int) => Column,
  ): Column =
    val length = picked.length
    val values = new Array[Long](length)
    val present = new Array[Boolean](length)
    var row = 0
    while row < length do
      val from = picked(row)
      if from >= 0 then
        if valid(from) then
          values(row) = valuesIn(from)
          present(row) = true
      else
        fallback match
          case Some(value) =>
            values(row) = value
            present(row) = true
          case None => ()
      row += 1
    build(values, Validity.packed(present), length)

  private def doubleDefault(default: Option[ColumnLiteral]): Option[Double] =
    scalarDefault(default, "double") { case ColumnLiteral.Float64(value) => value }

  private def floatDefault(default: Option[ColumnLiteral]): Option[Float] =
    scalarDefault(default, "float") { case ColumnLiteral.Float32(value) => value }

  private def boolDefault(default: Option[ColumnLiteral]): Option[Boolean] =
    scalarDefault(default, "bool") { case ColumnLiteral.Bool(value) => value }

  private def utf8Default(default: Option[ColumnLiteral]): Option[String] =
    scalarDefault(default, "string") { case ColumnLiteral.Utf8(value) => value }

  private def copyBinary(
      source: BinaryColumn,
      picked: Array[Int],
      fallback: Option[BinaryBytes],
  ): BinaryColumn =
    val length = picked.length
    val offsets = new Array[Int](length + 1)
    val present = new Array[Boolean](length)
    var total = 0
    var row = 0
    while row < length do
      val from = picked(row)
      if from >= 0 then
        if source.isValid(from) then
          present(row) = true
          total += source.offsets(from + 1) - source.offsets(from)
      else
        fallback.foreach { bytes =>
          present(row) = true
          total += bytes.length
        }
      row += 1
      offsets(row) = total
    val bytes = new Array[Byte](total)
    var write = 0
    row = 0
    while row < length do
      if present(row) then
        val from = picked(row)
        val size = offsets(row + 1) - offsets(row)
        if from >= 0 then System.arraycopy(source.bytes, source.offsets(from), bytes, write, size)
        else
          fallback match
            case Some(value) => value.copyInto(bytes, write)
            case None => ()
        write += size
      row += 1
    BinaryColumn.of(offsets, bytes, Validity.pack(length, row => present(row)), length)

  private def copyUuid(
      source: UuidColumn,
      picked: Array[Int],
      fallback: Option[(Long, Long)],
  ): UuidColumn =
    val length = picked.length
    val msbs = new Array[Long](length)
    val lssbs = new Array[Long](length)
    val present = new Array[Boolean](length)
    var row = 0
    while row < length do
      val from = picked(row)
      if from >= 0 then
        if source.isValid(from) then
          present(row) = true
          msbs(row) = source.msbs(from)
          lssbs(row) = source.lssbs(from)
      else
        fallback match
          case Some((msb, lsb)) =>
            present(row) = true
            msbs(row) = msb
            lssbs(row) = lsb
          case None => ()
      row += 1
    UuidColumn.of(msbs, lssbs, Validity.pack(length, row => present(row)), length)

  private def binaryDefault(default: Option[ColumnLiteral]): Option[BinaryBytes] =
    scalarDefault(default, "binary") { case ColumnLiteral.Binary(value) => value }

  private def uuidDefault(default: Option[ColumnLiteral]): Option[(Long, Long)] =
    scalarDefault(default, "uuid") { case ColumnLiteral.Uuid(msb, lsb) => (msb, lsb) }

  private def decimalDefault(
      default: Option[ColumnLiteral],
      precision: Int,
      scale: Int,
  ): Option[Long] =
    default match
      case Some(ColumnLiteral.Decimal(litPrecision, litScale, value))
          if litPrecision == precision && litScale == scale =>
        Some(value)
      case None => None
      case Some(other) =>
        throw new IllegalArgumentException(
          s"lag default $other is not a decimal($precision, $scale)",
        )
