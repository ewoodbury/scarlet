package com.ewoodbury.scarlet.columnar.internal

import java.lang.invoke.{MethodHandles, MethodType}
import java.math.{BigDecimal, RoundingMode}
import java.time.{Instant, LocalDate, LocalTime}
import java.util.UUID

import scala.jdk.CollectionConverters.*

import com.ewoodbury.scarlet.core.internal.{DecimalRules, UserFunction, UserType}

/**
 * Calls one registered user function over a batch.
 *
 * Only rows whose mask (when present) is true and whose arguments permit a call reach the
 * function. A primitive null argument always skips the call and writes null. An object null
 * argument skips unless the function accepts nulls, in which case Java null is passed. Object
 * results may be null and become a null cell. A thrown exception is wrapped with the function name
 * and keeps the original as its cause; an `Error` propagates unchanged.
 */
private[scarlet] object WideUserCall:

  @scala.annotation.nowarn("id=E235")
  @SuppressWarnings(Array("org.wartremover.warts.SeqApply"))
  def column(
      batch: ColumnBatch,
      function: UserFunction,
      arguments: Vector[Int],
      mask: Option[Int],
      length: Int,
  ): Column =
    val maskColumn = mask.map(ordinal =>
      batch.columns
        .lift(ordinal)
        .getOrElse(
          throw new IllegalArgumentException(
            s"mask column $ordinal outside width ${batch.columns.size}",
          ),
        ),
    )
    val argColumns = arguments.zipWithIndex.map { (ordinal, index) =>
      val column = batch.columns
        .lift(ordinal)
        .getOrElse(
          throw new IllegalArgumentException(
            s"argument column $ordinal outside width ${batch.columns.size}",
          ),
        )
      (column, function.arguments(index))
    }
    loopFor(function) match
      case Some(loop) =>
        val columns = argColumns.map(_._1)
        val result =
          try
            val maskValue = maskColumn match
              case Some(found) => found
              case None => nullColumn
            loop.run(columns.toArray[Column], maskValue, length)
          catch
            case error: Error => throw error
            case failure: Throwable => throw function.failure(failure)
        result
      case None =>
        resultKind(function) match
          case com.ewoodbury.scarlet.core.ColumnKind.Unsupported(reason) =>
            com.ewoodbury.scarlet.core.internal.UnsupportedColumn.refuse(reason)
          case kind: com.ewoodbury.scarlet.core.ColumnKind.Nested =>
            com.ewoodbury.scarlet.core.internal.UnsupportedColumn.nested(kind)
          case com.ewoodbury.scarlet.core.ColumnKind.Int32 =>
            ints(function, argColumns, maskColumn, length)
          case com.ewoodbury.scarlet.core.ColumnKind.Int64 =>
            longs(function, argColumns, maskColumn, length)
          case com.ewoodbury.scarlet.core.ColumnKind.Float32 =>
            floats(function, argColumns, maskColumn, length)
          case com.ewoodbury.scarlet.core.ColumnKind.Float64 =>
            doubles(function, argColumns, maskColumn, length)
          case com.ewoodbury.scarlet.core.ColumnKind.Bool =>
            bools(function, argColumns, maskColumn, length)
          case com.ewoodbury.scarlet.core.ColumnKind.Utf8 =>
            texts(function, argColumns, maskColumn, length)
          case com.ewoodbury.scarlet.core.ColumnKind.Date =>
            dates(function, argColumns, maskColumn, length)
          case com.ewoodbury.scarlet.core.ColumnKind.Timestamp =>
            timestamps(function, argColumns, maskColumn, length)
          case com.ewoodbury.scarlet.core.ColumnKind.Time =>
            times(function, argColumns, maskColumn, length)
          case com.ewoodbury.scarlet.core.ColumnKind.Decimal(precision, scale) =>
            decimals(function, precision, scale, argColumns, maskColumn, length)
          case com.ewoodbury.scarlet.core.ColumnKind.Binary =>
            binaries(function, argColumns, maskColumn, length)
          case com.ewoodbury.scarlet.core.ColumnKind.Uuid =>
            uuids(function, argColumns, maskColumn, length)

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private def nullColumn: Column = null

  private def loopFor(function: UserFunction): Option[UserCallTemplates.Loop] =
    function.cachedLoop match
      case found: UserCallTemplates.Loop => Some(found)
      case _ =>
        templateFor(function).flatMap { template =>
          defineLoop(function, template) match
            case Some(loop) =>
              function.cacheLoop(loop) match
                case kept: UserCallTemplates.Loop => Some(kept)
                case _ => Some(loop)
            case None => None
        }

  private def templateFor(function: UserFunction): Option[Class[?]] =
    (function.arguments, function.result) match
      case (Vector(UserType.Decimal), UserType.Decimal) if function.resultDecimal.isDefined =>
        Some(classOf[UserCallTemplates3.DecimalToDecimal])
      case (_, _) if function.resultDecimal.isDefined => None
      case (Vector(UserType.Double, UserType.Double), UserType.Double) =>
        Some(classOf[UserCallTemplates.D2D])
      case (Vector(UserType.Double), UserType.Double) =>
        Some(classOf[UserCallTemplates.D1D])
      case (Vector(UserType.Long, UserType.Long), UserType.Long) =>
        Some(classOf[UserCallTemplates.L2L])
      case (Vector(UserType.Long), UserType.Long) =>
        Some(classOf[UserCallTemplates.L1L])
      case (Vector(UserType.Text), UserType.Text) =>
        Some(classOf[UserCallTemplates.S1S])
      case (Vector(UserType.Double, UserType.Text), UserType.Double) =>
        Some(classOf[UserCallTemplates.DSD])
      case (Vector(UserType.Text, UserType.Double), UserType.Double) =>
        Some(classOf[UserCallTemplates.SDD])
      case (Vector(UserType.Long, UserType.Double), UserType.Double) =>
        Some(classOf[UserCallTemplates.LDD])
      case (Vector(UserType.Double, UserType.Long), UserType.Double) =>
        Some(classOf[UserCallTemplates.DLD])
      case (Vector(UserType.Text), UserType.Long) =>
        Some(classOf[UserCallTemplates.S1L])
      case (Vector(UserType.Text), UserType.Double) =>
        Some(classOf[UserCallTemplates.S1D])
      case (Vector(UserType.Double), UserType.Bool) =>
        Some(classOf[UserCallTemplates.D1B])
      case (Vector(UserType.Double, UserType.Double), UserType.Bool) =>
        Some(classOf[UserCallTemplates.D2B])
      case (Vector(UserType.Int), UserType.Int) =>
        Some(classOf[UserCallTemplates2.I1I])
      case (Vector(UserType.Int, UserType.Int), UserType.Int) =>
        Some(classOf[UserCallTemplates2.I2I])
      case (Vector(UserType.Int), UserType.Long) =>
        Some(classOf[UserCallTemplates2.I1L])
      case (Vector(UserType.Int), UserType.Double) =>
        Some(classOf[UserCallTemplates2.I1D])
      case (Vector(UserType.Int), UserType.Bool) =>
        Some(classOf[UserCallTemplates2.I1B])
      case (Vector(UserType.Int, UserType.Int), UserType.Bool) =>
        Some(classOf[UserCallTemplates2.I2B])
      case (Vector(UserType.Long), UserType.Bool) =>
        Some(classOf[UserCallTemplates2.L1B])
      case (Vector(UserType.Long, UserType.Long), UserType.Bool) =>
        Some(classOf[UserCallTemplates2.L2B])
      case (Vector(UserType.Text), UserType.Bool) =>
        Some(classOf[UserCallTemplates2.S1B])
      case (Vector(UserType.Float), UserType.Float) =>
        Some(classOf[UserCallTemplates2.F1F])
      case (Vector(UserType.Float, UserType.Float), UserType.Float) =>
        Some(classOf[UserCallTemplates2.F2F])
      case (Vector(UserType.Bool), UserType.Bool) =>
        Some(classOf[UserCallTemplates2.B1B])
      case (Vector(UserType.Date), UserType.Date) =>
        Some(classOf[UserCallTemplates3.DateToDate])
      case (Vector(UserType.Timestamp), UserType.Timestamp) =>
        Some(classOf[UserCallTemplates3.TimestampToTimestamp])
      case (Vector(UserType.Time), UserType.Time) =>
        Some(classOf[UserCallTemplates3.TimeToTime])
      case (Vector(UserType.Binary), UserType.Binary) =>
        Some(classOf[UserCallTemplates3.BinaryToBinary])
      case (Vector(UserType.Uuid), UserType.Uuid) =>
        Some(classOf[UserCallTemplates3.UuidToUuid])
      case _ => None

  private def defineLoop(
      function: UserFunction,
      template: Class[?],
  ): Option[UserCallTemplates.Loop] =
    try
      val resource = template.getResourceAsStream(
        "/" + template.getName.replace('.', '/') + ".class",
      )
      val bytes =
        try resource.readAllBytes()
        finally resource.close()
      val (resultPrecision, resultScale) = function.resultDecimal.getOrElse((0, 0))
      val config =
        new UserCallTemplates.Config(
          function.handle,
          function.acceptNulls,
          resultPrecision,
          resultScale,
        )
      val lookup = MethodHandles.lookup().defineHiddenClassWithClassData(bytes, config, true)
      val ctor = lookup.findConstructor(
        lookup.lookupClass(),
        MethodType.methodType(java.lang.Void.TYPE),
      )
      ctor.invoke() match
        case found: UserCallTemplates.Loop => Some(found)
        case _ => None
    catch case _: Exception => None

  private def resultKind(function: UserFunction) = function.resultKind

  private def active(
      function: UserFunction,
      columns: Vector[(Column, UserType)],
      mask: Option[Column],
      row: Int,
  ): Boolean =
    val maskOn = mask match
      case None => true
      case Some(column) =>
        column match
          case flags: BoolColumn =>
            flags.isValid(row) && flags.values(row) == 1.toByte
          case other =>
            throw new IllegalArgumentException(s"mask expected Bool, found ${other.logicalType}")
    if !maskOn then false
    else
      columns.forall { (column, expected) =>
        if column.isValid(row) then true
        else if expected.primitive then false
        else function.acceptNulls
      }

  private def argumentValue(
      column: Column,
      expected: UserType,
      row: Int,
  ): AnyRef = expected match
    case UserType.Int =>
      column match
        case found: Int32Column => java.lang.Integer.valueOf(found.values(row))
        case other => wrongColumn(other, expected)
    case UserType.Long =>
      column match
        case found: Int64Column => java.lang.Long.valueOf(found.values(row))
        case other => wrongColumn(other, expected)
    case UserType.Float =>
      column match
        case found: Float32Column => java.lang.Float.valueOf(found.values(row))
        case other => wrongColumn(other, expected)
    case UserType.Double =>
      column match
        case found: Float64Column => java.lang.Double.valueOf(found.values(row))
        case other => wrongColumn(other, expected)
    case UserType.Bool =>
      column match
        case found: BoolColumn => java.lang.Boolean.valueOf(found.values(row) == 1.toByte)
        case other => wrongColumn(other, expected)
    case UserType.Text =>
      column match
        case found: DictUtf8Column =>
          if found.isValid(row) then found.texts(found.codes(row)) else nullRef
        case other => wrongColumn(other, expected)
    case UserType.Date =>
      column match
        case found: DateColumn =>
          if found.isValid(row) then LocalDate.ofEpochDay(found.values(row).toLong) else nullRef
        case other => wrongColumn(other, expected)
    case UserType.Timestamp =>
      column match
        case found: TimestampColumn =>
          if found.isValid(row) then instantOf(found.values(row)) else nullRef
        case other => wrongColumn(other, expected)
    case UserType.Time =>
      column match
        case found: TimeColumn =>
          if found.isValid(row) then LocalTime.ofNanoOfDay(found.values(row) * 1000L) else nullRef
        case other => wrongColumn(other, expected)
    case UserType.Decimal =>
      column match
        case found: DecimalColumn =>
          if found.isValid(row) then new BigDecimal(found.bigAt(row), found.scale)
          else nullRef
        case other => wrongColumn(other, expected)
    case UserType.Binary =>
      column match
        case found: BinaryColumn =>
          if found.isValid(row) then found.value(row) else nullRef
        case other => wrongColumn(other, expected)
    case UserType.Uuid =>
      column match
        case found: UuidColumn =>
          if found.isValid(row) then new UUID(found.msbs(row), found.lssbs(row)) else nullRef
        case other => wrongColumn(other, expected)

  @SuppressWarnings(Array("org.wartremover.warts.Null"))
  private def nullRef: AnyRef = null

  private def wrongColumn(column: Column, expected: UserType): Nothing =
    throw new IllegalArgumentException(
      s"user function argument expected $expected, found ${column.logicalType}",
    )

  private def instantOf(micros: Long): Instant =
    val seconds = Math.floorDiv(micros, 1000000L)
    val remainder = Math.floorMod(micros, 1000000L)
    Instant.ofEpochSecond(seconds, remainder * 1000L)

  @scala.annotation.nowarn("id=E235")
  private def invoke(function: UserFunction, values: Vector[AnyRef]): AnyRef =
    try function.handle.invokeWithArguments(values.asJava)
    catch
      case error: Error => throw error
      case failure: Throwable => throw function.failure(failure)

  private def call(
      function: UserFunction,
      columns: Vector[(Column, UserType)],
      row: Int,
  ): AnyRef =
    val values = columns.map((column, expected) => argumentValue(column, expected, row))
    invoke(function, values)

  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Var",
      "org.wartremover.warts.Null",
      "org.wartremover.warts.AsInstanceOf",
    ),
  )
  private def ints(
      function: UserFunction,
      columns: Vector[(Column, UserType)],
      mask: Option[Column],
      length: Int,
  ): Int32Column =
    val out = new Array[Int](length)
    val present = new Array[Boolean](length)
    var row = 0
    while row < length do
      if active(function, columns, mask, row) then
        val value = call(function, columns, row)
        if value == null then
          // A primitive function result is never null; treat a stray null as null cell.
          ()
        else
          present(row) = true
          out(row) = value match
            case number: java.lang.Integer => number.intValue()
            case other => wrongResult(function, other)
      row += 1
    Int32Column.of(out, Validity.packed(present), length)

  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Var",
      "org.wartremover.warts.Null",
      "org.wartremover.warts.AsInstanceOf",
    ),
  )
  private def longs(
      function: UserFunction,
      columns: Vector[(Column, UserType)],
      mask: Option[Column],
      length: Int,
  ): Int64Column =
    val out = new Array[Long](length)
    val present = new Array[Boolean](length)
    var row = 0
    while row < length do
      if active(function, columns, mask, row) then
        val value = call(function, columns, row)
        if value != null then
          present(row) = true
          out(row) = value match
            case number: java.lang.Long => number.longValue()
            case other => wrongResult(function, other)
      row += 1
    Int64Column.of(out, Validity.packed(present), length)

  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Var",
      "org.wartremover.warts.Null",
      "org.wartremover.warts.AsInstanceOf",
    ),
  )
  private def floats(
      function: UserFunction,
      columns: Vector[(Column, UserType)],
      mask: Option[Column],
      length: Int,
  ): Float32Column =
    val out = new Array[Float](length)
    val present = new Array[Boolean](length)
    var row = 0
    while row < length do
      if active(function, columns, mask, row) then
        val value = call(function, columns, row)
        if value != null then
          present(row) = true
          out(row) = value match
            case number: java.lang.Float => number.floatValue()
            case other => wrongResult(function, other)
      row += 1
    Float32Column.of(out, Validity.packed(present), length)

  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Var",
      "org.wartremover.warts.Null",
      "org.wartremover.warts.AsInstanceOf",
    ),
  )
  private def doubles(
      function: UserFunction,
      columns: Vector[(Column, UserType)],
      mask: Option[Column],
      length: Int,
  ): Float64Column =
    val out = new Array[Double](length)
    val present = new Array[Boolean](length)
    var row = 0
    while row < length do
      if active(function, columns, mask, row) then
        val value = call(function, columns, row)
        if value != null then
          present(row) = true
          out(row) = value match
            case number: java.lang.Double => number.doubleValue()
            case other => wrongResult(function, other)
      row += 1
    Float64Column.of(out, Validity.packed(present), length)

  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Var",
      "org.wartremover.warts.Null",
      "org.wartremover.warts.AsInstanceOf",
    ),
  )
  private def bools(
      function: UserFunction,
      columns: Vector[(Column, UserType)],
      mask: Option[Column],
      length: Int,
  ): BoolColumn =
    val out = new Array[Byte](length)
    val present = new Array[Boolean](length)
    var row = 0
    while row < length do
      if active(function, columns, mask, row) then
        val value = call(function, columns, row)
        if value != null then
          present(row) = true
          out(row) = value match
            case flag: java.lang.Boolean => if flag.booleanValue() then 1.toByte else 0.toByte
            case other => wrongResult(function, other)
      row += 1
    BoolColumn.of(out, Validity.packed(present), length)

  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Var",
      "org.wartremover.warts.Null",
      "org.wartremover.warts.AsInstanceOf",
    ),
  )
  private def texts(
      function: UserFunction,
      columns: Vector[(Column, UserType)],
      mask: Option[Column],
      length: Int,
  ): DictUtf8Column =
    val codes = new Array[Int](length)
    val present = new Array[Boolean](length)
    val words = Words.empty
    var row = 0
    while row < length do
      if active(function, columns, mask, row) then
        val value = call(function, columns, row)
        if value != null then
          present(row) = true
          codes(row) = words.intern(value match
            case text: String => text
            case other => wrongResult(function, other))
      row += 1
    words.column(codes, Validity.packed(present), length)

  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Var",
      "org.wartremover.warts.Null",
      "org.wartremover.warts.AsInstanceOf",
    ),
  )
  private def dates(
      function: UserFunction,
      columns: Vector[(Column, UserType)],
      mask: Option[Column],
      length: Int,
  ): DateColumn =
    val out = new Array[Int](length)
    val present = new Array[Boolean](length)
    var row = 0
    while row < length do
      if active(function, columns, mask, row) then
        val value = call(function, columns, row)
        if value != null then
          present(row) = true
          out(row) = value match
            case date: LocalDate =>
              val epoch = date.toEpochDay
              if epoch < Int.MinValue || epoch > Int.MaxValue then
                throw function.failure(new IllegalArgumentException(s"date $date is out of range"))
              epoch.toInt
            case other => wrongResult(function, other)
      row += 1
    DateColumn.of(out, Validity.packed(present), length)

  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Var",
      "org.wartremover.warts.Null",
      "org.wartremover.warts.AsInstanceOf",
    ),
  )
  private def timestamps(
      function: UserFunction,
      columns: Vector[(Column, UserType)],
      mask: Option[Column],
      length: Int,
  ): TimestampColumn =
    val out = new Array[Long](length)
    val present = new Array[Boolean](length)
    var row = 0
    while row < length do
      if active(function, columns, mask, row) then
        val value = call(function, columns, row)
        if value != null then
          present(row) = true
          out(row) = value match
            case stamp: Instant =>
              try
                Math.addExact(
                  Math.multiplyExact(stamp.getEpochSecond, 1000000L),
                  stamp.getNano / 1000L,
                )
              catch case failed: ArithmeticException => throw function.failure(failed)
            case other => wrongResult(function, other)
      row += 1
    TimestampColumn.of(out, Validity.packed(present), length)

  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Var",
      "org.wartremover.warts.Null",
      "org.wartremover.warts.AsInstanceOf",
    ),
  )
  private def times(
      function: UserFunction,
      columns: Vector[(Column, UserType)],
      mask: Option[Column],
      length: Int,
  ): TimeColumn =
    val out = new Array[Long](length)
    val present = new Array[Boolean](length)
    var row = 0
    while row < length do
      if active(function, columns, mask, row) then
        val value = call(function, columns, row)
        if value != null then
          present(row) = true
          out(row) = value match
            case clock: LocalTime => clock.toNanoOfDay / 1000L
            case other => wrongResult(function, other)
      row += 1
    TimeColumn.of(out, Validity.packed(present), length)

  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Var",
      "org.wartremover.warts.Null",
      "org.wartremover.warts.AsInstanceOf",
    ),
  )
  private def decimals(
      function: UserFunction,
      precision: Int,
      scale: Int,
      columns: Vector[(Column, UserType)],
      mask: Option[Column],
      length: Int,
  ): DecimalColumn =
    val out = new Array[Long](length)
    val present = new Array[Boolean](length)
    var row = 0
    while row < length do
      if active(function, columns, mask, row) then
        val value = call(function, columns, row)
        if value != null then
          val number = value match
            case decimal: BigDecimal => decimal
            case other => wrongResult(function, other)
          val scaled =
            try number.setScale(scale, RoundingMode.HALF_UP).unscaledValue.longValueExact()
            catch case failed: ArithmeticException => throw function.failure(failed)
          if !DecimalRules.fits(scaled, precision) then
            throw function.failure(
              new IllegalArgumentException(
                s"decimal result $scaled does not fit precision $precision",
              ),
            )
          present(row) = true
          out(row) = scaled
      row += 1
    DecimalColumn.of(precision, scale, out, Validity.packed(present), length)

  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Var",
      "org.wartremover.warts.Null",
      "org.wartremover.warts.AsInstanceOf",
    ),
  )
  private def binaries(
      function: UserFunction,
      columns: Vector[(Column, UserType)],
      mask: Option[Column],
      length: Int,
  ): BinaryColumn =
    val offsets = new Array[Int](length + 1)
    val present = new Array[Boolean](length)
    val values = new Array[Array[Byte]](length)
    var total = 0
    var row = 0
    while row < length do
      if active(function, columns, mask, row) then
        val value = call(function, columns, row)
        if value != null then
          val bytes = value match
            case found: Array[Byte] => found.clone()
            case other => wrongResult(function, other)
          if total.toLong + bytes.length.toLong > Int.MaxValue.toLong then
            throw function.failure(new IllegalArgumentException("binary result is too large"))
          present(row) = true
          values(row) = bytes
          total += bytes.length
      offsets(row + 1) = total
      row += 1
    val bytes = new Array[Byte](total)
    var write = 0
    row = 0
    while row < length do
      val value = values(row)
      if present(row) && value != null then
        System.arraycopy(value, 0, bytes, write, value.length)
        write += value.length
      row += 1
    BinaryColumn.of(offsets, bytes, Validity.packed(present), length)

  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Var",
      "org.wartremover.warts.Null",
      "org.wartremover.warts.AsInstanceOf",
    ),
  )
  private def uuids(
      function: UserFunction,
      columns: Vector[(Column, UserType)],
      mask: Option[Column],
      length: Int,
  ): UuidColumn =
    val msbs = new Array[Long](length)
    val lssbs = new Array[Long](length)
    val present = new Array[Boolean](length)
    var row = 0
    while row < length do
      if active(function, columns, mask, row) then
        val value = call(function, columns, row)
        if value != null then
          val uuid = value match
            case found: UUID => found
            case other => wrongResult(function, other)
          present(row) = true
          msbs(row) = uuid.getMostSignificantBits
          lssbs(row) = uuid.getLeastSignificantBits
      row += 1
    UuidColumn.of(msbs, lssbs, Validity.packed(present), length)

  private def wrongResult(function: UserFunction, value: AnyRef): Nothing =
    throw function.failure(
      new IllegalArgumentException(
        s"function ${function.name} returned ${
            if value == null then "null" else value.getClass.getName
          }",
      ),
    )
