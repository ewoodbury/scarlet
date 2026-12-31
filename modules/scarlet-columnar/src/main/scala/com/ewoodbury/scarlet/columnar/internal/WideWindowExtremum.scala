package com.ewoodbury.scarlet.columnar.internal

import com.ewoodbury.scarlet.core.internal.*

/**
 * `min`/`max` writers for [[WideWindow]], preserving the value kind. Each writer keeps `best` in a
 * primitive field plus `hasBest`, reads validity/values directly from the source arrays, and so
 * `add`/`write` allocate nothing and call no closure per row.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] object WideWindowExtremum:

  def writer(column: Column, length: Int, minimum: Boolean): WideWindowWriters.Writer =
    column match
      case ints: Int32Column =>
        IntWriter(ints.values, ints.validity, length, minimum, Int32Column.of)
      case longs: Int64Column =>
        LongWriter(longs.values, longs.validity, length, minimum, Int64Column.of)
      case reals: Float64Column =>
        DoubleWriter(reals.values, reals.validity, length, minimum, Float64Column.of)
      case floats: Float32Column =>
        FloatWriter(floats.values, floats.validity, length, minimum, Float32Column.of)
      case decimals: DecimalColumn if decimals.isWide => DecimalExtremum(decimals, length, minimum)
      case decimals: DecimalColumn =>
        LongWriter(
          decimals.values,
          decimals.validity,
          length,
          minimum,
          (values, validity, count) =>
            DecimalColumn.of(decimals.precision, decimals.scale, values, validity, count),
        )
      case dates: DateColumn =>
        IntWriter(dates.values, dates.validity, length, minimum, DateColumn.of)
      case stamps: TimestampColumn =>
        LongWriter(stamps.values, stamps.validity, length, minimum, TimestampColumn.of)
      case times: TimeColumn =>
        LongWriter(times.values, times.validity, length, minimum, TimeColumn.of)
      case bools: BoolColumn =>
        BoolWriter(bools.values, bools.validity, length, minimum, BoolColumn.of)
      case texts: DictUtf8Column => Utf8ExtremumWriter(texts, minimum)
      case other =>
        throw new IllegalArgumentException(s"min or max of ${other.logicalType} is not supported")

  private trait PrimitiveWriter[A: scala.reflect.ClassTag: Ordering](
      protected val length: Int,
      protected val minimum: Boolean,
      protected val build: (Array[A], Validity, Int) => Column,
  ) extends WideWindowWriters.Writer:
    protected val out: Array[A] = new Array[A](length)
    protected val present: Array[Boolean] = new Array[Boolean](length)
    protected var best: A
    protected def better(value: A, current: A): Boolean =
      if minimum then implicitly[Ordering[A]].lt(value, current)
      else implicitly[Ordering[A]].gt(value, current)
    private var hasBest: Boolean = false
    def reset(): Unit = hasBest = false
    protected def consider(value: A): Unit =
      if !hasBest || better(value, best) then best = value; hasBest = true
    def write(row: Int): Unit =
      if hasBest then
        out(row) = best
        present(row) = true
    def column: Option[Column] =
      Some(build(out, Validity.pack(length, row => present(row)), length))

  private final class IntWriter(
      values: Array[Int],
      validity: Validity,
      length: Int,
      minimum: Boolean,
      build: (Array[Int], Validity, Int) => Column,
  ) extends PrimitiveWriter[Int](length, minimum, build):
    protected var best: Int = 0
    def add(row: Int): Unit =
      if validity.isValid(row) then consider(values(row))

  private final class LongWriter(
      values: Array[Long],
      validity: Validity,
      length: Int,
      minimum: Boolean,
      build: (Array[Long], Validity, Int) => Column,
  ) extends PrimitiveWriter[Long](length, minimum, build):
    protected var best: Long = 0L
    def add(row: Int): Unit =
      if validity.isValid(row) then consider(values(row))

  private final class DoubleWriter(
      values: Array[Double],
      validity: Validity,
      length: Int,
      minimum: Boolean,
      build: (Array[Double], Validity, Int) => Column,
  ) extends PrimitiveWriter[Double](length, minimum, build):
    protected var best: Double = 0.0
    override protected def better(value: Double, current: Double): Boolean =
      if minimum then FloatOrder.compare(value, current) < 0
      else FloatOrder.compare(value, current) > 0
    def add(row: Int): Unit =
      if validity.isValid(row) then consider(values(row))

  private final class FloatWriter(
      values: Array[Float],
      validity: Validity,
      length: Int,
      minimum: Boolean,
      build: (Array[Float], Validity, Int) => Column,
  ) extends PrimitiveWriter[Float](length, minimum, build):
    protected var best: Float = 0.0f
    override protected def better(value: Float, current: Float): Boolean =
      if minimum then FloatOrder.compare(value.toDouble, current.toDouble) < 0
      else FloatOrder.compare(value.toDouble, current.toDouble) > 0
    def add(row: Int): Unit =
      if validity.isValid(row) then consider(values(row))

  private final class BoolWriter(
      values: Array[Byte],
      validity: Validity,
      length: Int,
      minimum: Boolean,
      build: (Array[Byte], Validity, Int) => Column,
  ) extends PrimitiveWriter[Byte](length, minimum, build):
    protected var best: Byte = 0.toByte
    def add(row: Int): Unit =
      if validity.isValid(row) then consider(values(row))

  /** Over a column with values of more than 18 digits. Keeps the row of the best value. */
  @SuppressWarnings(Array("org.wartremover.warts.Var", "org.wartremover.warts.Null"))
  private final class DecimalExtremum(source: DecimalColumn, length: Int, minimum: Boolean)
      extends WideWindowWriters.Writer:
    private val best = Array.fill(length)(-1)
    private var at = -1
    def reset(): Unit = at = -1
    def add(row: Int): Unit =
      if source.isValid(row) then
        if at < 0 then at = row
        else
          val order = Decimal128Expr.orderAt(source, row, source, at)
          if (if minimum then order < 0 else order > 0) then at = row
    def write(row: Int): Unit = best(row) = at
    def column: Option[Column] =
      Some(
        Decimal128.build(source.precision, source.scale, length) { row =>
          if best(row) < 0 then null else source.bigAt(best(row))
        },
      )

  private final class Utf8ExtremumWriter(source: DictUtf8Column, minimum: Boolean)
      extends PrimitiveWriter[Int](
        source.length,
        minimum,
        (values, validity, count) => DictUtf8Column.of(source.texts, values, validity, count),
      ):
    protected var best: Int = 0
    override protected def better(value: Int, current: Int): Boolean =
      val order = TextRule.compare(source.texts(value), source.texts(current))
      if minimum then order < 0 else order > 0
    def add(row: Int): Unit =
      if source.isValid(row) then consider(source.codes(row))
