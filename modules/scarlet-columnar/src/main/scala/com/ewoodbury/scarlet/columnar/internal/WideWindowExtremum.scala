package com.ewoodbury.scarlet.columnar.internal

import com.ewoodbury.scarlet.core.internal.*

/** `min` and `max` writers for [[WideWindow]], preserving the value kind. */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
private[scarlet] object WideWindowExtremum:

  def writer(column: Column, length: Int, minimum: Boolean): WideWindow.Writer =
    column match
      case ints: Int32Column =>
        ExtremumWriter(
          length,
          row => if ints.isValid(row) then Some(ints.values(row)) else None,
          if minimum then (_ < _) else (_ > _),
          (values, validity, count) => Int32Column.of(values, validity, count),
        )
      case longs: Int64Column =>
        ExtremumWriter(
          length,
          row => if longs.isValid(row) then Some(longs.values(row)) else None,
          if minimum then (_ < _) else (_ > _),
          (values, validity, count) => Int64Column.of(values, validity, count),
        )
      case reals: Float64Column =>
        ExtremumWriter(
          length,
          row => if reals.isValid(row) then Some(reals.values(row)) else None,
          if minimum then ((a, b) => java.lang.Double.compare(a, b) < 0)
          else ((a, b) => java.lang.Double.compare(a, b) > 0),
          (values, validity, count) => Float64Column.of(values, validity, count),
        )
      case floats: Float32Column =>
        ExtremumWriter(
          length,
          row => if floats.isValid(row) then Some(floats.values(row)) else None,
          if minimum then ((a, b) => java.lang.Float.compare(a, b) < 0)
          else ((a, b) => java.lang.Float.compare(a, b) > 0),
          (values, validity, count) => Float32Column.of(values, validity, count),
        )
      case decimals: DecimalColumn =>
        ExtremumWriter(
          length,
          row => if decimals.isValid(row) then Some(decimals.values(row)) else None,
          if minimum then (_ < _) else (_ > _),
          (values, validity, count) =>
            DecimalColumn.of(decimals.precision, decimals.scale, values, validity, count),
        )
      case dates: DateColumn =>
        ExtremumWriter(
          length,
          row => if dates.isValid(row) then Some(dates.values(row)) else None,
          if minimum then (_ < _) else (_ > _),
          (values, validity, count) => DateColumn.of(values, validity, count),
        )
      case stamps: TimestampColumn =>
        ExtremumWriter(
          length,
          row => if stamps.isValid(row) then Some(stamps.values(row)) else None,
          if minimum then (_ < _) else (_ > _),
          (values, validity, count) => TimestampColumn.of(values, validity, count),
        )
      case times: TimeColumn =>
        ExtremumWriter(
          length,
          row => if times.isValid(row) then Some(times.values(row)) else None,
          if minimum then (_ < _) else (_ > _),
          (values, validity, count) => TimeColumn.of(values, validity, count),
        )
      case bools: BoolColumn =>
        ExtremumWriter(
          length,
          row => if bools.isValid(row) then Some(bools.values(row)) else None,
          if minimum then (_ < _) else (_ > _),
          (values, validity, count) => BoolColumn.of(values, validity, count),
        )
      case texts: DictUtf8Column => Utf8ExtremumWriter(texts, minimum)
      case other =>
        throw new IllegalArgumentException(s"min or max of ${other.logicalType} is not supported")

  private final class ExtremumWriter[A: scala.reflect.ClassTag](
      length: Int,
      read: Int => Option[A],
      better: (A, A) => Boolean,
      build: (Array[A], Validity, Int) => Column,
  ) extends WideWindow.Writer:
    private val values = new Array[A](length)
    private val present = new Array[Boolean](length)
    private var best: Option[A] = None
    def reset(): Unit = best = None
    def add(row: Int): Unit =
      read(row).foreach { value =>
        best match
          case None => best = Some(value)
          case Some(current) if better(value, current) => best = Some(value)
          case _ => ()
      }
    def write(row: Int): Unit =
      best.foreach { value =>
        values(row) = value
        present(row) = true
      }
    def column: Option[Column] =
      Some(build(values, Validity.pack(length, row => present(row)), length))

  private final class Utf8ExtremumWriter(source: DictUtf8Column, minimum: Boolean)
      extends WideWindow.Writer:
    private val length = source.length
    private val values = new Array[Int](length)
    private val present = new Array[Boolean](length)
    private var best: Option[Int] = None
    def reset(): Unit = best = None
    def add(row: Int): Unit =
      if source.isValid(row) then
        val code = source.codes(row)
        best match
          case None => best = Some(code)
          case Some(current)
              if (if minimum then
                    TextRule.compare(source.dictionary(code), source.dictionary(current)) < 0
                  else
                    TextRule.compare(source.dictionary(code), source.dictionary(current)) > 0
              ) =>
            best = Some(code)
          case _ => ()
    def write(row: Int): Unit =
      best.foreach { code =>
        values(row) = code
        present(row) = true
      }
    def column: Option[Column] =
      Some(
        DictUtf8Column.of(
          source.dictionary,
          values,
          Validity.pack(length, row => present(row)),
          length,
        ),
      )
