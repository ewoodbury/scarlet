package com.ewoodbury.scarlet.execution

import scala.annotation.tailrec
import scala.reflect.ClassTag

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Rebuilds one `WideInput` per field from executed column batches, without decoding rows. Every
 * batch must have the field width and a column of the field's kind at each ordinal; an outer-join
 * absence mark, a width mismatch, or a kind mismatch declines (`None`) so the caller can fall back
 * to the row path. Absent slots keep the batch's placeholder values, which the builders ignore
 * through the presence array.
 *
 * Each field is gathered once: batch values are scattered straight into the final array, and the
 * presence array is built from the validity words only when some row is null. A single batch whose
 * value array has no spare capacity is handed to the owned builder as-is, since the column never
 * mutates its arrays after publication.
 */
private[execution] object ColumnSliceInputs:

  def inputs(batches: Seq[ColumnBatch], fields: Vector[ColumnField]): Option[Vector[WideInput]] =
    if batches.exists(batch => batch.columns.length != fields.length) then None
    else all(fields.zipWithIndex.map { (field, ordinal) => column(batches, field, ordinal) })

  private def column(
      batches: Seq[ColumnBatch],
      field: ColumnField,
      ordinal: Int,
  ): Option[WideInput] =
    field.kind match
      case ColumnKind.Int32 =>
        raw[Int](
          batches,
          ordinal,
          WideInput.ownedNullableInts(field.name, _, _),
          {
            case column: Int32Column if !(0 until column.length).exists(column.isAbsent) =>
              Some(column)
            case _ => None
          },
          {
            case column: Int32Column => column.values
            case _ => throw new IllegalStateException("unexpected column")
          },
        )
      case ColumnKind.Int64 =>
        raw[Long](
          batches,
          ordinal,
          WideInput.ownedNullableLongs(field.name, _, _),
          {
            case column: Int64Column => Some(column)
            case _ => None
          },
          {
            case column: Int64Column => column.values
            case _ => throw new IllegalStateException("unexpected column")
          },
        )
      case ColumnKind.Decimal(precision, scale)
          if batches.exists(_.columns.lift(ordinal).exists(Decimal128.isWide)) =>
        wideDecimals(batches, ordinal, field.name, precision, scale)
      case ColumnKind.Decimal(precision, scale) =>
        raw[Long](
          batches,
          ordinal,
          (values, present) =>
            WideInput.ownedNullableDecimals(field.name, precision, scale, values, present),
          {
            case column: DecimalColumn if column.precision == precision && column.scale == scale =>
              Some(column)
            case column: Int64Column => Some(column)
            case _ => None
          },
          {
            case column: DecimalColumn => column.values
            case column: Int64Column => column.values
            case _ => throw new IllegalStateException("unexpected column")
          },
        )
      case ColumnKind.Float64 =>
        raw[Double](
          batches,
          ordinal,
          WideInput.ownedNullableDoubles(field.name, _, _),
          {
            case column: Float64Column => Some(column)
            case _ => None
          },
          {
            case column: Float64Column => column.values
            case _ => throw new IllegalStateException("unexpected column")
          },
        )
      case ColumnKind.Float32 =>
        raw[Float](
          batches,
          ordinal,
          WideInput.ownedNullableFloats(field.name, _, _),
          {
            case column: Float32Column => Some(column)
            case _ => None
          },
          {
            case column: Float32Column => column.values
            case _ => throw new IllegalStateException("unexpected column")
          },
        )
      case ColumnKind.Bool =>
        gather[Boolean](batches, ordinal) { column =>
          column match
            case bool: BoolColumn =>
              Some((row, out, at) => out(at + row) = bool.values(row) != 0.toByte)
            case _ => None
        }((values, present) => WideInput.ownedNullableBools(field.name, values, present))
      case ColumnKind.Utf8 =>
        gather[String](batches, ordinal) { column =>
          column match
            case dict: DictUtf8Column =>
              Some((row, out, at) =>
                out(at + row) =
                  if dict.validity.isValid(row) then dict.texts(dict.codes(row)) else "",
              )
            case _ => None
        }((values, present) => WideInput.ownedNullableStrings(field.name, values, present))
      case ColumnKind.Date =>
        raw[Int](
          batches,
          ordinal,
          WideInput.ownedNullableDates(field.name, _, _),
          {
            case column: DateColumn => Some(column)
            case _ => None
          },
          {
            case column: DateColumn => column.values
            case _ => throw new IllegalStateException("unexpected column")
          },
        )
      case ColumnKind.Timestamp =>
        raw[Long](
          batches,
          ordinal,
          WideInput.ownedNullableTimestamps(field.name, _, _),
          {
            case column: TimestampColumn => Some(column)
            case _ => None
          },
          {
            case column: TimestampColumn => column.values
            case _ => throw new IllegalStateException("unexpected column")
          },
        )
      case ColumnKind.Time =>
        raw[Long](
          batches,
          ordinal,
          WideInput.nullableTimes(field.name, _, _),
          {
            case column: TimeColumn => Some(column)
            case _ => None
          },
          {
            case column: TimeColumn => column.values
            case _ => throw new IllegalStateException("unexpected column")
          },
        )
      case ColumnKind.Binary =>
        gather[BinaryBytes](batches, ordinal) { column =>
          column match
            case binary: BinaryColumn =>
              Some((row, out, at) =>
                out(at + row) =
                  if binary.validity.isValid(row) then
                    BinaryBytes(
                      java.util.Arrays.copyOfRange(
                        binary.bytes,
                        binary.offsets(row),
                        binary.offsets(row + 1),
                      ),
                    )
                  else BinaryBytes.empty,
              )
            case _ => None
        }((values, present) => WideInput.ownedNullableBinaries(field.name, values, present))
      case ColumnKind.Uuid => uuids(batches, ordinal, field.name)

  /**
   * One raw-array column kind. Accepts the batches' columns, then scatters each live prefix into
   * one final array. A single batch whose value array has no spare capacity is handed over as-is.
   */
  private def raw[A: ClassTag](
      batches: Seq[ColumnBatch],
      ordinal: Int,
      build: (Array[A], Array[Boolean]) => WideInput,
      accept: Column => Option[Column],
      values: Column => Array[A],
  ): Option[WideInput] =
    all(batches.map(batch => batch.columns.lift(ordinal).flatMap(accept))).map { found =>
      found.headOption match
        case Some(single) if found.size == 1 && values(single).length == single.length =>
          build(values(single), presence(found))
        case _ =>
          val out = new Array[A](found.iterator.map(_.length).sum)
          val _ = found.foldLeft(0) { (at, column) =>
            System.arraycopy(values(column), 0, out, at, column.length)
            at + column.length
          }
          build(out, presence(found))
    }

  /** A column kind that materializes a fresh value per row: fill the final array in place. */
  private def gather[A: ClassTag](
      batches: Seq[ColumnBatch],
      ordinal: Int,
  )(write: Column => Option[(Int, Array[A], Int) => Unit])(
      build: (Array[A], Array[Boolean]) => WideInput,
  ): Option[WideInput] =
    all(batches.map(batch => batch.columns.lift(ordinal).flatMap(write))).map { found =>
      val columns = batches.flatMap(_.columns.lift(ordinal))
      val out = new Array[A](columns.iterator.map(_.length).sum)
      val _ = columns.zip(found).foldLeft(0) { (at, pair) =>
        (0 until pair._1.length).foreach(row => pair._2(row, out, at))
        at + pair._1.length
      }
      build(out, presence(columns))
    }

  /** Both halves of each value, when a batch has a value of more than 18 digits. */
  private def wideDecimals(
      batches: Seq[ColumnBatch],
      ordinal: Int,
      name: String,
      precision: Int,
      scale: Int,
  ): Option[WideInput] =
    all(
      batches.map(batch =>
        batch.columns.lift(ordinal) match
          case Some(column: DecimalColumn) if column.scale == scale => Some(column)
          case _ => None,
      ),
    ).map { found =>
      val highs = new Array[Long](found.iterator.map(_.length).sum)
      val lows = new Array[Long](highs.length)
      val _ = found.foldLeft(0) { (at, column) =>
        System.arraycopy(Decimal128.highsOf(column), 0, highs, at, column.length)
        System.arraycopy(column.lows, 0, lows, at, column.length)
        at + column.length
      }
      WideInput.ownedWideDecimals(name, precision, scale, highs, lows, presence(found))
    }

  private def uuids(
      batches: Seq[ColumnBatch],
      ordinal: Int,
      name: String,
  ): Option[WideInput] =
    all(
      batches.map(batch =>
        batch.columns.lift(ordinal) match
          case Some(column: UuidColumn) => Some(column)
          case _ => None,
      ),
    ).map { found =>
      found.headOption match
        case Some(single) if found.size == 1 && single.msbs.length == single.length =>
          WideInput.ownedNullableUuids(name, single.msbs, single.lssbs, presence(found))
        case _ =>
          val msbs = new Array[Long](found.iterator.map(_.length).sum)
          val lssbs = new Array[Long](msbs.length)
          val _ = found.foldLeft(0) { (at, column) =>
            System.arraycopy(column.msbs, 0, msbs, at, column.length)
            System.arraycopy(column.lssbs, 0, lssbs, at, column.length)
            at + column.length
          }
          WideInput.ownedNullableUuids(name, msbs, lssbs, presence(found))
    }

  /**
   * Presence for the gathered columns. A fully present column set fills one all-true array; a set
   * with nulls packs each batch's validity words directly, without a per-row `isValid` scan.
   */
  private def presence(columns: Seq[Column]): Array[Boolean] =
    val out = new Array[Boolean](columns.iterator.map(_.length).sum)
    if columns.forall(fullyPresent) then
      @tailrec def fill(index: Int): Unit =
        if (index < out.length) then
          out(index) = true
          fill(index + 1)
      fill(0)
      out
    else
      val _ = columns.foldLeft(0) { (at, column) =>
        pack(out, at, column)
        at + column.length
      }
      out

  /** Every live row present, checked word at a time. */
  private def fullyPresent(column: Column): Boolean =
    val words = column.validity.words
    val fullWords = column.length >>> 6
    @tailrec def dense(index: Int): Boolean =
      if (index >= fullWords) then true
      else if (words(index) != -1L) then false
      else dense(index + 1)
    if (!dense(0)) then false
    else
      val tail = column.length & 63
      tail == 0 || (words(fullWords) & ((1L << tail) - 1L)) == ((1L << tail) - 1L)

  private def pack(out: Array[Boolean], at: Int, column: Column): Unit =
    val words = column.validity.words
    val fullWords = column.length >>> 6
    @tailrec def word(wordIndex: Int, row: Int): Unit =
      if (wordIndex < fullWords) then
        val bits = words(wordIndex)
        @tailrec def bit(bitIndex: Int, atRow: Int): Unit =
          if (bitIndex < 64) then
            out(at + atRow) = ((bits >>> bitIndex) & 1L) != 0
            bit(bitIndex + 1, atRow + 1)
        bit(0, row)
        word(wordIndex + 1, row + 64)
    word(0, 0)
    @tailrec def tail(bit: Int, row: Int): Unit =
      if (bit < (column.length & 63)) then
        out(at + row) = ((words(fullWords) >>> bit) & 1L) != 0
        tail(bit + 1, row + 1)
    tail(0, fullWords << 6)

  private def all[A](options: Seq[Option[A]]): Option[Vector[A]] =
    options.foldLeft[Option[Vector[A]]](Some(Vector.empty[A])) { (acc, next) =>
      acc.flatMap(found => next.map(value => found :+ value))
    }

end ColumnSliceInputs
