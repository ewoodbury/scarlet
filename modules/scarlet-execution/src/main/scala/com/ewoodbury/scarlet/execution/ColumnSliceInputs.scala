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

  /**
   * One all-true presence array per length within one result action. Dense result columns share
   * it; the arrays are read-only after publication and callers get copies through the public API.
   */
  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  final class PresenceCache:
    private var lastLength = -1
    private var last = Array.emptyBooleanArray

    def allTrue(length: Int): Array[Boolean] =
      if length == 0 then Array.emptyBooleanArray
      else if length == lastLength then last
      else
        val out = new Array[Boolean](length)
        java.util.Arrays.fill(out, true)
        lastLength = length
        last = out
        out

  def inputs(batches: Seq[ColumnBatch], fields: Vector[ColumnField]): Option[Vector[WideInput]] =
    inputs(batches, fields, new PresenceCache)

  def inputs(
      batches: Seq[ColumnBatch],
      fields: Vector[ColumnField],
      presence: PresenceCache,
  ): Option[Vector[WideInput]] =
    if batches.exists(batch => batch.columns.length != fields.length) then None
    else
      all(fields.zipWithIndex.map { (field, ordinal) =>
        column(batches, field, ordinal, presence)
      })

  private def column(
      batches: Seq[ColumnBatch],
      field: ColumnField,
      ordinal: Int,
      presence: PresenceCache,
  ): Option[WideInput] =
    field.kind match
      case ColumnKind.Int32 =>
        raw[Int](
          batches,
          ordinal,
          (values, present, dense) => WideInput.ownedInts(field.name, values, present, dense),
          {
            case column: Int32Column if !(0 until column.length).exists(column.isAbsent) =>
              Some(column)
            case _ => None
          },
          {
            case column: Int32Column => column.values
            case _ => throw new IllegalStateException("unexpected column")
          },
          presence,
        )
      case ColumnKind.Int64 =>
        raw[Long](
          batches,
          ordinal,
          (values, present, dense) => WideInput.ownedLongs(field.name, values, present, dense),
          {
            case column: Int64Column => Some(column)
            case _ => None
          },
          {
            case column: Int64Column => column.values
            case _ => throw new IllegalStateException("unexpected column")
          },
          presence,
        )
      case ColumnKind.Decimal(precision, scale) =>
        raw[Long](
          batches,
          ordinal,
          (values, present, dense) =>
            WideInput.ownedDecimals(field.name, precision, scale, values, present, dense),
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
          presence,
        )
      case ColumnKind.Float64 =>
        raw[Double](
          batches,
          ordinal,
          (values, present, dense) => WideInput.ownedDoubles(field.name, values, present, dense),
          {
            case column: Float64Column => Some(column)
            case _ => None
          },
          {
            case column: Float64Column => column.values
            case _ => throw new IllegalStateException("unexpected column")
          },
          presence,
        )
      case ColumnKind.Float32 =>
        raw[Float](
          batches,
          ordinal,
          (values, present, dense) => WideInput.ownedFloats(field.name, values, present, dense),
          {
            case column: Float32Column => Some(column)
            case _ => None
          },
          {
            case column: Float32Column => column.values
            case _ => throw new IllegalStateException("unexpected column")
          },
          presence,
        )
      case ColumnKind.Bool =>
        gather[Boolean](batches, ordinal, presence) { column =>
          column match
            case bool: BoolColumn =>
              Some((row, out, at) => out(at + row) = bool.values(row) != 0.toByte)
            case _ => None
        }((values, present, dense) => WideInput.ownedBools(field.name, values, present, dense))
      case ColumnKind.Utf8 =>
        gather[String](batches, ordinal, presence) { column =>
          column match
            case dict: DictUtf8Column =>
              Some((row, out, at) =>
                out(at + row) =
                  if dict.validity.isValid(row) then dict.texts(dict.codes(row)) else "",
              )
            case _ => None
        }((values, present, dense) =>
          WideInput.ownedCodedStrings(field.name, values, present, None, dense),
        )
      case ColumnKind.Date =>
        raw[Int](
          batches,
          ordinal,
          (values, present, dense) =>
            WideInput.ownedNullableDates(field.name, values, present, dense),
          {
            case column: DateColumn => Some(column)
            case _ => None
          },
          {
            case column: DateColumn => column.values
            case _ => throw new IllegalStateException("unexpected column")
          },
          presence,
        )
      case ColumnKind.Timestamp =>
        raw[Long](
          batches,
          ordinal,
          (values, present, dense) =>
            WideInput.ownedNullableTimestamps(field.name, values, present, dense),
          {
            case column: TimestampColumn => Some(column)
            case _ => None
          },
          {
            case column: TimestampColumn => column.values
            case _ => throw new IllegalStateException("unexpected column")
          },
          presence,
        )
      case ColumnKind.Time =>
        raw[Long](
          batches,
          ordinal,
          (values, present, _) => WideInput.nullableTimes(field.name, values, present),
          {
            case column: TimeColumn => Some(column)
            case _ => None
          },
          {
            case column: TimeColumn => column.values
            case _ => throw new IllegalStateException("unexpected column")
          },
          presence,
        )
      case ColumnKind.Binary =>
        gather[BinaryBytes](batches, ordinal, presence) { column =>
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
        }((values, present, dense) =>
          WideInput.ownedNullableBinaries(field.name, values, present, dense),
        )
      case ColumnKind.Uuid => uuids(batches, ordinal, field.name, presence)

  /**
   * One raw-array column kind. Accepts the batches' columns, then scatters each live prefix into
   * one final array. A single batch whose value array has no spare capacity is handed over as-is.
   */
  private def raw[A: ClassTag](
      batches: Seq[ColumnBatch],
      ordinal: Int,
      build: (Array[A], Array[Boolean], Boolean) => WideInput,
      accept: Column => Option[Column],
      values: Column => Array[A],
      cache: PresenceCache,
  ): Option[WideInput] =
    all(batches.map(batch => batch.columns.lift(ordinal).flatMap(accept))).map { found =>
      val dense = found.forall(fullyPresent)
      val present = presenceOf(found, dense, cache)
      found.headOption match
        case Some(single) if found.size == 1 && values(single).length == single.length =>
          build(values(single), present, dense)
        case _ =>
          val out = new Array[A](found.iterator.map(_.length).sum)
          val _ = found.foldLeft(0) { (at, column) =>
            System.arraycopy(values(column), 0, out, at, column.length)
            at + column.length
          }
          build(out, present, dense)
    }

  /** A column kind that materializes a fresh value per row: fill the final array in place. */
  private def gather[A: ClassTag](
      batches: Seq[ColumnBatch],
      ordinal: Int,
      cache: PresenceCache,
  )(write: Column => Option[(Int, Array[A], Int) => Unit])(
      build: (Array[A], Array[Boolean], Boolean) => WideInput,
  ): Option[WideInput] =
    all(batches.map(batch => batch.columns.lift(ordinal).flatMap(write))).map { found =>
      val columns = batches.flatMap(_.columns.lift(ordinal))
      val dense = columns.forall(fullyPresent)
      val out = new Array[A](columns.iterator.map(_.length).sum)
      val _ = columns.zip(found).foldLeft(0) { (at, pair) =>
        (0 until pair._1.length).foreach(row => pair._2(row, out, at))
        at + pair._1.length
      }
      build(out, presenceOf(columns, dense, cache), dense)
    }

  private def uuids(
      batches: Seq[ColumnBatch],
      ordinal: Int,
      name: String,
      cache: PresenceCache,
  ): Option[WideInput] =
    all(
      batches.map(batch =>
        batch.columns.lift(ordinal) match
          case Some(column: UuidColumn) => Some(column)
          case _ => None,
      ),
    ).map { found =>
      val dense = found.forall(fullyPresent)
      val present = presenceOf(found, dense, cache)
      found.headOption match
        case Some(single) if found.size == 1 && single.msbs.length == single.length =>
          WideInput.ownedNullableUuids(name, single.msbs, single.lssbs, present, dense)
        case _ =>
          val msbs = new Array[Long](found.iterator.map(_.length).sum)
          val lssbs = new Array[Long](msbs.length)
          val _ = found.foldLeft(0) { (at, column) =>
            System.arraycopy(column.msbs, 0, msbs, at, column.length)
            System.arraycopy(column.lssbs, 0, lssbs, at, column.length)
            at + column.length
          }
          WideInput.ownedNullableUuids(name, msbs, lssbs, present, dense)
    }

  /**
   * Presence for the gathered columns. A fully present column set reuses the action's one all-true
   * array for its length; a set with nulls packs each batch's validity words directly, without a
   * per-row `isValid` scan.
   */
  private def presenceOf(
      columns: Seq[Column],
      dense: Boolean,
      cache: PresenceCache,
  ): Array[Boolean] =
    val total = columns.iterator.map(_.length).sum
    if dense then cache.allTrue(total)
    else
      val out = new Array[Boolean](total)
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
