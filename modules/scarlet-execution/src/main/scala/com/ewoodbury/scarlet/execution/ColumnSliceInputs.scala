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
        gather[Int](batches, ordinal) {
          case column: Int32Column if !(0 until column.length).exists(column.isAbsent) =>
            Some((java.util.Arrays.copyOf(column.values, column.length), present(column)))
          case _ => None
        }.map((values, present) => WideInput.nullableInts(field.name, values, present))
      case ColumnKind.Int64 =>
        gather[Long](batches, ordinal) {
          case column: Int64Column =>
            Some((java.util.Arrays.copyOf(column.values, column.length), present(column)))
          case _ => None
        }.map((values, present) => WideInput.nullableLongs(field.name, values, present))
      case ColumnKind.Decimal(precision, scale) =>
        gather[Long](batches, ordinal) {
          case column: DecimalColumn if column.precision == precision && column.scale == scale =>
            Some((java.util.Arrays.copyOf(column.values, column.length), present(column)))
          case column: Int64Column =>
            Some((java.util.Arrays.copyOf(column.values, column.length), present(column)))
          case _ => None
        }.map((values, present) =>
          WideInput.nullableDecimals(field.name, precision, scale, values, present),
        )
      case ColumnKind.Float64 =>
        gather[Double](batches, ordinal) {
          case column: Float64Column =>
            Some((java.util.Arrays.copyOf(column.values, column.length), present(column)))
          case _ => None
        }.map((values, present) => WideInput.nullableDoubles(field.name, values, present))
      case ColumnKind.Float32 =>
        gather[Float](batches, ordinal) {
          case column: Float32Column =>
            Some((java.util.Arrays.copyOf(column.values, column.length), present(column)))
          case _ => None
        }.map((values, present) => WideInput.nullableFloats(field.name, values, present))
      case ColumnKind.Bool =>
        gather[Boolean](batches, ordinal) {
          case column: BoolColumn =>
            val values = Array.tabulate(column.length)(row => column.values(row) != 0.toByte)
            Some((values, present(column)))
          case _ => None
        }.map((values, present) => WideInput.nullableBools(field.name, values, present))
      case ColumnKind.Utf8 =>
        gather[String](batches, ordinal) {
          case column: DictUtf8Column =>
            val values = Array.tabulate(column.length) { row =>
              if column.validity.isValid(row) then column.dictionary(column.codes(row)) else ""
            }
            Some((values, present(column)))
          case _ => None
        }.map((values, present) => WideInput.nullableStrings(field.name, values, present))
      case ColumnKind.Date =>
        gather[Int](batches, ordinal) {
          case column: DateColumn =>
            Some((java.util.Arrays.copyOf(column.values, column.length), present(column)))
          case _ => None
        }.map((values, present) => WideInput.nullableDates(field.name, values, present))
      case ColumnKind.Timestamp =>
        gather[Long](batches, ordinal) {
          case column: TimestampColumn =>
            Some((java.util.Arrays.copyOf(column.values, column.length), present(column)))
          case _ => None
        }.map((values, present) => WideInput.nullableTimestamps(field.name, values, present))
      case ColumnKind.Time =>
        gather[Long](batches, ordinal) {
          case column: TimeColumn =>
            Some((java.util.Arrays.copyOf(column.values, column.length), present(column)))
          case _ => None
        }.map((values, present) => WideInput.nullableTimes(field.name, values, present))
      case ColumnKind.Binary =>
        gather[BinaryBytes](batches, ordinal) {
          case column: BinaryColumn =>
            val values = Array.tabulate(column.length) { row =>
              if column.validity.isValid(row) then
                BinaryBytes(
                  java.util.Arrays
                    .copyOfRange(column.bytes, column.offsets(row), column.offsets(row + 1)),
                )
              else BinaryBytes.empty
            }
            Some((values, present(column)))
          case _ => None
        }.map((values, present) => WideInput.nullableBinaries(field.name, values, present))
      case ColumnKind.Uuid =>
        gatherUuid(batches, ordinal).map { (msbs, lssbs, present) =>
          WideInput.nullableUuids(field.name, msbs, lssbs, present)
        }

  private def gatherUuid(
      batches: Seq[ColumnBatch],
      ordinal: Int,
  ): Option[(Array[Long], Array[Long], Array[Boolean])] =
    val parts = batches.map { batch =>
      batch.columns.lift(ordinal) match
        case Some(column: UuidColumn) =>
          Some(
            (
              java.util.Arrays.copyOf(column.msbs, column.length),
              java.util.Arrays.copyOf(column.lssbs, column.length),
              present(column),
            ),
          )
        case _ => None
    }
    all(parts).map { found =>
      val msbs = join(found.map(_._1))
      val lssbs = join(found.map(_._2))
      val present = join(found.map(_._3))
      (msbs, lssbs, present)
    }

  private def gather[A: ClassTag](
      batches: Seq[ColumnBatch],
      ordinal: Int,
  )(read: Column => Option[(Array[A], Array[Boolean])]): Option[(Array[A], Array[Boolean])] =
    all(batches.map(batch => batch.columns.lift(ordinal).flatMap(read))).map { found =>
      (join(found.map(_._1)), join(found.map(_._2)))
    }

  private def all[A](options: Seq[Option[A]]): Option[Vector[A]] =
    options.foldLeft[Option[Vector[A]]](Some(Vector.empty[A])) { (acc, next) =>
      acc.flatMap(found => next.map(value => found :+ value))
    }

  private def present(column: Column): Array[Boolean] =
    Array.tabulate(column.length)(row => column.validity.isValid(row))

  private def join[A: ClassTag](parts: Vector[Array[A]]): Array[A] =
    parts match
      case Vector() => new Array[A](0)
      case Vector(head) => head
      case _ =>
        val arrays = parts.toArray
        val out = new Array[A](arrays.iterator.map(_.length).sum)
        @tailrec def copyInto(index: Int, at: Int): Int =
          if index >= arrays.length then at
          else
            System.arraycopy(arrays(index), 0, out, at, arrays(index).length)
            copyInto(index + 1, at + arrays(index).length)
        val _ = copyInto(0, 0)
        out

end ColumnSliceInputs
