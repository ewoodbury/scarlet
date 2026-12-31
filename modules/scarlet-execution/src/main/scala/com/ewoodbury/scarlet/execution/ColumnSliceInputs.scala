package com.ewoodbury.scarlet.execution

import java.util.Arrays

import scala.annotation.tailrec
import scala.reflect.ClassTag

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

/**
 * Rebuilds one `WideInput` per field from executed column batches, without decoding rows. Every
 * batch must have the field width and a column of the field's kind at each ordinal. A width
 * mismatch or a kind mismatch declines (`None`) so the caller can fall back to the row path. An
 * `Int32` outer-join absence mark declines too, unless `allowAbsence` is set. Only `Int32` and
 * `Int64` carry that mark. With `allowAbsence`, a clear validity bit is null, matching
 * [[com.ewoodbury.scarlet.columnar.internal.WideBatch.cellAt]]. A null placeholder that is not
 * already the zero the row encoder stores is written on a copy of the published array.
 *
 * Each field is gathered once: batch values are scattered straight into the final array, and the
 * presence array is built from the validity words only when some row is null. A single batch whose
 * value array has no spare capacity is handed to the owned builder as-is, since the column never
 * mutates its arrays after publication. Fully present columns share one read-only all-true
 * presence array per length from the action's [[PresenceCache]] and skip the validity scan.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var"))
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

  def inputs(
      batches: Seq[ColumnBatch],
      fields: Vector[ColumnField],
  ): Option[Vector[WideInput]] =
    inputs(batches, fields, new PresenceCache, false, false)

  def inputs(
      batches: Seq[ColumnBatch],
      fields: Vector[ColumnField],
      allowAbsence: Boolean,
  ): Option[Vector[WideInput]] =
    inputs(batches, fields, new PresenceCache, allowAbsence, false)

  def inputs(
      batches: Seq[ColumnBatch],
      fields: Vector[ColumnField],
      presence: PresenceCache,
      allowAbsence: Boolean,
      lazyText: Boolean = false,
  ): Option[Vector[WideInput]] =
    if batches.exists(batch => batch.columns.length != fields.length) then None
    else
      all(fields.zipWithIndex.map { (field, ordinal) =>
        column(batches, field, ordinal, presence, allowAbsence, lazyText)
      })

  private def column(
      batches: Seq[ColumnBatch],
      field: ColumnField,
      ordinal: Int,
      presence: PresenceCache,
      allowAbsence: Boolean,
      lazyText: Boolean,
  ): Option[WideInput] =
    field.kind match
      case ColumnKind.Unsupported(_) | _: ColumnKind.Nested => None
      case ColumnKind.Int32 =>
        raw[Int](
          batches,
          ordinal,
          (values, present, dense) => WideInput.ownedInts(field.name, values, present, dense),
          {
            case column: Int32Column if allowAbsence || !column.anyAbsent => Some(column)
            case _ => None
          },
          {
            case column: Int32Column => intsOf(column, allowAbsence)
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
            case column: Int64Column => longsOf(column, allowAbsence)
            case _ => throw new IllegalStateException("unexpected column")
          },
          presence,
        )
      case ColumnKind.Decimal(precision, scale)
          if batches.exists(_.columns.lift(ordinal).exists(Decimal128.isWide)) =>
        wideDecimals(batches, ordinal, field.name, precision, scale, presence)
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
      case ColumnKind.Bool => bools(batches, ordinal, field.name, presence)
      case ColumnKind.Utf8 => utf8s(batches, ordinal, field.name, presence, lazyText)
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
          (values, present, _) => WideInput.ownedNullableTimes(field.name, values, present),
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
      case ColumnKind.Binary => binaries(batches, ordinal, field.name, presence)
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
      // Empty batches contribute no rows, so a partition of one real batch plus empty
      // batches still hands the real batch's exact-length array over as-is.
      val live = found.filter(_.length != 0)
      def gather(): WideInput =
        val out = new Array[A](found.iterator.map(_.length).sum)
        val _ = found.foldLeft(0) { (at, column) =>
          System.arraycopy(values(column), 0, out, at, column.length)
          at + column.length
        }
        build(out, present, dense)
      live.headOption match
        case Some(single) if live.size == 1 =>
          val taken = values(single)
          if taken.length == single.length then build(taken, present, dense) else gather()
        case _ =>
          gather()
    }

  /**
   * The published int array, or a copy whose null slots hold `0`. Absence uses the validity bit,
   * which is what the row decoder reads. The published array is not written.
   */
  private def intsOf(column: Int32Column, allowAbsence: Boolean): Array[Int] =
    if allowAbsence && column.anyAbsent then
      zeroedInts(column.values, column.validity, column.length)
    else column.values

  /** The published long array, or a copy whose null slots hold `0`. See [[intsOf]]. */
  private def longsOf(column: Int64Column, allowAbsence: Boolean): Array[Long] =
    if allowAbsence && column.anyAbsent then
      zeroedLongs(column.values, column.validity, column.length)
    else column.values

  private def zeroedInts(values: Array[Int], validity: Validity, length: Int): Array[Int] =
    var row = 0
    var dirty = values.length != length
    while row < length && !dirty do
      if !validity.isValid(row) && values(row) != 0 then dirty = true
      row += 1
    if !dirty then values
    else
      val out = Arrays.copyOf(values, length)
      row = 0
      while row < length do
        if !validity.isValid(row) then out(row) = 0
        row += 1
      out

  private def zeroedLongs(values: Array[Long], validity: Validity, length: Int): Array[Long] =
    var row = 0
    var dirty = values.length != length
    while row < length && !dirty do
      if !validity.isValid(row) && values(row) != 0L then dirty = true
      row += 1
    if !dirty then values
    else
      val out = Arrays.copyOf(values, length)
      row = 0
      while row < length do
        if !validity.isValid(row) then out(row) = 0L
        row += 1
      out

  /** A boolean column: fill the final array with a plain loop over each batch's values. */
  private def bools(
      batches: Seq[ColumnBatch],
      ordinal: Int,
      name: String,
      cache: PresenceCache,
  ): Option[WideInput] =
    all(
      batches.map(batch =>
        batch.columns.lift(ordinal) match
          case Some(column: BoolColumn) => Some(column)
          case _ => None,
      ),
    ).map { found =>
      val dense = found.forall(fullyPresent)
      val present = presenceOf(found, dense, cache)
      val out = new Array[Boolean](found.iterator.map(_.length).sum)
      val _ = found.foldLeft(0) { (at, column) =>
        var row = 0
        while (row < column.length) {
          out(at + row) = column.values(row) != 0.toByte
          row += 1
        }
        at + column.length
      }
      WideInput.ownedBools(name, out, present, dense)
    }

  /**
   * A dictionary text column. A result keeps the codes and the dictionary, and decodes a string
   * when a reader asks. Every other caller still expands each present row.
   */
  private def utf8s(
      batches: Seq[ColumnBatch],
      ordinal: Int,
      name: String,
      cache: PresenceCache,
      lazyText: Boolean,
  ): Option[WideInput] =
    all(
      batches.map(batch =>
        batch.columns.lift(ordinal) match
          case Some(column: DictUtf8Column) => Some(column)
          case _ => None,
      ),
    ).map { found =>
      val dense = found.forall(fullyPresent)
      val present = presenceOf(found, dense, cache)
      if lazyText && sharedDictionary(found) then codedUtf8(name, found, present, dense)
      else expandedUtf8(name, found, present, dense)
    }

  /** One dictionary, by reference, across every batch of the column. */
  private def sharedDictionary(found: Seq[DictUtf8Column]): Boolean =
    found.headOption match
      case Some(first) =>
        val texts = first.texts
        found.forall(column => (column.texts eq texts))
      case None => false

  /** Codes over the first batch's dictionary. A single exact array is shared. */
  private def codedUtf8(
      name: String,
      found: Seq[DictUtf8Column],
      present: Array[Boolean],
      dense: Boolean,
  ): WideInput =
    val codes = codesOf(found)
    found.headOption match
      case Some(first) =>
        WideInput.codedText(name, first.view(codes), Array.empty[String], present, dense)
      case None => expandedUtf8(name, found, present, dense)

  private def codesOf(found: Seq[DictUtf8Column]): Array[Int] =
    if found.lengthCompare(1) == 0 then
      found.headOption match
        case Some(single) if single.codes.length == single.length => single.codes
        case Some(single) => Arrays.copyOf(single.codes, single.length)
        case None => Array.empty[Int]
    else
      val out = new Array[Int](found.iterator.map(_.length).sum)
      val _ = found.foldLeft(0) { (at, column) =>
        System.arraycopy(column.codes, 0, out, at, column.length)
        at + column.length
      }
      out

  /** One string per row. Present rows are decoded; absent rows store `""`. */
  private def expandedUtf8(
      name: String,
      found: Seq[DictUtf8Column],
      present: Array[Boolean],
      dense: Boolean,
  ): WideInput =
    val out = new Array[String](found.iterator.map(_.length).sum)
    val _ = found.foldLeft(0) { (at, column) =>
      var row = 0
      while (row < column.length) {
        out(at + row) =
          if column.validity.isValid(row) then column.texts(column.codes(row)) else ""
        row += 1
      }
      at + column.length
    }
    WideInput.ownedCodedStrings(name, out, present, None, dense)

  /** A binary column: copy each present row's slice with a plain loop per batch. */
  private def binaries(
      batches: Seq[ColumnBatch],
      ordinal: Int,
      name: String,
      cache: PresenceCache,
  ): Option[WideInput] =
    all(
      batches.map(batch =>
        batch.columns.lift(ordinal) match
          case Some(column: BinaryColumn) => Some(column)
          case _ => None,
      ),
    ).map { found =>
      val dense = found.forall(fullyPresent)
      val present = presenceOf(found, dense, cache)
      val out = new Array[BinaryBytes](found.iterator.map(_.length).sum)
      val _ = found.foldLeft(0) { (at, column) =>
        var row = 0
        while (row < column.length) {
          out(at + row) =
            if column.validity.isValid(row) then
              BinaryBytes(
                java.util.Arrays.copyOfRange(
                  column.bytes,
                  column.offsets(row),
                  column.offsets(row + 1),
                ),
              )
            else BinaryBytes.empty
          row += 1
        }
        at + column.length
      }
      WideInput.ownedNullableBinaries(name, out, present, dense)
    }

  /** Both halves of each value, when a batch has a value of more than 18 digits. */
  private def wideDecimals(
      batches: Seq[ColumnBatch],
      ordinal: Int,
      name: String,
      precision: Int,
      scale: Int,
      cache: PresenceCache,
  ): Option[WideInput] =
    all(
      batches.map(batch =>
        batch.columns.lift(ordinal) match
          case Some(column: DecimalColumn) if column.scale == scale => Some(column)
          case _ => None,
      ),
    ).map { found =>
      val dense = found.forall(fullyPresent)
      val present = presenceOf(found, dense, cache)
      val highs = new Array[Long](found.iterator.map(_.length).sum)
      val lows = new Array[Long](highs.length)
      val _ = found.foldLeft(0) { (at, column) =>
        System.arraycopy(Decimal128.highsOf(column), 0, highs, at, column.length)
        System.arraycopy(column.lows, 0, lows, at, column.length)
        at + column.length
      }
      WideInput.ownedWideDecimals(name, precision, scale, highs, lows, present)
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
      val live = found.filter(_.length != 0)
      live.headOption match
        case Some(single) if live.size == 1 && single.msbs.length == single.length =>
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
    if options.exists(_.isEmpty) then None else Some(options.map(_.get).toVector)

end ColumnSliceInputs
