package com.ewoodbury.scarlet.columnar.internal

import scala.annotation.tailrec

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.UnsupportedColumn

/**
 * One hash of every group key of a row, by content, so equal keys agree across batches and
 * dictionaries. A null part hashes as its own constant. The result is finalized with a mix that no
 * group table uses, so a bucket's rows do not cluster in the table that folds them.
 */
private[scarlet] object KeyHash:

  private val NullPart = 0x5bd1e995

  private val Seed = 0x2545f491

  /** False for a bool key, which the group kernels take another way. */
  def supports(kind: ColumnKind): Boolean = kind match
    case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Float64 | ColumnKind.Float32 |
        ColumnKind.Utf8 | ColumnKind.Date | ColumnKind.Timestamp | ColumnKind.Time |
        ColumnKind.Binary | ColumnKind.Uuid | ColumnKind.Decimal(_, _) =>
      true
    case _ => false

  /** A non-negative hash of the key columns `keys` at each row of `batch`. */
  def of(batch: ColumnBatch, keys: Vector[Int]): Int => Int =
    val parts = keys.map(at => part(WideGroup.columnAt(batch, at))).toArray
    row => finish(combine(parts, row, 0, Seed))

  /**
   * [[of]] for the key of a join. Decimals of two scales join by value, so equal values agree here
   * whatever their scales.
   */
  def ofJoinKey(batch: ColumnBatch, key: Int): Int => Int =
    WideGroup.columnAt(batch, key) match
      case c: DecimalColumn =>
        val words = c.validity.words
        row =>
          finish(
            if !Validity.isSet(words, row) then NullPart
            else Decimal128.hash(c, row),
          )
      case _ => of(batch, Vector(key))

  @tailrec
  private def combine(parts: Array[Int => Int], row: Int, at: Int, hash: Int): Int =
    if at >= parts.length then hash
    else
      val next = Integer.rotateLeft(hash * 0x9e3779b1, 13) ^ parts(at)(row)
      combine(parts, row, at + 1, next)

  /** The MurmurHash3 finalizer, shifted to drop the sign. */
  private def finish(hash: Int): Int =
    val first = (hash ^ (hash >>> 16)) * 0x85ebca6b
    val second = (first ^ (first >>> 13)) * 0xc2b2ae35
    (second ^ (second >>> 16)) >>> 1

  private def part(column: Column): Int => Int =
    val words = column.validity.words
    val value: Int => Int = column match
      case c: Int32Column => row => c.values(row)
      case c: DateColumn => row => c.values(row)
      case c: Int64Column => row => java.lang.Long.hashCode(c.values(row))
      case c: TimestampColumn => row => java.lang.Long.hashCode(c.values(row))
      case c: TimeColumn => row => java.lang.Long.hashCode(c.values(row))
      case c: DecimalColumn =>
        // The two halves of a value of one long hash as the long does, so batches of both agree.
        row => java.lang.Long.hashCode(c.lows(row)) ^ Decimal128.highHash(c, row)
      case c: DictUtf8Column =>
        val hashes = c.hashesFor(c.length)
        row => DictUtf8Column.hashAt(hashes, c.texts, c.codes(row))
      case c: BinaryColumn => row => bytesHash(c.bytes, c.offsets(row), c.offsets(row + 1), 1)
      case c: UuidColumn =>
        row => java.lang.Long.hashCode(c.msbs(row) * 31L + c.lssbs(row))
      case nested: NestedColumn => UnsupportedColumn.nested(nested.kind)
      case c: Float64Column =>
        row =>
          val v = c.values(row)
          java.lang.Long.hashCode(
            java.lang.Double.doubleToLongBits(if v == 0.0 then 0.0 else v),
          )
      case c: Float32Column =>
        row =>
          val v = c.values(row)
          java.lang.Float.floatToIntBits(if v == 0.0f then 0.0f else v)
      case c: BoolColumn => row => c.values(row).toInt
    row => if Validity.isSet(words, row) then value(row) else NullPart

  @tailrec
  private def bytesHash(bytes: Array[Byte], at: Int, end: Int, hash: Int): Int =
    if at >= end then hash else bytesHash(bytes, at + 1, end, 31 * hash + bytes(at))
