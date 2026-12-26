package com.ewoodbury.scarlet.columnar.internal

import com.ewoodbury.scarlet.core.*

/**
 * One hash of every group key of a row, by content, so equal keys agree across batches and
 * dictionaries. A null part hashes as its own constant. The result is finalized with a mix that no
 * group table uses, so a bucket's rows do not cluster in the table that folds them.
 */
private[scarlet] object KeyHash:

  private val NullPart = 0x5bd1e995

  private val Seed = 0x2545f491

  /** False for a float or bool key, which [[of]] does not hash. */
  def supports(kind: ColumnKind): Boolean = kind match
    case ColumnKind.Int32 | ColumnKind.Int64 | ColumnKind.Utf8 | ColumnKind.Date |
        ColumnKind.Timestamp | ColumnKind.Time | ColumnKind.Binary | ColumnKind.Uuid =>
      true
    case ColumnKind.Decimal(_, _) => true
    case _ => false

  /** A non-negative hash of the key columns `keys` at each row of `batch`. */
  def of(batch: ColumnBatch, keys: Vector[Int]): Int => Int =
    val parts = keys.map(at => part(WideGroup.columnAt(batch, at))).toArray
    row => finish(combine(parts, row))

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def combine(parts: Array[Int => Int], row: Int): Int =
    var hash = Seed
    var at = 0
    while (at < parts.length) {
      hash = Integer.rotateLeft(hash * 0x9e3779b1, 13) ^ parts(at)(row)
      at += 1
    }
    hash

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
      case c: DecimalColumn => row => java.lang.Long.hashCode(c.values(row))
      // String caches its hash code, so a repeated code costs one array read.
      case c: DictUtf8Column => row => c.dictionary(c.codes(row)).hashCode
      case c: BinaryColumn => row => bytesHash(c, row)
      case c: UuidColumn =>
        row => java.lang.Long.hashCode(c.msbs(row) * 31L + c.lssbs(row))
      case other =>
        throw new IllegalStateException(s"group key ${other.logicalType} cannot be hashed")
    row => if Validity.isSet(words, row) then value(row) else NullPart

  @SuppressWarnings(Array("org.wartremover.warts.Var"))
  private def bytesHash(column: BinaryColumn, row: Int): Int =
    var hash = 1
    var at = column.offsets(row)
    val end = column.offsets(row + 1)
    while (at < end) {
      hash = 31 * hash + column.bytes(at)
      at += 1
    }
    hash
