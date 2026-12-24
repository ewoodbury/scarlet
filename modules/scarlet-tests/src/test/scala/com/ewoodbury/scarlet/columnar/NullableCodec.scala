package com.ewoodbury.scarlet.columnar
import com.ewoodbury.scarlet.columnar.internal.*

/**
 * Test-side builders and readers for nullable single-column and int-pair batches. A clear validity
 * bit is `None`. Production code reads batches through [[BatchCodec]].
 */
object NullableCodec:

  def nullableIntPairs(values: Seq[(Option[Int], Option[Int])]): ColumnBatch =
    val n = values.size
    def side(pick: ((Option[Int], Option[Int])) => Option[Int]): Int32Column =
      val cells = values.map(pick)
      Int32Column.of(
        cells.map(_.getOrElse(0)).toArray,
        Validity.packed(cells.map(_.nonEmpty).toArray),
        n,
      )
    val (left, right) = (side(_._1), side(_._2))
    new ColumnBatch(Vector(LogicalType.Int32, LogicalType.Int32), Vector(left, right), n)

  def decodeNullableInts(batch: ColumnBatch): Seq[Option[Int]] =
    read(batch, 0) { case c: Int32Column => row => c.values(row) }

  def decodeNullableLongs(batch: ColumnBatch): Seq[Option[Long]] =
    read(batch, 0) { case c: Int64Column => row => c.values(row) }

  def decodeNullableFloat64s(batch: ColumnBatch): Seq[Option[Double]] =
    read(batch, 0) { case c: Float64Column => row => c.values(row) }

  def decodeNullableStrings(batch: ColumnBatch): Seq[Option[String]] =
    read(batch, 0) { case c: DictUtf8Column => row => c.dictionary(c.codes(row)) }

  def decodeNullableBools(batch: ColumnBatch): Seq[Option[Boolean]] =
    read(batch, 0) { case c: BoolColumn => row => c.values(row) != 0 }

  def decodeNullableIntPairs(batch: ColumnBatch): Seq[(Option[Int], Option[Int])] =
    val int = (ordinal: Int) =>
      read(batch, ordinal) { case c: Int32Column => row => c.values(row) }
    int(0).zip(int(1))

  private def read[A](batch: ColumnBatch, ordinal: Int)(
      cell: PartialFunction[Column, Int => A],
  ): Seq[Option[A]] =
    val column =
      batch.columns.lift(ordinal).getOrElse(throw new IllegalArgumentException("no column"))
    val at = cell.applyOrElse(
      column,
      (other: Column) => throw new IllegalArgumentException(s"unexpected ${other.logicalType}"),
    )
    Seq.tabulate(column.length)(row => if (column.isValid(row)) then Some(at(row)) else None)
