package com.ewoodbury.scarlet.columnar

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.internal.{GroupList, Measure}
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind}

/** Multi-key groups run on the dense key table and agree with the cell fold (695). */
final class TestWideGroupMultiKey695 extends AnyFlatSpec with Matchers:

  private def batch(columns: Vector[Column]): ColumnBatch =
    new ColumnBatch(
      columns.map(_.logicalType),
      columns,
      columns.headOption.map(_.length).getOrElse(0),
    )

  private def intCol(values: Vector[Option[Int]]): Int32Column =
    Int32Column.fromNullable(values)

  private def longCol(values: Vector[Option[Long]]): Int64Column =
    Int64Column.fromNullable(values)

  private def textCol(values: Vector[Option[String]]): DictUtf8Column =
    DictUtf8Column.fromNullable(values)

  private def sameFold(
      input: Seq[ColumnBatch],
      fields: Vector[ColumnField],
      keys: Vector[Int],
      measures: Vector[Measure],
  ): Unit =
    val (out, result) = WideGroupList.aggregate(input, fields, keys, measures)
    val expected = GroupList.fold(
      fields,
      keys,
      measures,
      input.flatMap { batch =>
        val used = keys.toSet ++ measures.map(_.source)
        (0 until batch.length).map { row =>
          fields.indices.map { ordinal =>
            if used.contains(ordinal) then WideBatch.cellAt(batch, fields, ordinal, row)
            else Cell.Null
          }.toVector
        }
      },
    )
    result.length shouldBe expected.length
    val got = (0 until result.length).map { row =>
      out.indices.map(ordinal => WideBatch.cellAt(result, out, ordinal, row)).toVector
    }.toVector
    got shouldBe expected

  "an int and int group" should "sum, bound, count present, and count distinct" in {
    val fields = Vector(
      ColumnField("k1", ColumnKind.Int32),
      ColumnField("k2", ColumnKind.Int32),
      ColumnField("v", ColumnKind.Int32),
    )
    val input = Vector(
      batch(
        Vector(
          intCol(Vector(Some(1), Some(1), Some(2), None)),
          intCol(Vector(Some(1), Some(1), Some(1), Some(1))),
          intCol(Vector(Some(10), None, Some(3), Some(4))),
        ),
      ),
      batch(
        Vector(
          intCol(Vector(Some(1), Some(2))),
          intCol(Vector(Some(1), Some(2))),
          intCol(Vector(Some(5), Some(7))),
        ),
      ),
    )
    sameFold(
      input,
      fields,
      Vector(0, 1),
      Vector(
        Measure.Sum(2),
        Measure.Min(2),
        Measure.Max(2),
        Measure.Present(2),
        Measure.Distinct(2),
      ),
    )
  }

  "an int and string group" should "sum a decimal measure and count distinct strings" in {
    val fields = Vector(
      ColumnField("k1", ColumnKind.Int32),
      ColumnField("k2", ColumnKind.Utf8),
      ColumnField("amount", ColumnKind.Decimal(10, 2)),
      ColumnField("tag", ColumnKind.Utf8),
    )
    val amounts = DecimalColumn.of(
      10,
      2,
      Array(150L, 250L, 0L, 100L),
      Validity.pack(4, row => row != 2),
      4,
    )
    val input = Vector(
      batch(
        Vector(
          intCol(Vector(Some(1), Some(1), Some(1), Some(2))),
          textCol(Vector(Some("a"), Some("a"), Some("b"), Some("a"))),
          amounts,
          textCol(Vector(Some("x"), Some("y"), Some("x"), Some("x"))),
        ),
      ),
    )
    sameFold(
      input,
      fields,
      Vector(0, 1),
      Vector(Measure.Sum(2), Measure.Distinct(3), Measure.Present(2)),
    )
  }

  "a long and int group" should "keep an all-null measure group" in {
    val fields = Vector(
      ColumnField("k1", ColumnKind.Int64),
      ColumnField("k2", ColumnKind.Int32),
      ColumnField("v", ColumnKind.Int32),
    )
    val input = Vector(
      batch(
        Vector(
          longCol(Vector(Some(9L), Some(9L), Some(8L))),
          intCol(Vector(Some(1), Some(1), Some(1))),
          intCol(Vector(None, None, Some(2))),
        ),
      ),
    )
    sameFold(
      input,
      fields,
      Vector(0, 1),
      Vector(Measure.Sum(2), Measure.Min(2), Measure.Present(2)),
    )
  }
