package com.ewoodbury.scarlet.columnar

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.internal.{GroupList, Measure}
import com.ewoodbury.scarlet.core.{Cell, ColumnField, ColumnKind}

/**
 * Multi-key groups grow past the initial table cap and match GroupList.fold with nulls and unboxed
 * distinct sets.
 */
final class TestWideGroupMultiKeyGrow extends AnyFlatSpec with Matchers:

  private def batch(columns: Vector[Column]): ColumnBatch =
    new ColumnBatch(
      columns.map(_.logicalType),
      columns,
      columns.headOption.map(_.length).getOrElse(0),
    )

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
      input.flatMap { b =>
        val used = keys.toSet ++ measures.map(_.source)
        (0 until b.length).map { row =>
          fields.indices.map { ordinal =>
            if used.contains(ordinal) then WideBatch.cellAt(b, fields, ordinal, row)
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

  "multi-key group" should "grow past initial cap with nulls and unboxed int/string distinct sets" in {
    val groups = 2500
    val rows = 6000
    val fields = Vector(
      ColumnField("k1", ColumnKind.Int32),
      ColumnField("k2", ColumnKind.Utf8),
      ColumnField("k3", ColumnKind.Int64),
      ColumnField("v", ColumnKind.Int64),
      ColumnField("di", ColumnKind.Int64),
      ColumnField("ds", ColumnKind.Utf8),
    )

    val k1 = Int32Column.fromNullable(Vector.tabulate(rows) { i =>
      val g = i % groups
      if g == 0 then None else Some(g)
    })
    val k2 = DictUtf8Column.fromNullable(Vector.tabulate(rows) { i =>
      val g = i % groups
      if g == 1 then None else Some(s"u-${g % 700}")
    })
    val k3 = Int64Column.fromNullable(Vector.tabulate(rows) { i =>
      val g = i % groups
      if g == 2 then None else Some(g.toLong * 10L)
    })
    val v = Int64Column.fromNullable(Vector.tabulate(rows)(i => Some((i % 50).toLong)))
    val di = Int64Column.fromNullable(Vector.tabulate(rows) { i =>
      if i % 7 == 0 then None else Some((i / groups).toLong % 2L)
    })
    val ds = DictUtf8Column.fromNullable(Vector.tabulate(rows) { i =>
      if i % 11 == 0 then None else Some(s"tag-${(i / groups) % 2}")
    })

    sameFold(
      Vector(batch(Vector(k1, k2, k3, v, di, ds))),
      fields,
      Vector(0, 1, 2),
      Vector(
        Measure.Present(3),
        Measure.Sum(3),
        Measure.Distinct(4),
        Measure.Distinct(5),
      ),
    )
  }
