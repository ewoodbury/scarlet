package com.ewoodbury.scarlet.columnar

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{
  ColumnCompare,
  ColumnLiteral,
  CompareOp,
  WideColumns,
  WideInput,
}

/**
 * Wide-row batch filter and project against a row-at-a-time read.
 *
 * A null in the predicate column is dropped. A null in another column stays. Project drops,
 * reorders, or renames and does not compute.
 */
class TestWideBatch extends AnyFlatSpec with Matchers:

  private val greater = ColumnCompare(CompareOp.Gt, ColumnLiteral.Int32(1))

  "a wide row" should "filter an int column and drop another" in {
    val table = sample()
    val filtered = WideBatch.filter(WideBatch.encode(table), 0, greater)
    WideBatch.decode(filtered, table.fields) shouldBe Vector(
      row(table.fields, Cell.Int32(4), Cell.Null, Cell.Float64(3.5)),
      row(table.fields, Cell.Int32(2), Cell.Int64(40L), Cell.Float64(4.5)),
    )
    val spec = Vector((0, "n"), (2, "amount"))
    val projected = WideBatch.project(filtered, spec.map(_._1))
    WideBatch.decode(projected, named(table, spec)) shouldBe Vector(
      row(named(table, spec), Cell.Int32(4), Cell.Float64(3.5)),
      row(named(table, spec), Cell.Int32(2), Cell.Float64(4.5)),
    )
    same(table, 0, greater, spec)
  }

  it should "keep a null in a column the filter does not read" in {
    same(sample(), 0, greater, Vector((0, "n"), (1, "k")))
  }

  it should "compare a long and a double" in {
    val table = sample()
    same(
      table,
      1,
      ColumnCompare(CompareOp.Gt, ColumnLiteral.Int64(30L)),
      Vector((0, "n"), (1, "k")),
    )
    same(
      table,
      2,
      ColumnCompare(CompareOp.Ge, ColumnLiteral.Float64(3.5)),
      Vector((2, "x"), (0, "n")),
    )
  }

  it should "compare a bool and round-trip the other kinds" in {
    val flags = WideColumns(
      Vector(
        WideInput.nullableBools("b", Array(true, false, true), Array(true, false, true)),
        WideInput.nullableStrings("s", Array("a", "b", "c"), Array(true, true, false)),
        WideInput.nullableFloats("f", Array(1.0f, 2.0f, 3.0f), Array(true, false, true)),
      ),
    )
    roundTrip(flags)
    same(
      flags,
      0,
      ColumnCompare(CompareOp.Eq, ColumnLiteral.Bool(true)),
      Vector((0, "b"), (1, "s")),
    )
  }

  it should "drop every row when nothing passes" in {
    val table = sample()
    val compare = ColumnCompare(CompareOp.Gt, ColumnLiteral.Int32(100))
    val decoded = WideBatch.decode(
      WideBatch.filter(WideBatch.encode(table), 0, compare),
      table.fields,
    )
    decoded shouldBe Vector.empty[Row]
  }

  it should "encode columns that share an all-clear presence array as null" in {
    val length = 5
    val clear = new Array[Boolean](length)
    val emptyStrings = Array.fill(length)("")
    val zeros = new Array[Long](length)
    val table = WideColumns(
      Vector(
        WideInput.ownedNullableStrings("s", emptyStrings, clear),
        WideInput.ownedNullableLongs("k", zeros, clear),
        WideInput.ownedNullableInts("n", new Array[Int](length), clear),
        WideInput.ownedNullableDecimals("d", 10, 2, zeros, clear),
        WideInput.ints("v", Array(1, 2, 3, 4, 5)),
      ),
    )
    val batch = WideBatch.encode(table)
    WideBatch.decode(batch, table.fields) shouldBe table.rows
    table.rows.foreach(row => row.cells.take(4).foreach(_ shouldBe Cell.Null))
  }

  it should "refuse a compare the column does not support" in {
    val table = sample()
    an[IllegalArgumentException] should be thrownBy {
      WideBatch.filter(WideBatch.encode(table), 2, greater)
    }
  }

  /** The batch filter and project against a row-at-a-time read of the same table. */
  @SuppressWarnings(Array("org.wartremover.warts.Equals", "org.wartremover.warts.SeqApply"))
  private def same(
      table: WideColumns,
      ordinal: Int,
      compare: ColumnCompare,
      spec: Vector[(Int, String)],
  ): Unit =
    val kind = table.fields(ordinal).kind
    val expected = table.rows
      .filter { current =>
        val cell = current.cells(ordinal)
        if compare.keepsAbsent(kind) then cell == Cell.Null
        else cell != Cell.Null && compare.keep(cell)
      }
      .map(current => Row(named(table, spec), spec.map((at, _) => current.cells(at))))
    val batch = WideBatch.project(
      WideBatch.filter(WideBatch.encode(table), ordinal, compare),
      spec.map(_._1),
    )
    WideBatch.decode(batch, named(table, spec)) shouldBe expected

  @SuppressWarnings(Array("org.wartremover.warts.SeqApply"))
  private def named(table: WideColumns, spec: Vector[(Int, String)]): Vector[ColumnField] =
    spec.map((at, name) => table.fields(at).copy(name = name))

  private def roundTrip(table: WideColumns): Unit =
    WideBatch.decode(WideBatch.encode(table), table.fields) shouldBe table.rows

  private def sample(): WideColumns =
    WideColumns(
      Vector(
        WideInput.nullableInts("n", Array(1, 0, 4, 2, 0), Array(true, false, true, true, true)),
        WideInput.nullableLongs(
          "k",
          Array(10L, 20L, 30L, 40L, 50L),
          Array(true, true, false, true, true),
        ),
        WideInput.doubles("x", Array(1.5, 2.5, 3.5, 4.5, 5.5)),
      ),
    )

  private def row(fields: Vector[ColumnField], cells: Cell*): Row =
    val values = cells.toVector
    require(values.size == fields.size, s"${values.size} cells for ${fields.size}")
    Row(fields, values)
