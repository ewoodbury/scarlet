package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*

/** A wide plan reads as Rel, then as ColumnOp. The column node is not the running plan. */
class TestColumnOp extends AnyFlatSpec with Matchers:

  private val fields = Vector(ColumnField("n", ColumnKind.Int32))
  private val scan = ColumnOp.Scan(Schema(fields))

  "a wide sort" should "read as a column sort over a column scan" in {
    val planned = source.sortColumn(0, descending = false)
    val rel = RelOf.fromWide(planned.plan).getOrElse(fail("wide sort did not read"))
    val column = ColumnOf.fromRel(rel)
    column shouldBe ColumnOp.Sort(scan, Vector(SortKey(0, false)))
    val physical = PhysicalOp.Columns(column)
    physical.kind shouldBe PhysicalOp.Kind.Columns
    physical.shape shouldBe "ColumnSort(ColumnScan)"
  }

  private def source: DistCollection[WideRow] =
    DistCollection.ofColumns(Vector(WideInput.ints("n", Array(1, 0))), 1)
