package com.ewoodbury.scarlet.core

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.internal.*

/**
 * The plan-level schema reader for a typed union. Main read a kinded union plan through
 * `WideFields.known`'s child walk, `sameFields(left, right)`. 67 replaced that arm with the
 * kindless node and the typed union lost the walk: `knownRel` sees two `ElemScan` placeholders and
 * reports no schema, so `sortColumn` and `compute` — both read the same lookup — refused a union
 * main accepted. These pins hold main's answer: a typed union of typed distincts over a wide
 * source reports the source's fields, a union of windows over those distincts reports the source's
 * fields plus the window column, and `sortColumn` accepts both.
 */
class TestUnionWideFields extends AnyFlatSpec with Matchers:

  private val fields = Vector(ColumnField("k", ColumnKind.Int32))
  private val windowFields = fields :+ ColumnField("rn", ColumnKind.Int64)

  "a typed union of typed distincts over a wide source" should
    "report the schema WideFields.known reports on main" in {
      val union = typedDistinct.union(typedDistinct)
      // The typed union stores the kindless node over two element placeholders.
      union.plan match
        case Plan.RelOp(Rel.Union(Rel.ElemScan(_), Rel.ElemScan(_)), _, _) => ()
        case other => fail(s"expected a kindless typed union, got $other")
      WideFields.known(union.plan) shouldBe Some(fields)
      // sortColumn reads the same lookup; without the child walk it throws.
      noException should be thrownBy union.sortColumn(0, descending = false)
    }

  it should "report the schema of a union of windows over those distincts" in {
    val union = numbered(typedDistinct).union(numbered(typedDistinct))
    WideFields.known(union.plan) shouldBe Some(windowFields)
    noException should be thrownBy union.sortColumn(0, descending = false)
  }

  /** A wide-row source wrapped as a typed distinct, the shape the review probe uses. */
  private def typedDistinct: Dataset[Row] =
    val source = DatasetPlans.ofColumns(Vector(WideInput.ints("k", Array(1, 2, 3))), 2)
    DatasetPlans(Plan.RelOp[Row](Rel.Distinct(Rel.ElemScan()), Vector(source.plan)))

  private def numbered(rows: Dataset[Row]): Dataset[Row] =
    rows.windowColumns(
      Vector.empty,
      Vector(SortKey(0, false)),
      Vector(WindowCall(WindowFn.RowNumber, "rn")),
    )
