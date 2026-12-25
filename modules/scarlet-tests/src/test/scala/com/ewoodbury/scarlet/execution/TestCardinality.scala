package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*

/** Advisory estimates: exact for known scans, scaled by filters, unknown stays unknown. */
class TestCardinality extends AnyFlatSpec with Matchers:

  private val schema = Schema(Vector(ColumnField("id", ColumnKind.Int32)))

  private def scan(rows: Option[Long]): Rel = Rel.Scan(schema, rows)

  private def filtered(input: Rel, op: CompareOp): Rel =
    Rel.Filter(input, 0, ColumnCompare(op, ColumnLiteral.Int32(1)))

  "a known scan" should "estimate its stored row count" in {
    Cardinality.estimate(scan(Some(42L))) shouldBe 42L
  }

  "an unknown scan" should "stay unknown" in {
    Cardinality.estimate(scan(None)) shouldBe Cardinality.Unknown
  }

  "a filter" should "scale equality one in twenty" in {
    Cardinality.estimate(filtered(scan(Some(200L)), CompareOp.Eq)) shouldBe 10L
  }

  it should "scale a range one in three" in {
    Cardinality.estimate(filtered(scan(Some(300L)), CompareOp.Gt)) shouldBe 100L
  }

  it should "multiply across a conjunction" in {
    Cardinality.estimate(
      filtered(filtered(scan(Some(300L)), CompareOp.Gt), CompareOp.Eq),
    ) shouldBe 5L
  }

  "a limit" should "cap the child estimate" in {
    Cardinality.estimate(Rel.Limit(scan(Some(300L)), 25, 0)) shouldBe 25L
  }

  it should "fall back to the count when the child is unknown" in {
    Cardinality.estimate(Rel.Limit(scan(None), 25, 0)) shouldBe 25L
  }

  "an aggregate" should "keep a tenth of its input" in {
    Cardinality.estimate(Rel.Aggregate(scan(Some(500L)), Vector(0), Vector.empty)) shouldBe 50L
  }

  "a join" should "keep the larger side" in {
    val join = Rel.Join(scan(Some(10L)), scan(Some(30L)), JoinKey(0), JoinKey(0), None, false)
    Cardinality.estimate(join) shouldBe 30L
  }

  "a union" should "add both sides" in {
    Cardinality.estimate(Rel.Union(scan(Some(10L)), scan(Some(30L)))) shouldBe 40L
  }

  it should "saturate instead of overflowing" in {
    val big = scan(Some(Long.MaxValue - 1L))
    Cardinality.estimate(Rel.Union(big, scan(Some(10L)))) shouldBe Long.MaxValue
  }

  "an unknown input" should "stay unknown through a filter" in {
    Cardinality.estimate(filtered(scan(None), CompareOp.Eq)) shouldBe Cardinality.Unknown
  }
