package com.ewoodbury.scarlet.core

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.internal.*

/** Which groups over an inner join [[Optimize]] splits into one group per side. */
class TestJoinedGroup extends AnyFlatSpec with Matchers:

  private val left = Rel.Scan(
    Schema(Vector(ColumnField("k", ColumnKind.Int32), ColumnField("v", ColumnKind.Int32))),
  )
  private val right = Rel.Scan(
    Schema(Vector(ColumnField("k", ColumnKind.Int32), ColumnField("w", ColumnKind.Float64))),
  )
  private def join(outer: Boolean) =
    Rel.Join(left, right, JoinKey(0), JoinKey(0), None, outer)

  private def split(rel: Rel): Boolean = Optimize.simplify(rel) match
    case Rel.Project(
          Rel.Join(_: Rel.Aggregate, _: Rel.Aggregate, _, _, _, false, JoinPlace.Wide, _),
          _,
          None,
        ) =>
      true
    case _ => false

  "a group on the join key" should "group each side, then join, with the same fields" in {
    val group = Rel.Aggregate(
      join(false),
      Vector(0),
      Vector(Measure.Sum(1), Measure.Min(1), Measure.Present(2)),
    )
    split(group) shouldBe true
    WideFields.knownRel(Optimize.simplify(group)) shouldBe WideFields.knownRel(group)
  }

  it should "keep an outer join, a distinct, a float sum or min, and another key" in {
    split(Rel.Aggregate(join(true), Vector(0), Vector(Measure.Sum(1)))) shouldBe false
    split(Rel.Aggregate(join(false), Vector(0), Vector(Measure.Distinct(1)))) shouldBe false
    split(Rel.Aggregate(join(false), Vector(0), Vector(Measure.Sum(2)))) shouldBe false
    split(Rel.Aggregate(join(false), Vector(0), Vector(Measure.Min(2)))) shouldBe false
    split(Rel.Aggregate(join(false), Vector(1), Vector(Measure.Sum(1)))) shouldBe false
  }
