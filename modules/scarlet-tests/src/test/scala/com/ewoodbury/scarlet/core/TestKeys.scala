package com.ewoodbury.scarlet.core

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.internal.{JoinKey, SortKey}

/** Sort and join keys keep the ordinal the kernels already use. */
class TestKeys extends AnyFlatSpec with Matchers:

  "a sort key" should "round-trip the ordinal and the direction" in {
    val keys = SortKey.fromPairs(Vector((0, false), (2, true)))
    SortKey.pairs(keys) shouldBe Vector((0, false), (2, true))
    keys shouldBe Vector(SortKey(0, false), SortKey(2, true))
  }

  "a join key" should "keep its ordinal" in {
    JoinKey(3).ordinal shouldBe 3
  }
