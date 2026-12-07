package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** ClickBench 0-42 and TPC-H 1-22. Each statement runs or names the operator that refused it. */
class TestPublishedWalk extends AnyFlatSpec with Matchers with SqlBatch:

  "published statements" should "walk ClickBench 0 through 42 and TPC-H 1 through 22" in {
    val ids = PublishedWalk.entries.map(_.id)
    val click = (0 to 42).map(index => s"c$index")
    val tpch = (1 to 22).map(index => s"t$index")
    ids shouldBe (click ++ tpch).toVector
    PublishedWalk.entries.forall(entry => entry.note.nonEmpty) shouldBe true
    PublishedWalk.failures() shouldBe List.empty[String]
    val blocked = PublishedWalk.entries.count { entry =>
      entry.attempt match
        case _: PublishedWalk.Attempt.Block => true
        case _ => false
    }
    PublishedWalk.ran + blocked shouldBe 65
  }
