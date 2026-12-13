package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** The ClickBench hits schema lists its columns in file order. */
class TestHitsLoad extends AnyFlatSpec with Matchers:

  "hits" should "name 105 columns in file order" in {
    val fields = HitsLoad.fields
    fields.size shouldBe 105
    fields.map(_.name).distinct.size shouldBe 105
    kind("WatchID") shouldBe LoadKind.Int64
    kind("EventTime") shouldBe LoadKind.Epoch
    kind("EventDate") shouldBe LoadKind.Day
    kind("Title") shouldBe LoadKind.Utf8
    kind("ClientIP") shouldBe LoadKind.Int64
    kind("URLHash") shouldBe LoadKind.Int64
    fields.lift(0).map(_.name) shouldBe Some("WatchID")
    fields.lift(104).map(_.name) shouldBe Some("CLID")
  }

  private def kind(name: String): LoadKind =
    HitsLoad.fields.lift(index(name)).map(_.kind).getOrElse(fail(name))

  private def index(name: String): Int =
    val found = HitsLoad.fields.indexWhere(field => same(field.name, name))
    if found < 0 then fail(name) else found

  private def same(left: String, right: String): Boolean =
    left.compareTo(right) == 0
