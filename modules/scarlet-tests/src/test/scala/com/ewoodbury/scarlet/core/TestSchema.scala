package com.ewoodbury.scarlet.core

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/**
 * Wide-row schema agreement. Decimal precision and scale are part of the kind. A rename is a
 * different schema. An empty list agrees only with another empty list.
 */
class TestSchema extends AnyFlatSpec with Matchers:

  private val price = ColumnField("v", ColumnKind.Decimal(4, 2))
  private val id = ColumnField("n", ColumnKind.Int32)

  "a schema" should "agree when every ordinal matches" in {
    val fields = Vector(id, price)
    Schema.same(fields, Vector(id, price)) shouldBe true
    Schema.same(Schema(fields), Schema(fields)) shouldBe true
    Schema.same(Schema.empty, Schema.empty) shouldBe true
  }

  it should "reject a decimal scale change" in {
    val other = Vector(ColumnField("v", ColumnKind.Decimal(4, 1)))
    Schema.same(Vector(price), other) shouldBe false
    Schema.sameKind(ColumnKind.Decimal(18, 2), ColumnKind.Decimal(18, 4)) shouldBe false
    an[IllegalArgumentException] should be thrownBy Schema.requireSame(Vector(price), other)
  }

  it should "reject a renamed column and a different width" in {
    Schema.same(Vector(id), Vector(ColumnField("id", ColumnKind.Int32))) shouldBe false
    Schema.same(Vector(id), Vector(id, price)) shouldBe false
    Schema.sameKind(ColumnKind.Int32, ColumnKind.Int64) shouldBe false
  }
