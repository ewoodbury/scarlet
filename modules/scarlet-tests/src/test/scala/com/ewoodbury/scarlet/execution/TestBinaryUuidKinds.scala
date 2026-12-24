package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.EngineConfig

/**
 * BINARY and UUID at the wide and columnar layers: content equality for [[BinaryBytes]], strict
 * canonical uuid text, round-trip with nulls and empty byte arrays, equality and list membership
 * filters, identity-only casts, count-only aggregates, and binary and uuid as sort, distinct,
 * group, and join keys. Ordered compares and sums stay refused by name.
 */
class TestBinaryUuidKinds extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    EngineConfig.set(EngineConfig.get.copy(columnarExecution = true, spillEnabled = false))

  private val alpha = BinaryBytes(Array[Byte](1, 2, 3))
  private val beta = BinaryBytes(Array[Byte](1, 2, 4))
  private val emptyBytes = BinaryBytes.empty
  private val u1 = UuidRule.parse("00000000-0000-0000-0000-000000000001")
  private val u2 = UuidRule.parse("123e4567-e89b-12d3-a456-426614174000")

  "binary bytes" should "compare and hash by content and copy both ways" in {
    val source = Array[Byte](1, 2, 3)
    val value = BinaryBytes(source)
    source(0) = 9
    value.toArray.toSeq shouldBe Seq[Byte](1, 2, 3)
    val copy = value.toArray
    copy(1) = 8
    value.toArray.toSeq shouldBe Seq[Byte](1, 2, 3)
    value shouldBe BinaryBytes(Array[Byte](1, 2, 3))
    value.hashCode shouldBe BinaryBytes(Array[Byte](1, 2, 3)).hashCode
    value should not be beta
    value.length shouldBe 3
    value.toString shouldBe "AQID"
    emptyBytes.length shouldBe 0
    emptyBytes.toString shouldBe ""
  }

  "uuid text" should "accept upper case, format lower case, and refuse malformed text" in {
    UuidRule.parse("123E4567-E89B-12D3-A456-426614174000") shouldBe u2
    UuidRule.format(u2._1, u2._2) shouldBe "123e4567-e89b-12d3-a456-426614174000"
    UuidRule.parse("ffffffff-ffff-ffff-ffff-ffffffffffff") shouldBe (-1L, -1L)
    UuidRule.parse(UuidRule.format(u1._1, u1._2)) shouldBe u1
    val shapes = Vector(
      "",
      "not-a-uuid",
      "123e4567e89b12d3a456426614174000",
      "123e4567-e89b-12d3-a456-42661417400",
      "123e4567-e89b-12d3-a456-4266141740000",
      "123e4567-e89b-12d3-a456_426614174000",
    )
    shapes.foreach { bad =>
      val thrown = the[IllegalArgumentException] thrownBy UuidRule.parse(bad)
      thrown.getMessage should include("not a canonical UUID text")
    }
    val digit = the[IllegalArgumentException] thrownBy
      UuidRule.parse("123e4567-e89b-12d3-a456-42661417400g")
    digit.getMessage should include("not a hex digit")
    val trailing = the[IllegalArgumentException] thrownBy
      UuidRule.parse("123e4567-e89b-12d3-a456-42661417400-")
    trailing.getMessage should include("not a hex digit")
  }

  "wide columns" should "round-trip bytes, uuids, nulls, and the empty array" in {
    val present = Array(true, true, false)
    val table = DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableBinaries("b", Array(alpha, emptyBytes, emptyBytes), present),
        WideInput.nullableUuids(
          "u",
          Array(u1._1, u2._1, 0L),
          Array(u1._2, u2._2, 0L),
          present,
        ),
        WideInput.ints("id", Array(1, 2, 3)),
      ),
      1,
    )
    both(table) shouldBe Vector(
      Vector(Cell.Binary(alpha), Cell.Uuid(u1._1, u1._2), Cell.Int32(1)),
      Vector(Cell.Binary(emptyBytes), Cell.Uuid(u2._1, u2._2), Cell.Int32(2)),
      Vector(Cell.Null, Cell.Null, Cell.Int32(3)),
    )
    val batches = table.collectColumns()
    batches.map(_.fields.map(_.kind)) shouldBe
      Vector(Vector(ColumnKind.Binary, ColumnKind.Uuid, ColumnKind.Int32))
    val batch = batches.headOption.getOrElse(fail("expected one batch"))
    batch.binaries(0).toVector shouldBe Vector(alpha, emptyBytes, emptyBytes)
    batch.uuidMsbs(1).toVector shouldBe Vector(u1._1, u2._1, 0L)
    batch.uuidLsbs(1).toVector shouldBe Vector(u1._2, u2._2, 0L)
    batch.presence(0).toVector shouldBe present.toVector
    batch.presence(1).toVector shouldBe present.toVector
  }

  it should "copy the caller's arrays at build" in {
    val values = Array(alpha, beta)
    val msbs = Array(1L, 2L)
    val lssbs = Array(3L, 4L)
    val table = DatasetPlans.ofColumns(
      Vector(WideInput.binaries("b", values), WideInput.uuids("u", msbs, lssbs)),
      1,
    )
    values(0) = emptyBytes
    msbs(0) = 99L
    lssbs(1) = 99L
    both(table) shouldBe Vector(
      Vector(Cell.Binary(alpha), Cell.Uuid(1L, 3L)),
      Vector(Cell.Binary(beta), Cell.Uuid(2L, 4L)),
    )
  }

  it should "refuse mismatched arrays" in {
    val binaryLength = the[IllegalArgumentException] thrownBy {
      val _ = WideInput.nullableBinaries("b", Array(alpha, beta), Array(true))
    }
    binaryLength.getMessage should include("column b presence length")
    val uuidLength = the[IllegalArgumentException] thrownBy {
      val _ = WideInput.nullableUuids("u", Array(1L, 2L), Array(3L), Array(true, true))
    }
    uuidLength.getMessage should include("lengths differ")
    val uuidPresence = the[IllegalArgumentException] thrownBy {
      val _ = WideInput.nullableUuids("u", Array(1L), Array(2L), Array(true, false))
    }
    uuidPresence.getMessage should include("column u presence length")
  }

  "a binary filter" should "keep equality, inequality, and list membership and drop nulls" in {
    val table = DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableBinaries(
          "b",
          Array(alpha, beta, emptyBytes, alpha),
          Array(true, true, true, false),
        ),
        WideInput.ints("id", Array(1, 2, 3, 4)),
      ),
      1,
    )
    both(
      table.filterColumn(0, ColumnCompare(CompareOp.Eq, ColumnLiteral.Binary(alpha))),
    ) shouldBe List(Vector(Cell.Binary(alpha), Cell.Int32(1)))
    both(
      table.filterColumn(0, ColumnCompare(CompareOp.Ne, ColumnLiteral.Binary(alpha))),
    ) shouldBe List(
      Vector(Cell.Binary(beta), Cell.Int32(2)),
      Vector(Cell.Binary(emptyBytes), Cell.Int32(3)),
    )
    both(
      table.filterColumn(0, ColumnCompare(CompareOp.Eq, ColumnLiteral.Binary(emptyBytes))),
    ) shouldBe List(Vector(Cell.Binary(emptyBytes), Cell.Int32(3)))
    both(
      table.filterColumn(
        0,
        ColumnCompare(CompareOp.Eq, ColumnLiteral.Binaries(Vector(emptyBytes, beta))),
      ),
    ) shouldBe List(
      Vector(Cell.Binary(beta), Cell.Int32(2)),
      Vector(Cell.Binary(emptyBytes), Cell.Int32(3)),
    )
  }

  "a uuid filter" should "keep equality, inequality, and list membership and drop nulls" in {
    val table = DatasetPlans.ofColumns(
      Vector(
        WideInput.nullableUuids(
          "u",
          Array(u1._1, u2._1, 0L, u1._1),
          Array(u1._2, u2._2, 0L, u1._2),
          Array(true, true, true, false),
        ),
        WideInput.ints("id", Array(1, 2, 3, 4)),
      ),
      1,
    )
    both(
      table.filterColumn(0, ColumnCompare(CompareOp.Eq, ColumnLiteral.Uuid(u2._1, u2._2))),
    ) shouldBe List(Vector(Cell.Uuid(u2._1, u2._2), Cell.Int32(2)))
    both(
      table.filterColumn(0, ColumnCompare(CompareOp.Ne, ColumnLiteral.Uuid(u2._1, u2._2))),
    ) shouldBe List(
      Vector(Cell.Uuid(u1._1, u1._2), Cell.Int32(1)),
      Vector(Cell.Uuid(0L, 0L), Cell.Int32(3)),
    )
    both(
      table.filterColumn(
        0,
        ColumnCompare(
          CompareOp.Eq,
          ColumnLiteral.Uuids(Vector(0L, u2._1), Vector(0L, u2._2)),
        ),
      ),
    ) shouldBe List(
      Vector(Cell.Uuid(u2._1, u2._2), Cell.Int32(2)),
      Vector(Cell.Uuid(0L, 0L), Cell.Int32(3)),
    )
  }

  "ordering compares" should "refuse binary and uuid by name" in {
    ColumnCompare(CompareOp.Eq, ColumnLiteral.Binary(alpha)).allows(ColumnKind.Binary) shouldBe
      true
    ColumnCompare(CompareOp.Ne, ColumnLiteral.Binary(alpha)).allows(ColumnKind.Binary) shouldBe
      true
    ColumnCompare(CompareOp.Gt, ColumnLiteral.Binary(alpha)).allows(ColumnKind.Binary) shouldBe
      false
    ColumnCompare(CompareOp.Like, ColumnLiteral.Binary(alpha)).allows(ColumnKind.Binary) shouldBe
      false
    ColumnCompare(CompareOp.Eq, ColumnLiteral.Uuid(u1._1, u1._2)).allows(ColumnKind.Uuid) shouldBe
      true
    ColumnCompare(CompareOp.Gt, ColumnLiteral.Uuid(u1._1, u1._2)).allows(ColumnKind.Uuid) shouldBe
      false
    ColumnCompare(CompareOp.Eq, ColumnLiteral.Binaries(Vector(alpha)))
      .allows(ColumnKind.Binary) shouldBe true
    ColumnCompare(CompareOp.Ne, ColumnLiteral.Binaries(Vector(alpha)))
      .allows(ColumnKind.Binary) shouldBe false
    ColumnCompare(CompareOp.Eq, ColumnLiteral.Uuids(Vector(u1._1), Vector(u1._2)))
      .allows(ColumnKind.Uuid) shouldBe true
    val wrong = the[IllegalArgumentException] thrownBy {
      val _ = ColumnCompare(CompareOp.Gt, ColumnLiteral.Uuid(u1._1, u1._2))
        .keep(Cell.Uuid(u1._1, u1._2))
    }
    wrong.getMessage should include("does not apply")
    wrong.getMessage should include("Uuid")
    val wrongBinary = the[IllegalArgumentException] thrownBy {
      val _ = ColumnCompare(CompareOp.Like, ColumnLiteral.Binary(alpha)).keep(Cell.Binary(alpha))
    }
    wrongBinary.getMessage should include("Binary")
  }

  "casts" should "keep binary and uuid identity and refuse cross-kind casts" in {
    val fields = Vector(
      ColumnField("b", ColumnKind.Binary),
      ColumnField("u", ColumnKind.Uuid),
      ColumnField("s", ColumnKind.Utf8),
    )
    ColumnExpr.checked(ColumnExpr.Cast(0, ColumnKind.Binary), fields, "b2") shouldBe
      ColumnKind.Binary
    ColumnExpr.checked(ColumnExpr.Cast(1, ColumnKind.Uuid), fields, "u2") shouldBe ColumnKind.Uuid
    val textToBinary = the[IllegalArgumentException] thrownBy {
      val _ = ColumnExpr.checked(ColumnExpr.Cast(2, ColumnKind.Binary), fields, "x")
    }
    textToBinary.getMessage should include("does not apply")
    val textToUuid = the[IllegalArgumentException] thrownBy {
      val _ = ColumnExpr.checked(ColumnExpr.Cast(2, ColumnKind.Uuid), fields, "x")
    }
    textToUuid.getMessage should include("does not apply")
    val binaryText = the[IllegalArgumentException] thrownBy {
      val _ = ColumnExpr.checked(ColumnExpr.Cast(0, ColumnKind.Utf8), fields, "x")
    }
    binaryText.getMessage should include("does not apply")
  }

  "sorts, distinct, group keys, and join keys" should "use binary and uuid by value" in {
    val table = DatasetPlans.ofColumns(
      Vector(
        WideInput.binaries("b", Array(alpha, beta)),
        WideInput.uuids("u", Array(u1._1, u2._1), Array(u1._2, u2._2)),
        WideInput.ints("n", Array(1, 2)),
      ),
      1,
    )
    val row0 = Vector(Cell.Binary(alpha), Cell.Uuid(u1._1, u1._2), Cell.Int32(1))
    val row1 = Vector(Cell.Binary(beta), Cell.Uuid(u2._1, u2._2), Cell.Int32(2))
    both(table.sortColumn(0, descending = false)) shouldBe List(row0, row1)
    both(table.sortColumn(0, descending = true)) shouldBe List(row1, row0)
    both(table.sortColumn(1, descending = false)) shouldBe List(row0, row1)
    both(table.sortColumn(1, descending = true)) shouldBe List(row1, row0)
    table.countDistinctColumn(0) shouldBe 2L
    table.countDistinctColumn(1) shouldBe 2L
    both(table.groupColumns(Vector(0), Vector(Measure.Sum(2)))).toSet shouldBe Set(
      Vector(Cell.Binary(alpha), Cell.Int64(1L), Cell.Int64(1L)),
      Vector(Cell.Binary(beta), Cell.Int64(1L), Cell.Int64(2L)),
    )
    both(table.groupColumns(Vector(1), Vector(Measure.Sum(2)))).toSet shouldBe Set(
      Vector(Cell.Uuid(u1._1, u1._2), Cell.Int64(1L), Cell.Int64(1L)),
      Vector(Cell.Uuid(u2._1, u2._2), Cell.Int64(1L), Cell.Int64(2L)),
    )
    val summedBinary = the[IllegalArgumentException] thrownBy {
      val _ = table.groupColumns(Vector(2), Vector(Measure.Sum(0)))
    }
    summedBinary.getMessage should include("Binary")
    both(table.joinColumns(table, 0, 0)).toSet shouldBe Set(
      Vector(
        Cell.Binary(alpha),
        Cell.Uuid(u1._1, u1._2),
        Cell.Int32(1),
        Cell.Uuid(u1._1, u1._2),
        Cell.Int32(1),
      ),
      Vector(
        Cell.Binary(beta),
        Cell.Uuid(u2._1, u2._2),
        Cell.Int32(2),
        Cell.Uuid(u2._1, u2._2),
        Cell.Int32(2),
      ),
    )
    both(table.joinColumns(table, 1, 1)).toSet shouldBe Set(
      Vector(
        Cell.Binary(alpha),
        Cell.Uuid(u1._1, u1._2),
        Cell.Int32(1),
        Cell.Binary(alpha),
        Cell.Int32(1),
      ),
      Vector(
        Cell.Binary(beta),
        Cell.Uuid(u2._1, u2._2),
        Cell.Int32(2),
        Cell.Binary(beta),
        Cell.Int32(2),
      ),
    )
  }

  "count of binary and uuid" should "count only present values" in {
    val table = DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("k", Array(1, 1, 2, 2)),
        WideInput.nullableBinaries(
          "b",
          Array(alpha, emptyBytes, emptyBytes, emptyBytes),
          Array(true, true, false, false),
        ),
        WideInput.nullableUuids(
          "u",
          Array(u1._1, 0L, 0L, u2._1),
          Array(u1._2, 0L, 0L, u2._2),
          Array(true, false, false, true),
        ),
      ),
      1,
    )
    val classic = table.groupColumns(0, 1)
    both(classic).toSet shouldBe Set(
      Vector(Cell.Int32(1), Cell.Int64(2L)),
      Vector(Cell.Int32(2), Cell.Int64(2L)),
    )
    val listed = table.groupColumns(Vector(0), Vector(Measure.Present(1), Measure.Present(2)))
    both(listed).toSet shouldBe Set(
      Vector(Cell.Int32(1), Cell.Int64(2L), Cell.Int64(2L), Cell.Int64(1L)),
      Vector(Cell.Int32(2), Cell.Int64(2L), Cell.Int64(0L), Cell.Int64(1L)),
    )
  }

  private def both(table: Dataset[Row]): List[Vector[Cell]] =
    val previous = EngineConfig.get
    try
      EngineConfig.set(previous.copy(columnarExecution = true))
      val columnar = table.collect().map(_.cells).toList
      EngineConfig.set(previous.copy(columnarExecution = false))
      val row = table.collect().map(_.cells).toList
      row shouldBe columnar
      columnar
    finally EngineConfig.set(previous)

end TestBinaryUuidKinds
