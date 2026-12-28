package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput

class TestColumnSliceInputs_701 extends AnyFlatSpec with Matchers:

  private def batch(columns: Vector[Column], schema: Vector[LogicalType]): ColumnBatch =
    new ColumnBatch(schema, columns, columns.headOption.map(_.length).getOrElse(0))

  private def cells(inputs: Vector[WideInput]): Vector[Vector[Cell]] =
    inputs.map(input =>
      (0 until input.toColumn.length).map(row => input.toColumn.cell(row)).toVector,
    )

  private val intsField = ColumnField("n", ColumnKind.Int32)

  "single batch" should "gather values and nulls" in {
    val column = Int32Column.of(Array(1, 0, 3), Validity.pack(3, row => row != 1), 3)
    ColumnSliceInputs
      .inputs(Seq(batch(Vector(column), Vector(LogicalType.Int32))), Vector(intsField))
      .map(cells) shouldBe Some(Vector(Vector(Cell.Int32(1), Cell.Null, Cell.Int32(3))))
  }

  "several batches" should "concatenate in order with nulls across the join" in {
    val first = Int32Column.of(Array(1, 0), Validity.pack(2, row => row == 0), 2)
    val second = Int32Column.of(Array(3, 4), Validity.allValid(2), 2)
    ColumnSliceInputs
      .inputs(
        Seq(
          batch(Vector(first), Vector(LogicalType.Int32)),
          batch(Vector(second), Vector(LogicalType.Int32)),
        ),
        Vector(intsField),
      )
      .map(cells) shouldBe Some(
      Vector(Vector(Cell.Int32(1), Cell.Null, Cell.Int32(3), Cell.Int32(4))),
    )
  }

  "empty input" should "gather an empty column" in {
    val column = Int32Column.of(Array.empty[Int], Validity.allValid(0), 0)
    ColumnSliceInputs
      .inputs(Seq(batch(Vector(column), Vector(LogicalType.Int32))), Vector(intsField))
      .map(cells) shouldBe Some(Vector(Vector.empty[Cell]))
  }

  "fully present columns" should "gather without a null" in {
    val first = Int64Column.of(Array(10L, 20L), Validity.allValid(2), 2)
    val second = Int64Column.of(Array(30L), Validity.allValid(1), 1)
    val field = ColumnField("j", ColumnKind.Int64)
    ColumnSliceInputs
      .inputs(
        Seq(
          batch(Vector(first), Vector(LogicalType.Int64)),
          batch(Vector(second), Vector(LogicalType.Int64)),
        ),
        Vector(field),
      )
      .map(cells) shouldBe Some(Vector(Vector(Cell.Int64(10), Cell.Int64(20), Cell.Int64(30))))
  }

  "dictionary strings" should "decode codes and keep nulls" in {
    val column = DictUtf8Column.of(
      Array("a", "b"),
      Array(0, 1, 0),
      Validity.pack(3, row => row != 1),
      3,
    )
    val field = ColumnField("s", ColumnKind.Utf8)
    ColumnSliceInputs
      .inputs(Seq(batch(Vector(column), Vector(LogicalType.Utf8Dict))), Vector(field))
      .map(cells) shouldBe Some(Vector(Vector(Cell.Utf8("a"), Cell.Null, Cell.Utf8("a"))))
  }

  "binary and uuid columns" should "gather across batches" in {
    val firstBinary = BinaryColumn.of(
      Array(0, 2, 2),
      Array[Byte](1, 2),
      Validity.pack(2, row => row == 0),
      2,
    )
    val secondBinary = BinaryColumn.of(Array(0, 1), Array[Byte](3), Validity.allValid(1), 1)
    val binaryField = ColumnField("b", ColumnKind.Binary)
    ColumnSliceInputs
      .inputs(
        Seq(
          batch(Vector(firstBinary), Vector(LogicalType.Binary)),
          batch(Vector(secondBinary), Vector(LogicalType.Binary)),
        ),
        Vector(binaryField),
      )
      .map(cells) shouldBe Some(
      Vector(
        Vector(
          Cell.Binary(BinaryBytes(Array(1, 2))),
          Cell.Null,
          Cell.Binary(BinaryBytes(Array(3))),
        ),
      ),
    )
    val uuid = UuidColumn.of(Array(1L, 2L), Array(10L, 20L), Validity.allValid(2), 2)
    val uuidField = ColumnField("u", ColumnKind.Uuid)
    ColumnSliceInputs
      .inputs(Seq(batch(Vector(uuid), Vector(LogicalType.Uuid))), Vector(uuidField))
      .map(cells) shouldBe Some(
      Vector(
        Vector(Cell.Uuid(1L, 10L), Cell.Uuid(2L, 20L)),
      ),
    )
  }

  "decimal columns" should "accept an Int64 column and a matching DecimalColumn" in {
    val ints = Int64Column.of(Array(150L, 0L), Validity.pack(2, row => row == 0), 2)
    val field = ColumnField("d", ColumnKind.Decimal(10, 2))
    ColumnSliceInputs
      .inputs(Seq(batch(Vector(ints), Vector(LogicalType.Int64))), Vector(field))
      .map(cells) shouldBe Some(Vector(Vector(Cell.Decimal(10, 2, 150L), Cell.Null)))
    val decimals = DecimalColumn.of(10, 2, Array(250L), Validity.allValid(1), 1)
    ColumnSliceInputs
      .inputs(Seq(batch(Vector(decimals), Vector(LogicalType.Decimal(10, 2)))), Vector(field))
      .map(cells) shouldBe Some(Vector(Vector(Cell.Decimal(10, 2, 250L))))
    val wrongScale = DecimalColumn.of(10, 3, Array(250L), Validity.allValid(1), 1)
    ColumnSliceInputs
      .inputs(Seq(batch(Vector(wrongScale), Vector(LogicalType.Decimal(10, 3)))), Vector(field))
      .map(cells) shouldBe (None: Option[Vector[Vector[Cell]]])
  }

  "width and kind mismatches" should "decline" in {
    val column = Int32Column.of(Array(1), Validity.allValid(1), 1)
    ColumnSliceInputs
      .inputs(
        Seq(batch(Vector(column), Vector(LogicalType.Int32))),
        Vector(intsField, ColumnField("m", ColumnKind.Int32)),
      ) shouldBe (None: Option[Vector[WideInput]])
    ColumnSliceInputs
      .inputs(
        Seq(batch(Vector(column), Vector(LogicalType.Int32))),
        Vector(ColumnField("n", ColumnKind.Int64)),
      ) shouldBe (None: Option[Vector[WideInput]])
  }

end TestColumnSliceInputs_701
