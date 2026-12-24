package com.ewoodbury.scarlet.columnar
import java.nio.file.{Files, Path}

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.execution.JoinDigest
import com.ewoodbury.scarlet.support.Check
import com.ewoodbury.scarlet.support.Check.shouldBeEmpty

/**
 * Int, long, and string outer-column cases. Each expected row, absence bit, and refusal is the one
 * the old decode suites asserted.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Any",
    "org.wartremover.warts.AsInstanceOf",
    "org.wartremover.warts.Null",
    "org.wartremover.warts.Product",
  ),
)
class TestOuterColumnTables extends AnyFlatSpec with Matchers:

  "optional outer decode" should "read a clear bit with no absence mark as Some(null)" in {
    val right = Int32Column.of(Array(0), Validity.pack(1, _ => false), 1)
    val batch = batchOf(present(Array(1)), present(Array(10)), right)
    right.absence.shouldBeEmpty
    right.isValid(0) shouldBe false
    right.isAbsent(0) shouldBe false
    right.values(0) shouldBe 0
    val decoded = BatchCodec.decodeOuter(batch, AbsentSide.Right)
    val row = decoded.headOption.getOrElse(fail("missing row"))
    valueAt(row, 0) shouldBe 10
    assertSomeNull(valueAt(row, 1))
    val digest = JoinDigest.fromOuter(decoded)
    val nullValue = JoinDigest.fromOuter(Seq(bareNullRight(1, 10)))
    val missing = JoinDigest.fromOuter(Seq((1, (10, None: Option[Int]))))
    val zero = JoinDigest.fromOuter(Seq((1, (10, Some(0)))))
    withClue(JoinDigest.difference(digest, nullValue)) {
      JoinDigest.agrees(digest, nullValue) shouldBe true
    }
    JoinDigest.agrees(digest, missing) shouldBe false
    JoinDigest.agrees(digest, zero) shouldBe false
  }

  it should "read an absence bit as None when the payload is zero" in {
    val right = Int32Column.withAbsence(
      Array(0),
      Validity.pack(1, _ => false),
      Validity.pack(1, _ => true),
      1,
    )
    val left = present(Array(10))
    val batch = batchOf(present(Array(1)), left, right)
    right.isAbsent(0) shouldBe true
    right.isValid(0) shouldBe false
    right.values(0) shouldBe 0
    left.isAbsent(0) shouldBe false
    BatchCodec.decodeOuter(batch, AbsentSide.Right) shouldBe Seq((1, (10, None)))
    val thrown = intercept[IllegalArgumentException] {
      right.isAbsent(1)
    }
    thrown.getMessage should include("row 1 outside column length 1")
  }

  it should "read a present zero as Some(0)" in {
    val right = present(Array(0))
    val batch = batchOf(present(Array(1)), present(Array(10)), right)
    right.absence.shouldBeEmpty
    right.isValid(0) shouldBe true
    right.isAbsent(0) shouldBe false
    right.values(0) shouldBe 0
    BatchCodec.decodeOuter(batch, AbsentSide.Right) shouldBe Seq((1, (10, Some(0))))
  }

  it should "keep a clear bit on the present side as null" in {
    val left = Int32Column.of(Array(0), Validity.pack(1, _ => false), 1)
    val batch = batchOf(present(Array(1)), left, present(Array(20)))
    left.absence.shouldBeEmpty
    left.isValid(0) shouldBe false
    left.isAbsent(0) shouldBe false
    val decoded = BatchCodec.decodeOuter(batch, AbsentSide.Right)
    val row = decoded.headOption.getOrElse(fail("missing row"))
    assertBareNull(valueAt(row, 0))
    valueAt(row, 1) shouldBe Some(20)
    val digest = JoinDigest.fromOuter(decoded)
    val nullValue = JoinDigest.fromOuter(Seq(bareNullLeft(1, 20)))
    val missing = JoinDigest.fromOuter(Seq((1, (None: Option[Int], 20))))
    withClue(JoinDigest.difference(digest, nullValue)) {
      JoinDigest.agrees(digest, nullValue) shouldBe true
    }
    JoinDigest.agrees(digest, missing) shouldBe false
  }

  it should "decode an empty batch as no rows" in {
    val column = Int32Column.of(Array.empty[Int], Validity.allValid(0), 0)
    val batch = batchOf(column, column, column)
    batch.length shouldBe 0
    BatchCodec.decodeOuter(batch, AbsentSide.Right) shouldBe Seq.empty
    BatchCodec.decodeOuter(batch, AbsentSide.Left) shouldBe Seq.empty
    BatchCodec.decodeOuter(batch, AbsentSide.Both) shouldBe Seq.empty
  }

  it should "decode a batch where every row is absent as None" in {
    val right = Int32Column.withAbsence(
      Array(0, 0),
      Validity.pack(2, _ => false),
      Validity.pack(2, _ => true),
      2,
    )
    val batch = batchOf(present(Array(1, 2)), present(Array(10, 20)), right)
    right.isAbsent(0) shouldBe true
    right.isAbsent(1) shouldBe true
    BatchCodec.decodeOuter(batch, AbsentSide.Right) shouldBe Seq(
      (1, (10, None)),
      (2, (20, None)),
    )
  }

  it should "read a clear bit beside a set absence bit as Some(null)" in {
    val right = Int32Column.withAbsence(
      Array(0, 0, 0),
      Validity.pack(3, row => row == 2),
      Validity.pack(3, row => row == 1),
      3,
    )
    val batch = batchOf(present(Array(1, 2, 3)), present(Array(10, 20, 30)), right)
    right.absence.isDefined shouldBe true
    right.isValid(0) shouldBe false
    right.isAbsent(0) shouldBe false
    right.isAbsent(1) shouldBe true
    right.isValid(2) shouldBe true
    right.values(2) shouldBe 0
    val decoded = BatchCodec.decodeOuter(batch, AbsentSide.Right)
    val cells = decoded.map(row => valueAt(row, 1))
    cells.length shouldBe 3
    assertSomeNull(cells.headOption.getOrElse(fail("missing null row")))
    Check.shouldBeNone(cells.lift(1).getOrElse(fail("missing absent row")))
    cells.lift(2).getOrElse(fail("missing zero row")) shouldBe Some(0)
  }

  private def batchOf(key: Int32Column, left: Int32Column, right: Int32Column): ColumnBatch =
    new ColumnBatch(
      Vector(LogicalType.Int32, LogicalType.Int32, LogicalType.Int32),
      Vector(key, left, right),
      key.length,
    )

  private def present(values: Array[Int]): Int32Column =
    Int32Column.of(values, Validity.allValid(values.length), values.length)

  /** `productElement` keeps a null inside the value pair. Tuple `==` unboxes it. */
  @SuppressWarnings(
    Array(
      "org.wartremover.warts.Any",
      "org.wartremover.warts.AsInstanceOf",
    ),
  )
  private def valueAt(row: Any, ordinal: Int): Any =
    val values = row.asInstanceOf[Product].productElement(1).asInstanceOf[Product]
    values.productElement(ordinal)

  @SuppressWarnings(Array("org.wartremover.warts.Any", "org.wartremover.warts.Null"))
  private def assertSomeNull(cell: Any): org.scalatest.Assertion = cell match
    case Some(null) => succeed
    case other => fail(s"expected Some(null), got $other")

  @SuppressWarnings(Array("org.wartremover.warts.Any", "org.wartremover.warts.Null"))
  private def assertBareNull(cell: Any): org.scalatest.Assertion = cell match
    case null => succeed
    case Some(_) => fail(s"present side was wrapped: $cell")
    case other => fail(s"expected a null int, got $other")

  /**
   * A right value that is null, not `None`. `Tuple2` keeps the null. A pair literal would unbox it
   * to `0`. [[JoinDigest.fromOuter]] classifies that null as a null value.
   */
  @SuppressWarnings(
    Array(
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Null",
    ),
  )
  private def bareNullRight(key: Int, left: Int): (Int, (Int, Int)) =
    Tuple2(Int.box(key), Tuple2(Int.box(left), null)).asInstanceOf[(Int, (Int, Int))]

  /** A left value that is null, not `None`. Same erasure boundary as [[bareNullRight]]. */
  @SuppressWarnings(
    Array(
      "org.wartremover.warts.AsInstanceOf",
      "org.wartremover.warts.Null",
    ),
  )
  private def bareNullLeft(key: Int, right: Int): (Int, (Int, Int)) =
    Tuple2(Int.box(key), Tuple2(null, Int.box(right))).asInstanceOf[(Int, (Int, Int))]

  "long outer decode" should "read an absence bit as None when the payload is zero" in {
    val right = Int64Column.withAbsence(
      Array(0L),
      Validity.pack(1, _ => false),
      Validity.pack(1, _ => true),
      1,
    )
    val batch = longTriple(longPresent(Array(1L)), longPresent(Array(10L)), right)
    right.isAbsent(0) shouldBe true
    right.isValid(0) shouldBe false
    LongOuterDecode.decode(batch, AbsentSide.Right) shouldBe Seq((1L, (10L, None)))
    val thrown = intercept[IllegalArgumentException] {
      val _ = right.isAbsent(1)
    }
    thrown.getMessage should include("outside column length")
  }

  it should "reject a clear bit that is not an absence mark" in {
    val right = Int64Column.of(Array(0L), Validity.pack(1, _ => false), 1)
    val batch = longTriple(longPresent(Array(1L)), longPresent(Array(10L)), right)
    right.absence.shouldBeEmpty
    val thrown = intercept[IllegalArgumentException] {
      val _ = LongOuterDecode.decode(batch, AbsentSide.Right)
    }
    thrown.getMessage should include("null Int64 at row 0 on an optional outer column")
  }

  it should "keep a clear key bit as null" in {
    val keys = Int64Column.of(Array(0L), Validity.pack(1, _ => false), 1)
    val batch = longTriple(keys, longPresent(Array(10L)), longPresent(Array(20L)))
    val decoded = LongOuterDecode.decode(batch, AbsentSide.Right)
    decoded.length shouldBe 1
    longNullKey(Check.first(decoded)) shouldBe true
  }

  "long absence" should "survive slice, concat, and a spill round trip" in {
    val marked = Int64Column.withAbsence(
      Array(1L, 2L),
      Validity.allValid(2),
      Validity.pack(2, row => row == 0),
      2,
    )
    val batch = new ColumnBatch(Vector(LogicalType.Int64), Vector(marked), 2)
    val pieces = ColumnBatches.slice(batch, 1)
    pieces.length shouldBe 2
    longInt64(Check.at(pieces, 0)).isAbsent(0) shouldBe true
    longInt64(Check.at(pieces, 1)).isAbsent(0) shouldBe false
    val plain = Int64Column.of(Array(3L), Validity.allValid(1), 1)
    val plainBatch = new ColumnBatch(Vector(LogicalType.Int64), Vector(plain), 1)
    val joined = ColumnBatches.concat(Vector(Check.at(pieces, 0), plainBatch))
    longInt64(joined).isAbsent(0) shouldBe true
    longInt64(joined).isAbsent(1) shouldBe false
    longInt64(joined).isValid(0) shouldBe true
    longWithDir { dir =>
      SpillStore.withSpill(dir) { store =>
        val read = store.write(Vector(batch)).read()
        read.length shouldBe 1
        val column = longInt64(Check.first(read))
        column.isAbsent(0) shouldBe true
        column.isAbsent(1) shouldBe false
        column.isValid(0) shouldBe true
        column.isValid(1) shouldBe true
        column.values(0) shouldBe 1L
        column.values(1) shouldBe 2L
        val plainRead = store.write(Vector(plainBatch)).read()
        longInt64(Check.first(plainRead)).absence.shouldBeEmpty
      }
    }
    SpillLayout.Version shouldBe 6
  }

  it should "write a zero absence bitmap for a plain batch in a tag 4 file" in {
    val absent = Int64Column.withAbsence(
      Array(0L),
      Validity.pack(1, _ => false),
      Validity.pack(1, _ => true),
      1,
    )
    val plain = longPresent(Array(2L))
    val absentBatch = new ColumnBatch(Vector(LogicalType.Int64), Vector(absent), 1)
    val plainBatch = new ColumnBatch(Vector(LogicalType.Int64), Vector(plain), 1)
    longWithDir { dir =>
      SpillStore.withSpill(dir) { store =>
        val read = store.write(Vector(absentBatch, plainBatch)).read()
        read.length shouldBe 2
        longInt64(Check.first(read)).isAbsent(0) shouldBe true
        longInt64(Check.first(read)).isValid(0) shouldBe false
        longInt64(Check.at(read, 1)).absence.shouldBeEmpty
        longInt64(Check.at(read, 1)).values(0) shouldBe 2L
      }
    }
  }

  it should "refuse to stream an absent Int64 column" in {
    val absent = Int64Column.withAbsence(
      Array(0L),
      Validity.pack(1, _ => false),
      Validity.pack(1, _ => true),
      1,
    )
    val batch = new ColumnBatch(Vector(LogicalType.Int64), Vector(absent), 1)
    longWithDir { dir =>
      val thrown = intercept[IllegalArgumentException] {
        SpillStore.withSpill(dir) { store =>
          val _ = store.writeStreaming(Vector(LogicalType.Int64)) { writer =>
            writer.write(batch)
          }
        }
      }
      thrown.getMessage should include("an absent long column cannot be spilled through a stream")
    }
  }

  it should "refuse to spill an absent Int32 column" in {
    val column = Int32Column.withAbsence(
      Array(0),
      Validity.allValid(1),
      Validity.pack(1, _ => true),
      1,
    )
    val batch = new ColumnBatch(Vector(LogicalType.Int32), Vector(column), 1)
    longWithDir { dir =>
      val thrown = intercept[IllegalArgumentException] {
        SpillStore.withSpill(dir) { store =>
          val _ = store.write(Vector(batch))
        }
      }
      thrown.getMessage should include("an absent column cannot be spilled")
    }
  }

  private def longPresent(values: Array[Long]): Int64Column =
    Int64Column.of(values, Validity.allValid(values.length), values.length)

  private def longTriple(key: Int64Column, left: Int64Column, right: Int64Column): ColumnBatch =
    new ColumnBatch(
      Vector(LogicalType.Int64, LogicalType.Int64, LogicalType.Int64),
      Vector(key, left, right),
      key.length,
    )

  private def longInt64(batch: ColumnBatch): Int64Column =
    batch.columns.headOption match
      case Some(column: Int64Column) => column
      case other => fail(s"expected Int64, got $other")

  @SuppressWarnings(Array("org.wartremover.warts.Any", "org.wartremover.warts.Null"))
  private def longNullKey(row: Any): Boolean =
    row match
      case (null, _) => true
      case _ => false

  private def longWithDir(body: Path => Unit): Unit =
    val dir = Files.createTempDirectory("scarlet-long-outer")
    try body(dir)
    finally
      SpillStore.listForTest(dir).foreach(path => Files.deleteIfExists(path))
      val _ = Files.deleteIfExists(dir)

  "string outer decode" should "read an absence bit as None when the payload is zero" in {
    val right = Int32Column.withAbsence(
      Array(0),
      Validity.pack(1, _ => false),
      Validity.pack(1, _ => true),
      1,
    )
    val batch = stringTriple(stringPresentKey(Array("a")), stringPresent(Array(10)), right)
    right.isAbsent(0) shouldBe true
    right.isValid(0) shouldBe false
    right.values(0) shouldBe 0
    StringOuterDecode.decode(batch, AbsentSide.Right) shouldBe Seq(("a", (10, None)))
    val thrown = intercept[IllegalArgumentException] {
      val _ = right.isAbsent(1)
    }
    thrown.getMessage should include("outside column length")
  }

  it should "reject a clear bit that is not an absence mark" in {
    val right = Int32Column.of(Array(0), Validity.pack(1, _ => false), 1)
    val batch = stringTriple(stringPresentKey(Array("a")), stringPresent(Array(10)), right)
    right.absence.shouldBeEmpty
    val thrown = intercept[IllegalArgumentException] {
      val _ = StringOuterDecode.decode(batch, AbsentSide.Right)
    }
    thrown.getMessage should include("null Int32 at row 0 on an optional outer column")
  }

  it should "keep a clear key bit as null when code 0 is a real string" in {
    val keys = DictUtf8Column.of(
      Array("a"),
      Array(0),
      Validity.pack(1, _ => false),
      1,
    )
    val batch = stringTriple(keys, stringPresent(Array(10)), stringPresent(Array(20)))
    val decoded = StringOuterDecode.decode(batch, AbsentSide.Right)
    decoded shouldBe Seq((null, (10, Some(20))))
  }

  it should "delegate an int triple and refuse a long triple" in {
    val ints = new ColumnBatch(
      Vector(LogicalType.Int32, LogicalType.Int32, LogicalType.Int32),
      Vector(stringPresent(Array(1)), stringPresent(Array(10)), stringPresent(Array(20))),
      1,
    )
    StringOuterDecode.decode(ints, AbsentSide.Right) shouldBe BatchCodec.decodeOuter(
      ints,
      AbsentSide.Right,
    )
    val longs = new ColumnBatch(
      Vector(LogicalType.Int64, LogicalType.Int64, LogicalType.Int64),
      Vector(
        Int64Column.of(Array(1L), Validity.allValid(1), 1),
        Int64Column.of(Array(10L), Validity.allValid(1), 1),
        Int64Column.of(Array(20L), Validity.allValid(1), 1),
      ),
      1,
    )
    val thrown = intercept[IllegalArgumentException] {
      val _ = StringOuterDecode.decode(longs, AbsentSide.Right)
    }
    thrown.getMessage should include(longs.schema.toString)
    (Check.same(thrown.getMessage, "outer join output is not three Int32 columns")) shouldBe false
  }

  "string outer concat" should "keep a missing partner and a null key" in {
    val absentRight = Int32Column.withAbsence(
      Array(0),
      Validity.pack(1, _ => false),
      Validity.pack(1, _ => true),
      1,
    )
    val first = stringTriple(stringPresentKey(Array("b")), stringPresent(Array(1)), absentRight)
    val nullKey = DictUtf8Column.of(
      Array("a"),
      Array(0),
      Validity.pack(1, _ => false),
      1,
    )
    val second = stringTriple(nullKey, stringPresent(Array(2)), stringPresent(Array(3)))
    val joined = ColumnBatches.concat(Vector(first, second))
    StringOuterDecode.decode(joined, AbsentSide.Right) should contain theSameElementsAs Seq(
      ("b", (1, None)),
      (null, (2, Some(3))),
    )
  }

  private def stringTriple(
      key: DictUtf8Column,
      left: Int32Column,
      right: Int32Column,
  ): ColumnBatch =
    new ColumnBatch(
      Vector(LogicalType.Utf8Dict, LogicalType.Int32, LogicalType.Int32),
      Vector(key, left, right),
      key.length,
    )

  private def stringPresentKey(words: Array[String]): DictUtf8Column =
    DictUtf8Column.of(
      words,
      Array.tabulate(words.length)(identity),
      Validity.allValid(words.length),
      words.length,
    )

  private def stringPresent(values: Array[Int]): Int32Column =
    Int32Column.of(values, Validity.allValid(values.length), values.length)

object TestOuterDecode:

  /**
   * `(key, left, right)`. Keys are present. A side whose flags are all true stores no absence
   * bitmap. A clear flag sets that row's absence bit and leaves the validity bit clear.
   */
  def outerBatch(
      keys: Array[Int],
      left: Array[Int],
      right: Array[Int],
      leftPresent: Array[Boolean],
      rightPresent: Array[Boolean],
  ): ColumnBatch =
    val width = keys.length
    new ColumnBatch(
      Vector(LogicalType.Int32, LogicalType.Int32, LogicalType.Int32),
      Vector(
        Int32Column.of(keys, Validity.allValid(width), width),
        valueColumn(left, leftPresent),
        valueColumn(right, rightPresent),
      ),
      width,
    )

  private def valueColumn(values: Array[Int], presentFlags: Array[Boolean]): Int32Column =
    val width = values.length
    val validity = Validity.pack(width, row => presentFlags(row))
    if (presentFlags.forall(bit => bit)) then Int32Column.of(values, validity, width)
    else
      Int32Column.withAbsence(
        values,
        validity,
        Validity.pack(width, row => !presentFlags(row)),
        width,
      )
