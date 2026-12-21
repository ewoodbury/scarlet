package com.ewoodbury.scarlet.columnar

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind, Measure}

/**
 * Dictionary-code grouping, distinct, and string hash join. Two batches may use different codes
 * for one string, and one code for different strings. A dictionary entry no row uses is not a
 * group or a join match. Null keys stay out. `""`, `"é"`, and `"e\u0301"` stay themselves.
 */
final class TestDictEncodedStringExec extends AnyFlatSpec with Matchers:

  private val accent = "é"
  private val decomposed = "e\u0301"

  private val textFields = Vector(
    ColumnField("k", ColumnKind.Utf8),
    ColumnField("n", ColumnKind.Int32),
    ColumnField("s", ColumnKind.Utf8),
  )
  private val textMeasures =
    Vector(Measure.Sum(1), Measure.Min(2), Measure.Max(2), Measure.Present(2))

  "dictionary codes" should "group strings across batches without unused dictionary entries" in {
    val first = batch(
      Vector(
        utf8(Array("b", "a", "unused"), Array(0, 1, 0, 1)),
        ints(Array(1, 10, 2, 20)),
        utf8(Array("m", "b", "unused-m"), Array(0, 1, 0, 1)),
      ),
    )
    val second = batch(
      Vector(
        utf8Some(Array("a", "b", "nope"), Array(0, 1, 0, 0), row => row != 2),
        ints(Array(3, 4, 99, 5)),
        utf8(Array("z", "a"), Array(1, 0, 1, 1)),
      ),
    )
    val empty = batch(
      Vector(
        utf8(Array.empty[String], Array.empty[Int]),
        ints(Array.empty[Int]),
        utf8(Array.empty[String], Array.empty[Int]),
      ),
    )
    val input = Seq(first, empty, second)
    val grouped = expectGroup(input, textFields, Vector(0), textMeasures)
    grouped.length shouldBe 2
    keys(grouped, 0) shouldBe Set("a", "b")
  }

  it should "keep one string group when a later batch renumbers the dictionary" in {
    val names = (0 until 40).map(i => s"k$i").toArray
    val flipped = names.reverse
    val firstCodes = (0 until 40).toArray ++ Array(0)
    val firstValues = (0 until 40).toArray ++ Array(7)
    val firstText = Array.fill(41)("m")
    firstText(0) = "z"
    firstText(40) = "a"
    val secondCodes = Array(39)
    val input = Seq(
      batch(
        Vector(
          utf8(names, firstCodes),
          ints(firstValues),
          utf8(
            Array("z", "m", "a", "unused"),
            firstText.map(text => Array("z", "m", "a").indexOf(text)),
          ),
        ),
      ),
      batch(
        Vector(
          utf8(flipped, secondCodes),
          ints(Array(3)),
          utf8(Array("a", "q"), Array(1)),
        ),
      ),
    )
    val grouped = expectGroup(input, textFields, Vector(0), textMeasures)
    grouped.length shouldBe 40
    keys(grouped, 0) shouldBe names.toSet
  }

  it should "group two string keys by canonical ids, including an empty string" in {
    val input = Seq(
      batch(
        Vector(
          utf8(Array("a", "", "ghost"), Array(0, 1, 0)),
          utf8(Array("p", "q", "ghost"), Array(0, 1, 0)),
          ints(Array(1, 2, 4)),
        ),
      ),
      batch(
        Vector(
          utf8(Array("q", ""), Array(1, 1)),
          utf8(Array("a", "p"), Array(1, 0)),
          ints(Array(8, 1)),
        ),
      ),
    )
    val fields = Vector(
      ColumnField("k", ColumnKind.Utf8),
      ColumnField("k2", ColumnKind.Utf8),
      ColumnField("n", ColumnKind.Int32),
    )
    val grouped = expectGroup(input, fields, Vector(0, 1), Vector(Measure.Sum(2)))
    grouped.length shouldBe 4
    pairKeys(grouped) shouldBe Set(("a", "p"), ("", "q"), ("", "p"), ("", "a"))
  }

  it should "rank string min and max once per int-key group" in {
    val keys = (0 until 30).toArray
    val repeated = keys ++ keys ++ Array(0)
    val texts = Array("m", "a", "z")
    val codes = repeated.indices.map(i => i % 3).toArray
    codes(codes.length - 1) = 1
    val input = Seq(
      batch(Vector(ints(repeated), utf8(texts, codes))),
      batch(
        Vector(
          ints(Array(0, 7)),
          utf8Some(Array("q", "b", "unused"), Array(0, 1), row => row == 0),
        ),
      ),
    )
    val fields = Vector(ColumnField("k", ColumnKind.Int32), ColumnField("s", ColumnKind.Utf8))
    val measures = Vector(Measure.Min(1), Measure.Max(1), Measure.Present(1))
    val grouped = expectGroup(input, fields, Vector(0), measures)
    grouped.length shouldBe 30
  }

  it should "count distinct strings by canonical id across dictionaries" in {
    val first = batch(
      Vector(utf8(Array("a", "b", accent, "ghost"), Array(0, 1, 0, 2))),
    )
    val second = batch(
      Vector(utf8(Array(decomposed, "a", "", "b"), Array(1, 0, 2, 3))),
    )
    val onlyNulls = batch(Vector(utf8Some(Array("z"), Array(0, 0), _ => false)))
    WideDistinct.count(Seq(first, second, onlyNulls), 0, ColumnKind.Utf8) shouldBe 5L
    WideDistinct.count(Seq(onlyNulls), 0, ColumnKind.Utf8) shouldBe 0L
  }

  it should "attach grouped distinct counts when dictionaries differ" in {
    val input = Seq(
      batch(
        Vector(
          utf8(Array("a", "b"), Array(0, 0, 1, 0)),
          utf8Some(Array("x", "y"), Array(0, 1, 0, 0), row => row != 3),
        ),
      ),
      batch(
        Vector(
          utf8(Array("b", "a"), Array(1, 0, 1)),
          utf8(Array("y", "z", "x"), Array(2, 0, 1)),
        ),
      ),
    )
    val grouped = batch(Vector(utf8(Array("b", "a", "c"), Array(1, 0, 2))))
    val fields = Vector(ColumnField("k", ColumnKind.Utf8), ColumnField("d", ColumnKind.Utf8))
    val out = WideDistinct.attach(grouped, input, fields, key = 0, key2 = None, distinct = 1)
    // Grouped codes are a, b, c. a sees x, y, z; b sees x, y; c is absent.
    counts(out, 1) shouldBe Vector(3L, 2L, 0L)
  }

  it should "attach a two-string distinct key across swapped codes" in {
    val input = Seq(
      batch(
        Vector(
          utf8(Array("a", "b"), Array(0, 0, 1)),
          utf8(Array("p", "q"), Array(0, 1, 0)),
          utf8(Array("x", "y"), Array(0, 1, 0)),
        ),
      ),
      batch(
        Vector(
          utf8(Array("b", "a"), Array(1, 1)),
          utf8(Array("q", "p"), Array(1, 0)),
          utf8(Array("y", "x"), Array(0, 1)),
        ),
      ),
    )
    val grouped = batch(
      Vector(
        utf8(Array("a", "b"), Array(0, 0, 1)),
        utf8(Array("p", "q"), Array(0, 1, 0)),
      ),
    )
    val fields = Vector(
      ColumnField("k", ColumnKind.Utf8),
      ColumnField("k2", ColumnKind.Utf8),
      ColumnField("d", ColumnKind.Utf8),
    )
    val out = WideDistinct.attach(grouped, input, fields, key = 0, key2 = Some(1), distinct = 2)
    // Grouped rows are (a, p), (a, q), (b, p). The second batch adds y to (a, p) and x to (a, q).
    counts(out, 2) shouldBe Vector(2L, 2L, 1L)
  }

  "string hash join" should "probe a dictionary once, including misses, duplicates, and empty" in {
    val build = pairs(
      Array("a", "b", "unused", ""),
      Array(0, 1, 0, 3),
      Array(1, 2, 3, 4),
      _ => true,
    )
    val probe = pairs(
      Array("b", "a", "c", "a", ""),
      Array(0, 1, 2, 3, 4),
      Array(10, 20, 30, 40, 50),
      _ => true,
    )
    val out = StringHashJoin.joinBucket(build, probe)
    triples(out).sorted shouldBe Vector(
      ("", Some(4), Some(50)),
      ("a", Some(1), Some(20)),
      ("a", Some(1), Some(40)),
      ("a", Some(3), Some(20)),
      ("a", Some(3), Some(40)),
      ("b", Some(2), Some(10)),
    ).sorted
  }

  it should "skip null keys and nulls in the value columns" in {
    val build = pairs(Array("a", "b"), Array(0, 1), Array(1, 2), row => row == 0)
    val probe = pairs(Array("a", "b", "a"), Array(0, 1, 0), Array(5, 6, 7), row => row != 1)
    val buildValues = Int32Column.of(Array(1), Validity.pack(1, _ => false), 1)
    val probeValues = Int32Column.of(Array(5), Validity.allValid(1), 1)
    val built = batch(
      Vector(utf8(Array("a"), Array(0)), buildValues),
    )
    val probed = batch(Vector(utf8(Array("a"), Array(0)), probeValues))
    triples(StringHashJoin.joinBucket(built, probed)) shouldBe Vector(
      ("a", Option.empty[Int], Some(5)),
    )
    triples(StringHashJoin.joinBucket(build, probe)).sorted shouldBe Vector(
      ("a", Some(1), Some(5)),
      ("a", Some(1), Some(7)),
    ).sorted
  }

  it should "join several probe batches, and publish nothing for an empty side" in {
    val build = pairs(Array("a", "b"), Array(0, 1, 0), Array(1, 2, 3), _ => true)
    val left = pairs(Array("b", "a"), Array(1, 0), Array(8, 9), _ => true)
    val right = pairs(Array("missing", "b"), Array(0, 1), Array(4, 5), _ => true)
    val joined = StringHashJoin.inner(Vector(build), Vector(left, right), 4, 2)
    joined.flatMap(triples).sorted shouldBe Vector(
      ("a", Some(1), Some(8)),
      ("a", Some(3), Some(8)),
      ("b", Some(2), Some(5)),
      ("b", Some(2), Some(9)),
    ).sorted
    val emptyProbe = StringHashJoin.inner(Vector(build), Vector.empty, 3, 1)
    emptyProbe.length shouldBe 3
    emptyProbe.foreach(_.length shouldBe 0)
    StringHashJoin
      .joinBucket(build, batch(Vector(utf8(Array("a"), Array.empty[Int]), ints(Array.empty[Int]))))
      .length shouldBe 0
  }

  it should "miss a build dictionary string that no build row uses" in {
    val build = pairs(Array("a", "ghost"), Array(0, 0), Array(1, 2), _ => true)
    val probe = pairs(Array("ghost", "a"), Array(0, 1), Array(5, 6), _ => true)
    triples(StringHashJoin.joinBucket(build, probe)).sorted shouldBe Vector(
      ("a", Some(1), Some(6)),
      ("a", Some(2), Some(6)),
    ).sorted
  }

  private def utf8(dictionary: Array[String], codes: Array[Int]): DictUtf8Column =
    DictUtf8Column.of(dictionary, codes, Validity.allValid(codes.length), codes.length)

  private def utf8Some(
      dictionary: Array[String],
      codes: Array[Int],
      present: Int => Boolean,
  ): DictUtf8Column =
    DictUtf8Column.of(dictionary, codes, Validity.pack(codes.length, present), codes.length)

  private def ints(values: Array[Int]): Int32Column =
    Int32Column.of(values, Validity.allValid(values.length), values.length)

  private def batch(columns: Vector[Column]): ColumnBatch =
    val width = columns.lift(0).map(_.length).getOrElse(0)
    new ColumnBatch(columns.map(_.logicalType), columns, width)

  private def pairs(
      dictionary: Array[String],
      codes: Array[Int],
      values: Array[Int],
      presentKey: Int => Boolean,
  ): ColumnBatch =
    batch(Vector(utf8Some(dictionary, codes, presentKey), ints(values)))

  private def expectGroup(
      input: Seq[ColumnBatch],
      fields: Vector[ColumnField],
      keys: Vector[Int],
      measures: Vector[Measure],
  ): ColumnBatch =
    WideGroup.listed(input, fields, keys, measures) match
      case None => fail("string group was not accepted")
      case Some((outFields, grouped)) =>
        val (expectedFields, expected) = WideGroupList.aggregate(input, fields, keys, measures)
        outFields shouldBe expectedFields
        grouped.length shouldBe expected.length
        cells(grouped).toSet shouldBe cells(expected).toSet
        grouped

  private def cells(batch: ColumnBatch): Vector[Vector[Option[String]]] =
    val columns = batch.columns.toVector
    (0 until batch.length).toVector.map { row =>
      columns.map(cell(_, row))
    }

  private def cell(column: Column, row: Int): Option[String] =
    if !column.isValid(row) then None
    else
      column match
        case column: DictUtf8Column => Some(column.dictionary(column.codes(row)))
        case column: Int32Column => Some(column.values(row).toString)
        case column: Int64Column => Some(column.values(row).toString)
        case other => fail(s"unexpected $other")

  private def keys(batch: ColumnBatch, ordinal: Int): Set[String] =
    batch.columns.toVector.lift(ordinal) match
      case Some(column: DictUtf8Column) =>
        (0 until batch.length).flatMap { row =>
          if column.isValid(row) then Some(column.dictionary(column.codes(row))) else None
        }.toSet
      case other => fail(s"key column $other")

  private def pairKeys(batch: ColumnBatch): Set[(String, String)] =
    (keysAt(batch, 0), keysAt(batch, 1)) match
      case (left, right) => left.zip(right).toSet

  private def keysAt(batch: ColumnBatch, ordinal: Int): Vector[String] =
    batch.columns.toVector.lift(ordinal) match
      case Some(column: DictUtf8Column) =>
        (0 until batch.length).toVector.map { row =>
          if column.isValid(row) then column.dictionary(column.codes(row))
          else fail(s"null group key at $row")
        }
      case other => fail(s"key column $other")

  private def counts(batch: ColumnBatch, ordinal: Int): Vector[Long] =
    batch.columns.toVector.lift(ordinal) match
      case Some(column: Int64Column) => column.values.take(batch.length).toVector
      case other => fail(s"count column $other")

  private def triples(batch: ColumnBatch): Vector[(String, Option[Int], Option[Int])] =
    val columns = batch.columns.toVector
    (columns.lift(0), columns.lift(1), columns.lift(2)) match
      case (Some(key: DictUtf8Column), Some(left: Int32Column), Some(right: Int32Column)) =>
        (0 until batch.length).toVector.map { row =>
          val text =
            if key.isValid(row) then key.dictionary(key.codes(row)) else fail("null join key")
          val buildValue = if left.isValid(row) then Some(left.values(row)) else None
          val probeValue = if right.isValid(row) then Some(right.values(row)) else None
          (text, buildValue, probeValue)
        }
      case other => fail(s"join batch $other")
