package com.ewoodbury.scarlet.columnar

import java.util.ArrayList

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*

/**
 * The fused UTF-8 pipeline evaluates the chain once per distinct dictionary code when the
 * dictionary is smaller than the scanned range, and once for the hole. These tests pin the
 * evaluation counts and the outputs: survivor order, shared filter dictionaries, projected
 * dictionary contents, null/absent cells, partial morsel ranges, and empty ranges.
 */
class TestUtf8PipelineDictionaryCode582 extends AnyFlatSpec with Matchers with ColumnKernelFixture:

  private def fullMorsel(batch: ColumnBatch): Morsel = Morsel(batch, 0, batch.length)

  private def seenValues(seen: ArrayList[Option[String]]): Vector[Option[String]] =
    seen.toArray(new Array[Option[String]](seen.size())).toVector

  private def countingPredicate(seen: ArrayList[Option[String]])(value: String): Boolean =
    seen.add(Option(value))
    Option(value).exists(_.length > 1)

  private def countingHoleAcceptingPredicate(seen: ArrayList[Option[String]])(
      value: String,
  ): Boolean =
    seen.add(Option(value))
    Option(value).forall(_.length > 1)

  private def countingMap(seen: ArrayList[Option[String]])(value: String): String =
    seen.add(Option(value))
    Option(value)
      .map(_.toUpperCase(java.util.Locale.ENGLISH))
      .getOrElse(BatchCodec.stringElement(None))

  "fuseFilters" should "evaluate once per distinct code on a dense low-cardinality range" in {
    val rows = Seq(Some("a"), Some("bb"), Some("a"), Some("cc"), Some("bb"), Some("a"))
    val input = BatchCodec.nullableStrings(rows)
    val seen = new ArrayList[Option[String]]()
    val fused = Utf8Pipeline.FF(
      fullMorsel(input),
      (value: String) => countingPredicate(seen)(value),
      value => Option(value).exists(_.length == 2),
    )
    NullableCodec.decodeNullableStrings(fused) shouldBe Seq(Some("bb"), Some("cc"), Some("bb"))
    seenValues(seen).toSet shouldBe Set(Some("a"), Some("bb"), Some("cc"))
    utf8(fused).dictionary should be theSameInstanceAs utf8(input).dictionary
  }

  "fuseFilters" should "evaluate the hole once on a sparse range" in {
    val rows = Seq(Some("a"), None, Some("bb"), None, Some("a"), Some("cc"))
    val input = BatchCodec.nullableStrings(rows)
    val seen = new ArrayList[Option[String]]()
    val fused = Utf8Pipeline.FF(
      fullMorsel(input),
      value => Option(value).forall(_.length > 1),
      (value: String) => countingHoleAcceptingPredicate(seen)(value),
    )
    // The hole passes both predicates, so both null slots survive in place.
    NullableCodec.decodeNullableStrings(fused) shouldBe
      Seq(None, Some("bb"), None, Some("cc"))
    seenValues(seen).count(_ == None) shouldBe 1
    seenValues(seen).toSet shouldBe Set(None, Some("bb"), Some("cc"))
    utf8(fused).isValid(0) shouldBe false
    utf8(fused).isValid(2) shouldBe false
  }

  "fuseMapped" should "evaluate a filter-then-project chain once per distinct code" in {
    val rows = Seq(Some("a"), Some("bb"), Some("a"), Some("cc"), Some("bb"), Some("a"))
    val input = BatchCodec.nullableStrings(rows)
    val seen = new ArrayList[Option[String]]()
    val fused = Utf8Pipeline.FP(
      fullMorsel(input),
      value => Option(value).exists(_.length > 1),
      (value: String) => countingMap(seen)(value),
    )
    NullableCodec.decodeNullableStrings(fused) shouldBe Seq(Some("BB"), Some("CC"), Some("BB"))
    seenValues(seen).toSet shouldBe Set(Some("bb"), Some("cc"))
    utf8(fused).dictionary.toSeq shouldBe Seq("BB", "CC")
  }

  "fuseMapped" should "evaluate a project-then-project chain once per distinct code, holes included" in {
    val rows = Seq(Some("a"), None, Some("bb"), None, Some("a"))
    val input = BatchCodec.nullableStrings(rows)
    val firstSeen = new ArrayList[Option[String]]()
    val fused = Utf8Pipeline.PP(
      fullMorsel(input),
      (value: String) => countingMap(firstSeen)(value),
      value =>
        Option(value) match
          case Some("BB") => BatchCodec.stringElement(None)
          case Some(text) => text
          case None => BatchCodec.stringElement(None),
    )
    NullableCodec.decodeNullableStrings(fused) shouldBe
      Seq(Some("A"), None, None, None, Some("A"))
    seenValues(firstSeen).toSet shouldBe Set(Some("a"), None, Some("bb"))
    seenValues(firstSeen).count(_ == None) shouldBe 1
    utf8(fused).dictionary.toSeq shouldBe Seq("A")
  }

  "fuseMapped" should "evaluate a project-then-filter chain once per distinct code" in {
    val rows = Seq(Some("a"), Some("bb"), Some("a"), Some("cc"), Some("bb"))
    val input = BatchCodec.nullableStrings(rows)
    val seen = new ArrayList[Option[String]]()
    val fused = Utf8Pipeline.PF(
      fullMorsel(input),
      (value: String) => countingMap(seen)(value),
      value => Option(value).contains("A"),
    )
    NullableCodec.decodeNullableStrings(fused) shouldBe Seq(Some("A"), Some("A"))
    seenValues(seen).toSet shouldBe Set(Some("a"), Some("bb"), Some("cc"))
    utf8(fused).dictionary.toSeq shouldBe Seq("A")
  }

  "fuseFilters" should "scan only the morsel range" in {
    val rows = Seq(Some("a"), Some("bb"), Some("cc"), Some("bb"), Some("a"), Some("dd"))
    val input = BatchCodec.nullableStrings(rows)
    val seen = new ArrayList[Option[String]]()
    val fused = Utf8Pipeline.FF(
      Morsel(input, 1, 4),
      (value: String) => countingPredicate(seen)(value),
      value => Option(value).exists(_.length == 2),
    )
    NullableCodec.decodeNullableStrings(fused) shouldBe Seq(Some("bb"), Some("cc"), Some("bb"))
    seenValues(seen).toSet shouldBe Set(Some("bb"), Some("cc"), Some("a"))
  }

  "fuseMapped" should "keep per-row behavior when the dictionary is not smaller than the range" in {
    val rows = Seq(Some("a"), Some("bb"), Some("ccc"))
    val input = BatchCodec.nullableStrings(rows)
    val seen = new ArrayList[Option[String]]()
    val fused = Utf8Pipeline.FP(
      fullMorsel(input),
      value => Option(value).nonEmpty,
      (value: String) => countingMap(seen)(value),
    )
    NullableCodec.decodeNullableStrings(fused) shouldBe Seq(Some("A"), Some("BB"), Some("CCC"))
    seenValues(seen) shouldBe Seq(Some("a"), Some("bb"), Some("ccc"))
  }

  "fuseFilters and fuseMapped" should "handle an empty range" in {
    val input = BatchCodec.nullableStrings(Seq(Some("a"), Some("bb")))
    val filtered = Utf8Pipeline.FF(Morsel(input, 0, 0), _ => true, _ => true)
    filtered.length shouldBe 0
    val projected =
      Utf8Pipeline.PP(Morsel(input, 0, 0), (value: String) => value, (value: String) => value)
    projected.length shouldBe 0
  }
