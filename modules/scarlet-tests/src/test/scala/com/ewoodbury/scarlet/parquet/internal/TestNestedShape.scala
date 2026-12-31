package com.ewoodbury.scarlet.parquet.internal

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import ParquetFormat.{RepetitionOptional, RepetitionRepeated, RepetitionRequired}
import ParquetMeta.SchemaEle

/**
 * How the schema of a file becomes structs, lists and maps, with the layouts of old writers. The
 * expected shapes are those of the format's rules for lists and maps.
 */
final class TestNestedShape extends AnyFunSuite with Matchers:

  private val Int32 = ParquetFormat.TypeInt32
  private val Text = ParquetFormat.TypeByteArray
  private val MapMark = 1
  private val KeyValueMark = 2
  private val ListMark = 3

  private def element(
      name: String,
      repetition: Int,
      children: Int = 0,
      physical: Int = -1,
      converted: Option[Int] = None,
      logical: Option[Int] = None,
  ): SchemaEle =
    SchemaEle(
      name,
      physical,
      None,
      Some(repetition),
      children,
      if physical == Text then Some(ParquetFormat.ConvertedUtf8) else converted,
      None,
      None,
      logical,
      None,
      None,
    )

  /**
   * The kind, and for each leaf the levels at which its slot and its value exist, and its lists.
   */
  private def shape(elements: SchemaEle*): (String, Vector[(Int, Int, Int)]) =
    NestedShape.of(elements.toVector) match
      case Right(found) =>
        (found.kind.label, found.leaves.map(at => (at.exists, at.definition, at.repetition)))
      case Left(reason) => (reason, Vector.empty[(Int, Int, Int)])

  test("a list has the shape of the format, and names do not matter") {
    val expected = ("List(Int32)", Vector((2, 3, 1)))
    for (middle, item) <- Vector("list" -> "element", "bag" -> "array_element", "list" -> "item")
    do
      shape(
        element("l", RepetitionOptional, 1, converted = Some(ListMark)),
        element(middle, RepetitionRepeated, 1),
        element(item, RepetitionOptional, physical = Int32),
      ) shouldBe expected
    shape(
      element("l", RepetitionRequired, 1, logical = Some(3)),
      element("list", RepetitionRepeated, 1),
      element("element", RepetitionRequired, physical = Int32),
    ) shouldBe ("List(Int32)", Vector((1, 1, 1)))
  }

  test("the repeated field of an old list can be its element") {
    shape(
      element("l", RepetitionOptional, 1, converted = Some(ListMark)),
      element("element", RepetitionRepeated, physical = Int32),
    ) shouldBe ("List(Int32)", Vector((2, 2, 1)))
    shape(
      element("l", RepetitionOptional, 1, converted = Some(ListMark)),
      element("element", RepetitionRepeated, 2),
      element("a", RepetitionOptional, physical = Text),
      element("b", RepetitionRequired, physical = Int32),
    ) shouldBe ("List(Struct(a: Utf8, b: Int32))", Vector((2, 3, 1), (2, 2, 1)))
    for middle <- Vector("array", "l_tuple") do
      shape(
        element("l", RepetitionOptional, 1, converted = Some(ListMark)),
        element(middle, RepetitionRepeated, 1),
        element("a", RepetitionOptional, physical = Int32),
      ) shouldBe ("List(Struct(a: Int32))", Vector((2, 3, 1)))
    // A list in a list, both of two levels.
    shape(
      element("l", RepetitionOptional, 1, converted = Some(ListMark)),
      element("array", RepetitionRepeated, 1, converted = Some(ListMark)),
      element("array", RepetitionRepeated, physical = Int32),
    ) shouldBe ("List(List(Int32))", Vector((3, 3, 2)))
  }

  test("a repeated field without a list around it is a list") {
    shape(element("r", RepetitionRepeated, physical = Int32)) shouldBe
      ("List(Int32)", Vector((1, 1, 1)))
    shape(
      element("r", RepetitionRepeated, 2),
      element("a", RepetitionOptional, physical = Int32),
      element("b", RepetitionRepeated, physical = Text),
    ) shouldBe ("List(Struct(a: Int32, b: List(Utf8)))", Vector((1, 2, 1), (2, 2, 2)))
  }

  test("maps of old and new writers have the same shape") {
    val expected = ("Map(Utf8, Int32)", Vector((2, 2, 1), (2, 3, 1)))
    for
      mark <- Vector(MapMark, KeyValueMark)
      middle <- Vector("key_value", "map")
    do
      shape(
        element("m", RepetitionOptional, 1, converted = Some(mark)),
        element(middle, RepetitionRepeated, 2),
        element("key", RepetitionRequired, physical = Text),
        element("value", RepetitionOptional, physical = Int32),
      ) shouldBe expected
  }

  test("the fields of a null struct have a slot") {
    shape(
      element("s", RepetitionOptional, 2),
      element("a", RepetitionRequired, physical = Int32),
      element("t", RepetitionOptional, 1),
      element("b", RepetitionOptional, physical = Int32),
    ) shouldBe ("Struct(a: Int32, t: Struct(b: Int32))", Vector((0, 1, 0), (0, 3, 0)))
  }

  test("a column that cannot be read says why") {
    def reason(elements: SchemaEle*): String = shape(elements*)._1
    reason(element("s", RepetitionOptional)) should include("without fields")
    reason(
      element("l", RepetitionOptional, 1, converted = Some(ListMark)),
      element("x", RepetitionOptional, physical = Int32),
    ) should include("without a repeated field")
    reason(
      element("m", RepetitionOptional, 1, converted = Some(MapMark)),
      element("entries", RepetitionRepeated, 1),
      element("key", RepetitionRequired, physical = Text),
    ) should include("without a key and a value")
    reason(
      element("s", RepetitionOptional, 2),
      element("a", RepetitionOptional, physical = Int32),
    ) should
      include("ends too early")
    val deep = Vector.fill(5000)(element("s", RepetitionOptional, 1)) :+
      element("a", RepetitionOptional, physical = Int32)
    reason(deep*) should include("more than 64 levels")
  }
