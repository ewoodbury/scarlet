package com.ewoodbury.scarlet.columnar

import java.nio.file.{Files, Path}
import java.util.Arrays

import scala.util.{Failure, Success, Try}

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind}

/**
 * A spill file that changed on disk gives an error or the rows that were written, never others.
 */
class TestSpillDamage extends AnyFlatSpec with Matchers:

  private val rows = 70

  /** Kinds of the same width stand side by side: one read as another would look fine. */
  private def batch(first: Int): ColumnBatch =
    val valid = Validity.packed(Array.tabulate(rows)(_ % 5 != 0))
    val longs = Array.tabulate(rows)(row => (first + row).toLong)
    val ints = Array.tabulate(rows)(first + _)
    val columns = Vector[Column](
      Int64Column.of(longs, valid, rows),
      TimestampColumn.of(longs, valid, rows),
      DecimalColumn.of(12, 2, longs, valid, rows),
      Int32Column.of(ints, valid, rows),
      DateColumn.of(ints, valid, rows),
      DictUtf8Column.fromNullable(
        Vector.tabulate(rows)(row => Option.when(row % 3 != 0)(s"t${first + row}")),
      ),
      nested(first, valid),
    )
    new ColumnBatch(columns.map(_.logicalType), columns, rows)

  /** Lists of a struct with a number, a text and a map, as a part of a larger column. */
  private def nested(first: Int, valid: Validity): Column =
    val offsets = Array.tabulate(rows + 1)(row => 2 + row / 5 * 4 + math.min(row % 5, 2) * 2)
    val count = offsets(rows)
    val all = Validity.allValid(count)
    val ints = Int32Column.of(Array.tabulate(count)(first + _), all, count)
    val texts =
      DictUtf8Column.fromNullable(Vector.tabulate(count)(at => Option.when(at % 4 != 0)(s"n$at")))
    val map = NestedColumn.repeated(
      ColumnKind.Map(ColumnKind.Utf8, ColumnKind.Int32),
      Array.tabulate(count + 1)(math.min(_, count - 1)),
      Vector(texts, ints),
      all,
      count,
    )
    val fields = Vector("a" -> ColumnKind.Int32, "b" -> ColumnKind.Utf8, "c" -> map.kind)
    val struct: ColumnKind.Struct = new ColumnKind.Struct(fields.map(ColumnField(_, _)))
    val elements = NestedColumn.struct(
      struct,
      Vector(ints, texts, map),
      Validity.packed(Array.tabulate(count)(_ % 7 != 0)),
      count,
    )
    NestedColumn.repeated(ColumnKind.List(struct), offsets, Vector(elements), valid, rows)

  private def cells(batches: Vector[ColumnBatch]): Vector[String] =
    batches.flatMap { batch =>
      batch.schema.map(kind => SpillLayout.tag(kind).toString) ++ batch.columns.flatMap { column =>
        Vector.tabulate(batch.length)(row =>
          if column.isValid(row) then cell(column, row) else "-",
        )
      }
    }

  private def cell(column: Column, row: Int): String = column match
    case c: Int64Column => c.values(row).toString
    case c: TimestampColumn => c.values(row).toString
    case c: DecimalColumn => c.values(row).toString
    case c: Int32Column => c.values(row).toString
    case c: DateColumn => c.values(row).toString
    case c: DictUtf8Column => c.texts(c.codes(row))
    case c: NestedColumn =>
      def text(child: Column, at: Int) = if child.isValid(at) then cell(child, at) else "-"
      if c.offsets.isEmpty then c.children.map(text(_, row)).mkString("{", " ", "}")
      else
        Vector
          .range(c.offsets(row), c.offsets(row + 1))
          .map(at => c.children.map(text(_, at)).mkString(":"))
          .mkString("[", " ", "]")
    case other => fail(s"unexpected ${other.logicalType}")

  private def withFile(body: (SpillFile, Array[Byte], Vector[String]) => Unit): Unit =
    val directory = Files.createTempDirectory("scarlet-spill-damage")
    try
      SpillStore.withSpill(directory) { store =>
        val writer = store.openPacked(batch(0).schema)
        val batches = Vector(batch(0), batch(1000))
        batches.foreach(writer.write)
        val file = writer.finish().getOrElse(fail("nothing was written"))
        body(file, Files.readAllBytes(file.location), cells(batches))
      }
      SpillStore.listForTest(directory) shouldBe empty
    finally
      SpillStore.listForTest(directory).foreach((path: Path) => Files.deleteIfExists(path))
      val _ = Files.deleteIfExists(directory)

  private def errorOrSameRows(file: SpillFile, wanted: Vector[String]): Unit =
    Try(cells(file.read())) match
      case Success(found) => found shouldBe wanted
      case Failure(_: IllegalStateException | _: IllegalArgumentException) => ()
      case Failure(other) => fail(s"unclear error $other", other)

  "a changed byte" should "never give other rows" in withFile { (file, bytes, wanted) =>
    cells(file.read()) shouldBe wanted
    // Every byte of the header, and of the footer with the end of the last batch.
    val head = SpillLayout.headerSize(batch(0).columns.size)
    val places = bytes.indices.filter(at => at < head || at >= bytes.length - 80 || at % 97 == 0)
    places.foreach { at =>
      // These turn one column tag into another too.
      Vector(1, 3, 8, 0x80).foreach { flip =>
        val changed = bytes.clone()
        changed(at) = (changed(at) ^ flip).toByte
        Files.write(file.location, changed)
        withClue(s"byte $at of ${bytes.length} flipped by $flip: ")(errorOrSameRows(file, wanted))
      }
    }
  }

  "a cut file" should "be refused at any length" in withFile { (file, bytes, _) =>
    (bytes.indices by 13).foreach { length =>
      Files.write(file.location, Arrays.copyOf(bytes, length))
      withClue(s"cut to $length: ")(an[IllegalArgumentException] should be thrownBy file.read())
    }
    Files.delete(file.location)
    intercept[IllegalArgumentException](file.read()).getMessage should include("missing")
  }

  "a file cut while it is read" should "stop the read" in withFile { (file, bytes, _) =>
    val batches = file.batches()
    try
      val _ = batches.next()
      Files.write(file.location, Arrays.copyOf(bytes, bytes.length / 4))
      an[IllegalArgumentException] should be thrownBy batches.next()
    finally batches.close()
  }
