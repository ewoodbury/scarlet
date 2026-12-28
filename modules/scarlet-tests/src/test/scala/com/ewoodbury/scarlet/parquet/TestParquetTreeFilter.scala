package com.ewoodbury.scarlet.parquet

import java.nio.file.{Files, Path}

import scala.util.Random

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{ScanColumnCompare, WideColumns}
import com.ewoodbury.scarlet.parquet.internal.{ParquetPredicateEval, ParquetReaderInternal}

/**
 * Predicates over several columns, and `OR` over one, read as selections: random trees over
 * dictionary and plain pages, with nulls, against the row evaluator on the whole table.
 */
class TestParquetTreeFilter extends AnyFlatSpec with Matchers:

  private val rows = 9_500

  private val schema = Vector(
    ColumnField("id", ColumnKind.Int32),
    ColumnField("brand", ColumnKind.Utf8),
    ColumnField("text", ColumnKind.Utf8),
    ColumnField("size", ColumnKind.Int64),
    ColumnField("wide", ColumnKind.Int64),
    ColumnField("sent", ColumnKind.Date),
    ColumnField("due", ColumnKind.Date),
    ColumnField("other", ColumnKind.Int64),
  )

  private val data: Dataset[Row] =
    val random = new Random(5)
    def flags = Array.fill(rows)(random.nextInt(9) != 0)
    def small = Array.fill(rows)(random.nextInt(40).toLong)
    Dataset.fromColumns(
      Vector(
        Column.int32("id", Array.range(0, rows)),
        Column.nullableUtf8("brand", Array.fill(rows)(s"b${random.nextInt(12)}"), flags),
        Column.nullableUtf8(
          "text",
          Array.tabulate(rows)(row => s"t$row-${random.nextInt(50)}"),
          flags,
        ),
        Column.nullableInt64("size", small, flags),
        Column.int64("wide", Array.fill(rows)(random.nextLong())),
        Column.date("sent", Array.fill(rows)(8000 + random.nextInt(60))),
        Column.date("due", Array.fill(rows)(8000 + random.nextInt(60))),
        Column.nullableInt64("other", small, flags),
      ),
    )

  private def written(check: Path => Unit): Unit =
    val path = Files.createTempFile("scarlet-tree-filter", ".parquet")
    try
      ParquetWriter.write(data, path, rowGroupRows = 5_000)
      check(path)
    finally
      val _ = Files.deleteIfExists(path)

  private def scan(
      path: Path,
      names: Vector[String],
      predicate: Option[TablePredicate],
      compares: Vector[ScanColumnCompare] = Vector.empty,
  ): Vector[Vector[Cell]] =
    val batches =
      ParquetReaderInternal.openBatches(path, schema, Some(names), predicate, compares = compares)
    try batches.toVector.flatMap(inputs => WideColumns(inputs).rows.map(_.cells))
    finally batches.close()

  private def leaf(random: Random): TablePredicate =
    val ops = Vector(
      TableCompareOp.Eq,
      TableCompareOp.Ne,
      TableCompareOp.Lt,
      TableCompareOp.Le,
      TableCompareOp.Gt,
      TableCompareOp.Ge,
    )
    val op = ops.lift(random.nextInt(ops.size)).getOrElse(TableCompareOp.Eq)
    random.nextInt(9) match
      case 0 => TablePredicate.Compare("id", op, Cell.Int32(random.nextInt(rows)))
      case 1 | 2 => TablePredicate.Compare("brand", op, Cell.Utf8(s"b${random.nextInt(12)}"))
      case 3 => TablePredicate.Compare("text", TableCompareOp.Like, Cell.Utf8("%-1%"))
      case 4 => TablePredicate.Compare("size", op, Cell.Int64(random.nextInt(40).toLong))
      case 5 => TablePredicate.Compare("wide", op, Cell.Int64(random.nextLong()))
      case 6 => TablePredicate.Compare("sent", op, Cell.Date(8000 + random.nextInt(60)))
      case 7 => TablePredicate.IsNull("brand")
      case _ => TablePredicate.IsNotNull("size")

  private def tree(random: Random, depth: Int): TablePredicate =
    if depth == 0 || random.nextInt(5) == 0 then leaf(random)
    else
      val (left, right) = (tree(random, depth - 1), tree(random, depth - 1))
      random.nextInt(9) match
        case 0 => TablePredicate.Not(left)
        case 1 | 2 | 3 => TablePredicate.And(left, right)
        case _ => TablePredicate.Or(left, right)

  "a predicate tree" should "keep exactly the rows the row evaluator keeps" in {
    written { path =>
      val opened = ParquetReaderInternal.openBatches(path, schema, None)
      val groups =
        try opened.toVector.map(WideColumns(_))
        finally opened.close()
      val random = new Random(17)
      (0 until 150).foreach { round =>
        val predicate = tree(random, 1 + round % 4)
        val expected = groups.flatMap { group =>
          val columns = group.columns.map(column => column.field.name -> column).toMap
          val eval = ParquetPredicateEval.compiled(predicate, columns)
          (0 until group.length)
            .filter(eval.eval(_) != ParquetPredicateEval.False)
            .map(row => columns("id").cell(row))
        }
        withClue(s"$predicate: ") {
          scan(path, Vector("id"), Some(predicate)).flatten shouldBe expected
        }
      }
    }
  }

  it should "still read a projected column it filtered by codes" in {
    written { path =>
      val predicate = TablePredicate.Or(
        TablePredicate.Compare("brand", TableCompareOp.Eq, Cell.Utf8("b1")),
        TablePredicate.Compare("size", TableCompareOp.Eq, Cell.Int64(7L)),
      )
      val names = Vector("brand", "size", "text")
      val expected = scan(path, names, None).filter(cells =>
        cells.contains(Cell.Utf8("b1")) || cells.contains(Cell.Int64(7L)),
      )
      expected.nonEmpty shouldBe true
      scan(path, names, Some(predicate)) shouldBe expected
    }
  }

  "a compare of two columns" should "drop nulls and follow every operator" in {
    written { path =>
      def number(cell: Cell): Option[Long] = cell match
        case Cell.Int64(value) => Some(value)
        case Cell.Date(value) => Some(value.toLong)
        case _ => None
      Vector(("sent", "due"), ("size", "other")).foreach { (left, right) =>
        val pairs = scan(path, Vector("id", left, right), None).collect { case Vector(id, a, b) =>
          (id, number(a).zip(number(b)))
        }
        Vector[(TableCompareOp, (Long, Long) => Boolean)](
          (TableCompareOp.Lt, _ < _),
          (TableCompareOp.Le, _ <= _),
          (TableCompareOp.Gt, _ > _),
          (TableCompareOp.Ge, _ >= _),
          (TableCompareOp.Eq, _ == _),
          (TableCompareOp.Ne, _ != _),
        ).foreach { (op, holds) =>
          val expected = pairs.collect { case (id, Some((a, b))) if holds(a, b) => id }
          val compare = ScanColumnCompare(left, op, right)
          scan(path, Vector("id"), None, Vector(compare)).flatten shouldBe expected
        }
      }
    }
  }
