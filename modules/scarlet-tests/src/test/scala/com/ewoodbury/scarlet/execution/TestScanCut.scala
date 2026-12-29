package com.ewoodbury.scarlet.execution

import java.nio.file.Files

import scala.util.Random

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.columnar.internal.NarrowPipeline.Step
import com.ewoodbury.scarlet.columnar.internal.{ColumnBatch, Int64Column, NarrowPipeline, Validity}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{ColumnExpr, EngineConfig}
import com.ewoodbury.scarlet.parquet.{ParquetReader, ParquetWriter}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/** A plan over only the columns that are read gives what it gives over the whole table. */
class TestScanCut extends AnyFlatSpec with Matchers with BeforeAndAfterEach with SqlBatch:

  private val Width = 6
  private val table = Vector.tabulate(Width)(at => ColumnField(s"c$at", ColumnKind.Int64))

  private def batch(columns: Vector[Int], rows: Int): ColumnBatch =
    val made = columns.map { at =>
      Int64Column.of(
        Array.tabulate(rows)(row => (row * 7L + at * 13L) % 31L),
        Validity.allValid(rows),
        rows,
      )
    }
    new ColumnBatch(made.map(_.logicalType), made, rows)

  private def values(batch: ColumnBatch, at: Int): Vector[Long] =
    batch.columns.lift(at) match
      case Some(c: Int64Column) => Vector.tabulate(batch.length)(c.values(_))
      case other => fail(s"column $at is $other")

  private def randomSteps(random: Random): Vector[Step] =
    (0 until random.nextInt(5))
      .foldLeft((Vector.empty[Step], Width)) { case ((steps, width), n) =>
        random.nextInt(3) match
          case 0 =>
            val picked = random.shuffle(Vector.range(0, width)).take(1 + random.nextInt(width))
            val spec = picked.zipWithIndex
            (steps :+ Step.Project(spec.map((from, i) => (from, s"p$n$i"))), spec.size)
          case _ =>
            val sum = ColumnExpr.Add(random.nextInt(width), random.nextInt(width))
            (steps :+ Step.Compute(sum, s"e$n"), width + 1)
      }
      ._1

  "ScanCut" should "keep the values of every column that is read" in {
    val random = new Random(11)
    val cuts = (1 to 500).count { _ =>
      val steps = randomSteps(random)
      val (fields, whole) =
        NarrowPipeline.run(table, batch(Vector.range(0, Width), 40), steps, 0, 40)
      val used = Vector.fill(1 + random.nextInt(2))(random.nextInt(fields.size))
      val cut = ScanCut.of(table, None, steps, used)
      cut.foreach { found =>
        val read = found.fields.map(table.indexOf(_))
        val (_, part) = NarrowPipeline.run(found.fields, batch(read, 40), found.steps, 0, 40)
        used.foreach(at => values(part, found.at(at)) shouldBe values(whole, at))
      }
      used.foreach { at =>
        ScanCut.source(steps, Width, at).foreach { from =>
          values(whole, at) shouldBe values(batch(Vector(from), 40), 0)
        }
      }
      cut.isDefined
    }
    cuts should be > 200
  }

  it should "refuse a reader of a column the scan does not give" in {
    ScanCut
      .of(table, Some(Vector("c1", "c2")), Vector.empty, Vector(1, 3))
      .isDefined shouldBe false
    ScanCut.of(table, Some(Vector("c1", "c2")), Vector.empty, Vector(2)).map(_.fields) shouldBe
      Some(Vector(ColumnField("c2", ColumnKind.Int64)))
  }

  "a count by key" should "be right with and without nulls in the key and the counted column" in {
    val rows = 60000
    for
      nullKeys <- Vector(false, true)
      nullValues <- Vector(false, true)
    do
      val path = Files.createTempFile("scarlet-counts", ".parquet")
      try
        val schema = Vector(
          ColumnField("k", ColumnKind.Int64),
          ColumnField("v", ColumnKind.Int64),
          ColumnField("w", ColumnKind.Int64),
        )
        ParquetWriter.write(
          Dataset.fromColumns(
            Vector(
              Column.nullableInt64(
                "k",
                Array.tabulate(rows)(i => i * 7919L % 20011L),
                Array.tabulate(rows)(i => !nullKeys || i % 17 != 0),
              ),
              Column.nullableInt64(
                "v",
                Array.tabulate(rows)(_.toLong),
                Array.tabulate(rows)(i => !nullValues || i % 5 != 0),
              ),
              Column.int64("w", Array.tabulate(rows)(i => i % 100L)),
            ),
          ),
          path,
          rowGroupRows = 20000,
        )
        def run(columnar: Boolean): List[Vector[Cell]] =
          EngineConfig.set(base.copy(columnarExecution = columnar, threadPoolSize = 4))
          val source = Dataset.fromSource(ParquetReader.source(path, schema))
          Sql.run(
            "SELECT k, COUNT(v), COUNT(*), SUM(w), COUNT(w) FROM t WHERE w > 9 GROUP BY k ORDER BY k",
            Map("t" -> source),
          ) match
            case QueryResult.Rows(ds) => ds.collect().toList.map(_.cells)
            case _ => fail("expected rows")
        withClue(s"null keys $nullKeys, null values $nullValues: ") {
          run(columnar = true) shouldBe run(columnar = false)
        }
      finally
        val _ = Files.deleteIfExists(path)
  }
