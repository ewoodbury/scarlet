package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/** Projection pushdown passes through INTERSECT and EXCEPT to the projections below them. */
class TestTableScanSetOpProjection1653
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()

  private val schema = Vector(
    ColumnField("a", ColumnKind.Int32),
    ColumnField("b", ColumnKind.Int32),
    ColumnField("c", ColumnKind.Int32),
  )

  private def source(): TableSource =
    new TableSource:
      val schema: Vector[ColumnField] = TestTableScanSetOpProjection1653.this.schema

      def scan(projection: Option[Seq[String]], limit: Option[Long]): ColumnarCursor =
        val names = projection.map(_.toVector).getOrElse(schema.map(_.name))
        val ids = (1 to 3).toArray
        val columns = names.map {
          case "a" => Column.int32("a", ids)
          case "b" => Column.int32("b", ids.map(_ * 10))
          case "c" => Column.int32("c", ids.map(_ * 100))
          case other => throw new IllegalArgumentException(s"column $other is not in the table")
        }
        ColumnarCursor.of(Vector(Column.batch(columns)))

  private val tables: Map[String, Dataset[Row]] =
    Map("p" -> Dataset.fromSource(source()))

  private def scanProjections(explained: String): Vector[String] =
    explained.linesIterator.toVector.collect {
      case line if line.trim.startsWith("projection:") => line.trim
    }

  private def intRows(query: String): Vector[Int] =
    Sql.run(query, tables) match
      case QueryResult.Rows(rows) =>
        rows
          .collect()
          .toVector
          .map(_.cells)
          .collect { case Cell.Int32(value) +: _ => value }
          .sorted
      case other => fail(s"expected rows, got $other")

  "an INTERSECT over projections" should "push each projection's columns to its scan" in {
    val query =
      "select a from (select a, b from p intersect select a, b from p) s"
    scanProjections(Sql.explain(query, tables)) shouldBe
      Vector("projection: a, b", "projection: a, b")
    intRows(query) shouldBe Vector(1, 2, 3)
  }

  "an EXCEPT over projections" should "push each projection's columns to its scan" in {
    val query =
      "select a from (select a, b from p except select a, b from p where b > 20) s"
    scanProjections(Sql.explain(query, tables)) shouldBe
      Vector("projection: a, b", "projection: a, b")
    intRows(query) shouldBe Vector(1, 2)
  }

  it should "keep every output column of the set operation" in {
    val query =
      "select a from (select a, b, c from p intersect select a, b, c from p) s"
    scanProjections(Sql.explain(query, tables)) shouldBe
      Vector("projection: none", "projection: none")
    intRows(query) shouldBe Vector(1, 2, 3)
  }

  it should "apply the same projection to both sides of an EXCEPT ALL" in {
    val query =
      "select a, c from (select a, b, c from p except all select a, b, c from p) s"
    scanProjections(Sql.explain(query, tables)) shouldBe
      Vector("projection: none", "projection: none")
    intRows(query) shouldBe Vector.empty[Int]
  }
