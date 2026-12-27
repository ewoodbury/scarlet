package com.ewoodbury.scarlet.parquet

import java.nio.file.{Files, Path}

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.*
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport
import com.ewoodbury.scarlet.parquet.internal.PredicatePrune
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * A folded `false OR id = 1` is a scalar compare on the scan. That compare is the predicate
 * Parquet row-group pruning already understands, so a group whose range cannot contain 1 is
 * skipped.
 */
class TestFoldedParquetPrune extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  private val original = EngineConfig.get
  private val schema = Vector(ColumnField("id", ColumnKind.Int32))

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    EngineConfig.set(original.copy(optimize = true, spillEnabled = false))

  override def afterEach(): Unit =
    EngineConfig.set(original)
    ()

  "a folded equality" should "prune a row group the literal cannot meet" in {
    withTempPath { path =>
      val ids = (1 to 10).toArray ++ (100 to 109).toArray
      val data = DatasetPlans.ofColumns(Vector(WideInput.ints("id", ids)), 1)
      ParquetWriter.write(data, path, rowGroupRows = 10)
      val source = ParquetReader.source(path, schema)
      val sql = "select id from t where 1 = 0 or id = 1 order by id"
      val optimized = Sql.run(sql, Map("t" -> Dataset.fromSource(source)))
      val compare = scanCompare(relOf(optimized)).getOrElse(fail("filter stayed off the scan"))
      compare shouldBe ColumnCompare(CompareOp.Eq, ColumnLiteral.Int32(1))
      val predicate = TablePredicate.Compare("id", TableCompareOp.Eq, Cell.Int32(1))
      val low = ColumnStatistics("id", 10L, Some(0L), Some(1L), Some(10L))
      val high = ColumnStatistics("id", 10L, Some(0L), Some(100L), Some(109L))
      PredicatePrune.mayMatch(predicate, schema, Vector(low)) shouldBe true
      PredicatePrune.mayMatch(predicate, schema, Vector(high)) shouldBe false
      val found = cells(optimized)
      EngineConfig.set(original.copy(optimize = false, spillEnabled = false))
      val plain = DatasetPlans.ofColumns(Vector(WideInput.ints("id", ids)), 1)
      val unoptimized = Sql.run(sql, Map("t" -> plain))
      found shouldBe cells(unoptimized)
      found shouldBe Vector(Vector(Cell.Int32(1)))
    }
  }

  private def relOf(result: QueryResult): Rel = result match
    case QueryResult.Rows(rows) =>
      RelOf.fromWide(rows.plan).getOrElse(fail("plan is not wide"))
    case QueryResult.Value(Some(_), _) => fail("expected rows")

    case QueryResult.Value(None, _) => fail("expected a scalar value")
  private def scanCompare(rel: Rel): Option[ColumnCompare] = rel match
    case Rel.Filter(Rel.Scan(_, _), _, compare) => Some(compare)
    case Rel.Filter(input, _, _) => scanCompare(input)
    case Rel.Project(input, _, _) => scanCompare(input)
    case Rel.Sort(input, _, _) => scanCompare(input)
    case Rel.Limit(input, _, _) => scanCompare(input)
    case _ => None

  private def cells(result: QueryResult): Vector[Vector[Cell]] = result match
    case QueryResult.Rows(rows) => rows.collect().map(_.cells).toVector
    case QueryResult.Value(Some(_), _) => fail("expected rows")

    case QueryResult.Value(None, _) => fail("expected a scalar value")
  private def withTempPath(body: Path => Unit): Unit =
    val dir = Files.createTempDirectory("scarlet-fold-prune")
    val file = dir.resolve("data.parquet")
    try body(file)
    finally
      Files.deleteIfExists(file)
      Files.deleteIfExists(dir)
