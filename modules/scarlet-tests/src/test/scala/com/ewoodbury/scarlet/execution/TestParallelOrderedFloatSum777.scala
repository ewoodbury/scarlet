package com.ewoodbury.scarlet.execution

import java.nio.file.{Files, Path}

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.parquet.{ParquetReader, ParquetWriter}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * 777: ungrouped float sums decode in parallel but fold in file order. The values repeat [1e16, 1,
 * 1, -1e16], where 1e16 is above 2^53, so regrouping the additions (as parallel partials would)
 * changes the bits: the sequential fold loses each 1 against 1e16, while a (1e16 - 1e16) + (1 + 1)
 * grouping yields 2. Results at several worker counts must be bit-identical, including nulls,
 * all-null input, empty input, and filters that drop chunks.
 */
@SuppressWarnings(Array("org.wartremover.warts.Var", "org.wartremover.warts.Null"))
class TestParallelOrderedFloatSum777
    extends AnyFlatSpec
    with Matchers
    with BeforeAndAfterEach
    with SqlBatch:

  private val schema: Vector[ColumnField] = Vector(
    ColumnField("id", ColumnKind.Int64),
    ColumnField("v", ColumnKind.Float64),
    ColumnField("f", ColumnKind.Float32),
  )

  private def withTempPath[A](prefix: String)(body: Path => A): A =
    val path = Files.createTempFile(prefix, ".parquet")
    try body(path)
    finally
      val _ = Files.deleteIfExists(path)

  private def write(path: Path, rows: Int, rowGroupRows: Int, allNull: Boolean): Unit =
    val ids = new Array[Long](rows)
    val doubles = new Array[Double](rows)
    val floats = new Array[Float](rows)
    val dPresent = new Array[Boolean](rows)
    val fPresent = new Array[Boolean](rows)
    var r = 0
    while r < rows do
      ids(r) = r.toLong
      doubles(r) = r % 4 match
        case 0 => 1.0e16
        case 1 | 2 => 1.0
        case _ => -1.0e16
      floats(r) = r % 3 match
        case 0 => 1.0e8f
        case 1 => 1.0f
        case _ => -1.0e8f
      dPresent(r) = !allNull && r % 11 != 0
      fPresent(r) = !allNull && r % 7 != 0
      r += 1
    val data = Dataset.fromColumns(
      Vector(
        Column.int64("id", ids),
        Column.nullableFloat64("v", doubles, dPresent),
        Column.nullableFloat32("f", floats, fPresent),
      ),
    )
    ParquetWriter.write(data, path, rowGroupRows = math.max(rowGroupRows, 1))

  private def source(path: Path): Dataset[Row] =
    Dataset.fromSource(ParquetReader.source(path, schema))

  private def cells(sql: String, path: Path, columnar: Boolean, threads: Int): List[Vector[Cell]] =
    EngineConfig.set(base.copy(columnarExecution = columnar, threadPoolSize = threads))
    Sql.run(sql, Map("hits" -> source(path))) match
      case QueryResult.Rows(ds) => ds.collect().toList.map(_.cells)
      case QueryResult.Value(Some(v), _) => List(Vector(Cell.Int64(v)))
      case QueryResult.Value(None, _) => List(Vector(Cell.Null))

  private def bits(cell: Cell): Option[Long] =
    cell match
      case Cell.Float64(v) => Some(java.lang.Double.doubleToLongBits(v))
      case Cell.Float32(v) => Some(java.lang.Float.floatToIntBits(v).toLong)
      case _ => None

  private def sameBits(actual: List[Vector[Cell]], expected: List[Vector[Cell]]): Unit =
    actual.size shouldBe expected.size
    actual.zip(expected).foreach { (row, otherRow) =>
      row.size shouldBe otherRow.size
      row.zip(otherRow).foreach { (cell, other) =>
        (bits(cell), bits(other)) match
          case (Some(a), Some(b)) => a shouldBe b
          case _ => cell shouldBe other
      }
    }

  private def fusedAt(sql: String, path: Path, threads: Int): List[Vector[Cell]] =
    FusedScanGroup.resetFusedRunsForTest()
    val found = cells(sql, path, columnar = true, threads = threads)
    FusedScanGroup.fusedRunsForTest should be > 0
    found

  "parallel ordered float sums" should "be bit-identical at 1, 2, 4, and 8 workers" in {
    withTempPath("scarlet-777-order") { path =>
      write(path, rows = 25000, rowGroupRows = 10000, allNull = false)
      val sql = "SELECT SUM(v), AVG(v), SUM(f), AVG(f), COUNT(*) FROM hits"
      val one = fusedAt(sql, path, threads = 1)
      sameBits(fusedAt(sql, path, threads = 2), one)
      sameBits(fusedAt(sql, path, threads = 4), one)
      sameBits(fusedAt(sql, path, threads = 8), one)
      cells(sql, path, columnar = false, threads = 1) shouldBe one
    }
  }

  it should "keep file order under filters that drop rows and whole chunks" in {
    withTempPath("scarlet-777-filter") { path =>
      write(path, rows = 25000, rowGroupRows = 10000, allNull = false)
      val rowFilter = "SELECT SUM(v), AVG(v), SUM(f), AVG(f) FROM hits WHERE id % 2 = 0"
      val one = fusedAt(rowFilter, path, threads = 1)
      sameBits(fusedAt(rowFilter, path, threads = 4), one)
      cells(rowFilter, path, columnar = false, threads = 1) shouldBe one
      val chunkFilter =
        "SELECT SUM(v), AVG(v), SUM(f), AVG(f) FROM hits WHERE id >= 20000"
      val oneTail = fusedAt(chunkFilter, path, threads = 1)
      sameBits(fusedAt(chunkFilter, path, threads = 4), oneTail)
      cells(chunkFilter, path, columnar = false, threads = 1) shouldBe oneTail
    }
  }

  it should "keep file order for empty and all-null inputs" in {
    withTempPath("scarlet-777-empty") { path =>
      write(path, rows = 100, rowGroupRows = 32, allNull = false)
      val sql = "SELECT SUM(v), AVG(v), SUM(f), AVG(f), COUNT(*) FROM hits WHERE id < 0"
      val one = fusedAt(sql, path, threads = 1)
      sameBits(fusedAt(sql, path, threads = 4), one)
      one shouldBe List(Vector(Cell.Null, Cell.Null, Cell.Null, Cell.Null, Cell.Int64(0L)))
    }
    withTempPath("scarlet-777-nulls") { path =>
      write(path, rows = 5000, rowGroupRows = 1000, allNull = true)
      val sql = "SELECT SUM(v), AVG(v), SUM(f), AVG(f), COUNT(*) FROM hits"
      val one = fusedAt(sql, path, threads = 1)
      sameBits(fusedAt(sql, path, threads = 4), one)
      one shouldBe List(Vector(Cell.Null, Cell.Null, Cell.Null, Cell.Null, Cell.Int64(5000L)))
    }
  }
