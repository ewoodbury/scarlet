package com.ewoodbury.scarlet.parquet

import java.nio.file.{Files, Path}
import java.util.concurrent.atomic.AtomicReference

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{ScanBloom, WideInput}
import com.ewoodbury.scarlet.execution.ExecutionModuleSupport
import com.ewoodbury.scarlet.parquet.internal.ParquetReaderInternal

/**
 * Pins bloom-before-predicate decoding: a runtime bloom drops rows before pushed predicate columns
 * are decoded, a group the bloom empties decodes only the bloom key, and results match a
 * predicate-then-bloom scan across null keys, null predicate columns, string predicates,
 * disjunctions, and conjunctions evaluated one conjunct at a time.
 */
class TestParquetBloomBeforePredicate extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()

  private val schema = Vector(
    ColumnField("k", ColumnKind.Int32),
    ColumnField("s", ColumnKind.Utf8),
    ColumnField("v", ColumnKind.Int32),
    ColumnField("payload", ColumnKind.Int64),
  )

  private def bloomOf(keys: Int*): ScanBloom =
    val blocks = new Array[Long](8192)
    keys.foreach { key =>
      val hash = ScanBloom.mix64(key.toLong)
      val block = ScanBloom.blockIndex(hash, blocks.length - 1)
      blocks(block) = blocks(block) | ScanBloom.bitMask(hash)
    }
    new ScanBloom(ColumnKind.Int32, blocks)

  private def withFile(rows: Int, rowGroupRows: Int)(body: Path => Unit): Unit =
    val dir = Files.createTempDirectory("scarlet-bloom-before-predicate")
    val path = dir.resolve("data.parquet")
    try
      val ids = (0 until rows).toArray
      val present = Array.fill(rows)(true)
      present(4) = false
      val strings =
        ids.map(id => if id % 5 == 3 then "" else if id % 2 == 0 then "AIR" else "TRUCK")
      val stringPresent = ids.map(_ % 5 != 3)
      val data = DatasetPlans.ofColumns(
        Vector(
          WideInput.nullableInts("k", ids.map(_ + 1), present),
          WideInput
            .nullableStrings("s", strings, stringPresent),
          WideInput.ints("v", ids.map(_ % 10)),
          WideInput.longs("payload", ids.map(_.toLong * 10L)),
        ),
        1,
      )
      ParquetWriter.write(data, path, rowGroupRows = rowGroupRows)
      body(path)
    finally
      val _ = Files.deleteIfExists(path)
      val _ = Files.deleteIfExists(dir)

  private def read(
      path: Path,
      predicate: Option[TablePredicate],
      bloom: Option[ScanBloom],
      projection: Option[Vector[String]] = None,
  ): (Vector[Vector[Cell]], Vector[(Int, Int)]) =
    val seen = new AtomicReference[Vector[(Int, Int)]](Vector.empty)
    val batches = ParquetReaderInternal.openBatches(
      path,
      schema,
      projection,
      predicate,
      onDecode = (group, leaf) => {
        val _ = seen.updateAndGet(found => found :+ (group, leaf))
      },
      bloom = bloom,
      bloomColumn = bloom.map(_ => "k"),
    )
    try
      val rows = batches.toVector.flatMap { batch =>
        val columns = batch.map(_.toColumn)
        (0 until batch.headOption.map(_.length).getOrElse(0)).map(row => columns.map(_.cell(row)))
      }
      (rows, seen.get())
    finally batches.close()

  private val shipAir = TablePredicate.Compare("s", TableCompareOp.Eq, Cell.Utf8("AIR"))
  private val smallV = TablePredicate.Compare("v", TableCompareOp.Lt, Cell.Int32(4))

  "a runtime bloom with a pushed predicate" should "decode the bloom key before predicate columns" in {
    withFile(300, 100) { path =>
      val (_, decoded) = read(path, Some(shipAir), Some(bloomOf(150, 160)))
      decoded.nonEmpty shouldBe true
      decoded.groupBy(_._1).values.foreach(leaves => leaves.headOption.map(_._2) shouldBe Some(0))
    }
  }

  it should "decode only the bloom key when the bloom rejects every row of a group" in {
    withFile(300, 100) { path =>
      // Group 2 holds keys 201..300, none of them 151 or 161, and no null key.
      val (rows, decoded) = read(path, Some(shipAir), Some(bloomOf(151, 161)))
      decoded.filter(_._1 == 2).map(_._2) shouldBe Vector(0)
      decoded.filter(_._1 == 1).map(_._2) shouldBe Vector(0, 1, 2, 3)
      rows.map(_.headOption) shouldBe Vector(
        Some(Cell.Null),
        Some(Cell.Int32(151)),
        Some(Cell.Int32(161)),
      )
    }
  }

  it should "match predicate-only filtering intersected with the bloom, keeping null keys" in {
    withFile(300, 100) { path =>
      val bloom = bloomOf(5, 7, 150, 161, 250)
      val predicate = TablePredicate.And(
        TablePredicate
          .Or(shipAir, TablePredicate.Compare("s", TableCompareOp.Eq, Cell.Utf8("TRUCK"))),
        smallV,
      )
      val (withBloom, _) = read(path, Some(predicate), Some(bloom))
      val (predicateOnly, _) = read(path, Some(predicate), None)
      val (bloomOnly, _) = read(path, None, Some(bloom))
      val bloomKeys = bloomOnly.map(_.headOption).toSet
      withBloom shouldBe predicateOnly.filter(row => bloomKeys.contains(row.headOption))
      bloomKeys should contain(Some(Cell.Null))
    }
  }

  it should "keep rows whose predicate column is null only when the predicate does not reject them" in {
    withFile(300, 100) { path =>
      val notTruck = TablePredicate.Compare("s", TableCompareOp.Ne, Cell.Utf8("TRUCK"))
      val bloom = bloomOf(4, 5, 8, 9)
      val (withBloom, _) = read(path, Some(notTruck), Some(bloom))
      val (predicateOnly, _) = read(path, Some(notTruck), None)
      val (bloomOnly, _) = read(path, None, Some(bloom))
      val bloomKeys = bloomOnly.map(_.headOption).toSet
      withBloom shouldBe predicateOnly.filter(row => bloomKeys.contains(row.headOption))
    }
  }

  "a conjunction without a bloom" should "keep the same rows when evaluated conjunct by conjunct" in {
    withFile(300, 64) { path =>
      val predicate = TablePredicate.And(
        TablePredicate.And(smallV, shipAir),
        TablePredicate.Compare("v", TableCompareOp.Ge, Cell.Int32(2)),
      )
      val (rows, _) = read(path, Some(predicate), None, Some(Vector("k", "v", "s")))
      val expected = (0 until 300).filter { id =>
        val s = if id % 5 == 3 then None else Some(if id % 2 == 0 then "AIR" else "TRUCK")
        id % 10 < 4 && id % 10 >= 2 && s.contains("AIR")
      }
      rows.map(_.headOption) shouldBe expected
        .map(id => Some(if id == 4 then Cell.Null else Cell.Int32(id + 1)))
        .toVector
    }
  }

  it should "drop a group whose first conjunct rejects every row" in {
    withFile(120, 120) { path =>
      val predicate = TablePredicate.And(
        TablePredicate.Compare("v", TableCompareOp.Gt, Cell.Int32(100)),
        shipAir,
      )
      val (rows, _) = read(path, Some(predicate), None)
      rows shouldBe empty
    }
  }
