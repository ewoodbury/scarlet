package com.ewoodbury.scarlet.execution

import java.nio.file.{Files, Path}

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.{Column as Values, Dataset}
import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.internal.Texts
import com.ewoodbury.scarlet.core.{ColumnField, ColumnKind, QueryOptions, Row}
import com.ewoodbury.scarlet.parquet.{ParquetReader, ParquetWriter}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/** Long texts of a small table are charged once, however many joined rows name them. */
class TestSharedTextMemory extends AnyFlatSpec with Matchers:

  private val MB = 1L << 20
  private val rows = 400000
  private val names = 2000

  private def written(name: String, columns: Vector[Values])(body: Path => Unit): Unit =
    val path = Files.createTempFile(name, ".parquet")
    try
      ParquetWriter.write(Dataset.fromColumns(columns), path, rowGroupRows = 50000)
      body(path)
    finally
      val _ = Files.deleteIfExists(path)

  private def table(path: Path, fields: ColumnField*): Dataset[Row] =
    Dataset.fromSource(ParquetReader.source(path, fields.toVector))

  "a join" should "not charge the texts of its right side again for each batch" in {
    ExecutionModuleSupport.initialize()
    // 4 MB of names. Charged for each batch of 4096 rows they would be 400 MB.
    val texts = Array.tabulate(names)(i => s"$i-" + "x" * 2000)
    written(
      "scarlet-big",
      Vector(Values.int64("k", Array.tabulate(rows)(i => (i % names).toLong))),
    ) { big =>
      written(
        "scarlet-small",
        Vector(Values.int64("id", Array.tabulate(names)(_.toLong)), Values.utf8("name", texts)),
      ) { small =>
        val tables = Map(
          "big" -> table(big, ColumnField("k", ColumnKind.Int64)),
          "small" -> table(
            small,
            ColumnField("id", ColumnKind.Int64),
            ColumnField("name", ColumnKind.Utf8),
          ),
        )
        StreamedJoin.resetRunsForTest()
        Sql.run("SELECT k, name FROM big JOIN small ON k = id", tables) match
          case QueryResult.Rows(found) =>
            found.collect(QueryOptions(memoryLimitBytes = Some(100 * MB))).size shouldBe rows
          case other => fail(s"not rows: $other")
        StreamedJoin.runsForTest should be > 0
      }
    }
  }

  "rows of batches with one dictionary" should "share its strings, in nested values too" in {
    val rows = 20000
    val bytes =
      Array.tabulate(rows)(i => (1000000 + i).toString + "-" * 13).mkString.getBytes("UTF-8")
    val texts = Texts.trusted(bytes, Array.tabulate(rows + 1)(_ * 20), rows, ascii = true)
    val present = Validity.allValid(rows)
    val column = DictUtf8Column.of(texts, Array.tabulate(rows)(identity), present, rows)
    val struct = new ColumnKind.Struct(Vector(ColumnField("s", ColumnKind.Utf8)))
    val list = new ColumnKind.List(ColumnKind.Utf8)
    val offsets = Array.tabulate(rows + 1)(identity)
    Vector[(ColumnKind, Column)](
      ColumnKind.Utf8 -> column,
      struct -> NestedColumn.struct(struct, Vector(column), present, rows),
      list -> NestedColumn.repeated(list, offsets, Vector(column), present, rows),
    ).foreach { (kind, values) =>
      val fields = Vector(ColumnField("v", kind))
      val batch = new ColumnBatch(Vector(values.logicalType), Vector(values), rows)
      val memory = new MemoryAccount(() => 0L, () => false, () => Some(1L << 30))
      ResultRows.scoped(memory) { result =>
        def added(): Long =
          val before = memory.usedBytes
          val found = result.of(fields, batch)
          found.size shouldBe rows
          memory.usedBytes - before
        val first = added()
        val second = added()
        // The second batch makes the strings that all later ones share.
        val third = added()
        withClue(s"$kind: $first, $second, $third") {
          second should be >= first
          third should be < first - rows * 50L
          added() shouldBe third
        }
      }
    }
  }
