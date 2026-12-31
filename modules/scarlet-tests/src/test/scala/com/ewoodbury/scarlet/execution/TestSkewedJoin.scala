package com.ewoodbury.scarlet.execution

import java.nio.file.{Files, Path}

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.columnar.internal.*
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{Reservation, WideColumns, WideInput}
import com.ewoodbury.scarlet.parquet.{ParquetReader, ParquetWriter}

/** Joins on a key that many rows of both sides have, which give far more rows than they read. */
class TestSkewedJoin extends AnyFlatSpec with SqlQueryCheck with SpillCheck:

  private lazy val dir = Files.createTempDirectory("scarlet-skewed-join")

  /** Every second row has one key, and every 13th has none. */
  private def table(rows: Int, prefix: String): Dataset[Row] =
    val hot = Array.tabulate(rows)(i => if i % 2 == 0 then 7 else i)
    val present = Array.tabulate(rows)(_ % 13 != 5)
    val columns = Vector(
      WideInput.nullableInts(s"${prefix}_int", hot, present),
      WideInput.nullableLongs(s"${prefix}_long", hot.map(_ * 5000000000L), present),
      WideInput.nullableInts(s"${prefix}_wide", hot.map(_ * 90001), present),
      WideInput.nullableStrings(s"${prefix}_text", hot.map(key => s"key $key"), present),
      WideInput.ints(s"${prefix}_two", Array.tabulate(rows)(i => if i % 2 == 0 then 1 else i % 3)),
      WideInput.ints(s"${prefix}_g", Array.tabulate(rows)(_ % 5)),
      WideInput.longs(s"${prefix}_v", Array.tabulate(rows)(i => i % 101L)),
    )
    val path: Path = dir.resolve(s"$prefix.parquet")
    ParquetWriter.write(DatasetPlans.ofColumns(columns, 1), path, rowGroupRows = 9000)
    Dataset.fromSource(ParquetReader.source(path, WideColumns(columns).fields))

  private lazy val input = Map("a" -> table(20000, "a"), "b" -> table(1500, "b"))

  override def afterAll(): Unit =
    Vector("a", "b").foreach(name => Files.deleteIfExists(dir.resolve(s"$name.parquet")))
    Files.deleteIfExists(dir)
    super.afterAll()

  private val queries: Vector[String] =
    Vector("int", "long", "wide", "text").flatMap { key =>
      Vector(
        s"select b_g, count(*) c, sum(a_v) v, min(b_v) m from a, b where a_$key = b_$key group by b_g order by b_g",
        s"select a_g, count(b_v) c, sum(b_v) v, count(*) n from a left join b on a_$key = b_$key group by a_g order by a_g",
      )
    } ++ Vector(
      "select a_g, count(*) c, sum(b_v) v from a, b where a_int = b_int and a_two = b_two group by a_g order by a_g",
      "select a_g, count(*) c, sum(b_v) v from a, b where a_int = b_int and a_v < b_v - 95 group by a_g order by a_g",
      "select b.b_g, count(*) c, sum(x.b_v) v from a, b, b x where a_long = b.b_long and b.b_v = x.b_v and a_v < 9 group by b.b_g order by b.b_g",
      "select a_v, b_v, a_g from a, b where a_int = b_int and a_v = 100 and b_v = 100 order by a_v, b_v, a_g",
    )

  "a join on a very common key" should "agree with DuckDB" in {
    queries.foreach { sql =>
      withClue(sql) {
        val found = inMemory(sql, input).toList
        found.isEmpty shouldBe false
        sameRows(found, DuckConformance.query(sql, input)) shouldBe true
      }
    }
  }

  it should "give the same rows through files" in {
    queries.foreach { sql =>
      withClue(sql) {
        val expected = inMemory(sql, input).toList
        sameRows(spilled(sql, input, Tiny)._1.toList, expected) shouldBe true
        sameRows(spilled(sql, input, Usual)._1.toList, expected) shouldBe true
      }
    }
  }

  private def probe(right: WideInput, left: WideInput): (JoinProbe, ColumnBatch) =
    val (rightRows, leftRows) = (WideColumns(Vector(right)), WideColumns(Vector(left)))
    val made = JoinProbe.of(
      Vector(WideBatch.encode(rightRows)),
      leftRows.fields,
      rightRows.fields,
      0,
      0,
      Vector.empty,
      Vector(0),
      Vector(0),
      new Reservation(None),
    )
    (made, WideBatch.encode(leftRows))

  "a batch that matches too many rows" should "be cut where the matches add up" in {
    val hot = Array.tabulate(4000)(i => if i % 4 == 0 then 7 else -i)
    val build = Array.tabulate(3000)(i => if i < 2000 then 7 else i)
    val kinds = Vector(
      probe(WideInput.ints("r", build), WideInput.ints("l", hot)),
      probe(
        WideInput.longs("r", build.map(_ * 5000000000L)),
        WideInput.longs("l", hot.map(_ * 5000000000L)),
      ),
      probe(WideInput.longs("r", build.map(_.toLong)), WideInput.longs("l", hot.map(_.toLong))),
      probe(
        WideInput.longs("r", build.map(_ * 90001L)),
        WideInput.longs("l", hot.map(_ * 90001L)),
      ),
      probe(
        WideInput.strings("r", build.map(_.toString)),
        WideInput.strings("l", hot.map(_.toString)),
      ),
    )
    kinds.foreach { (join, batch) =>
      val parts = join.parts(batch)
      parts.map(_._2).sum shouldBe batch.length
      parts.map(_._1) shouldBe parts.scanLeft(0)(_ + _._2).dropRight(1)
      val rows = parts.map((first, size) => join.run(ColumnBatches.copyRange(batch, first, size)))
      rows.map(_.length).sum shouldBe 2000000
      rows.size shouldBe 8
      all(rows.map(_.length.toLong)) should be <= JoinProbe.MostRows
    }
  }

  it should "stay whole when its matches are few" in {
    val (join, batch) = probe(
      WideInput.ints("r", Array.tabulate(3000)(i => if i < 2000 then 7 else i)),
      WideInput.ints("l", Array.tabulate(4000)(i => i + 100)),
    )
    join.parts(batch) shouldBe Vector((0, 4000))
  }
