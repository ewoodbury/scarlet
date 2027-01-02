package com.ewoodbury.scarlet.conformance

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}

import scala.jdk.CollectionConverters.*

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** Fast smoke test of the self-contained sqllogictest runner over two small folders. */
@SuppressWarnings(Array("org.wartremover.warts.All"))
final class TestDuckDbConformanceSmoke extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  private var tempRoot: Path = null

  override def beforeEach(): Unit =
    super.beforeEach()
    tempRoot = Files.createTempDirectory("scarlet-conformance-smoke")
    val alpha = Files.createDirectories(tempRoot.resolve("alpha"))
    val beta = Files.createDirectories(tempRoot.resolve("beta"))
    write(
      alpha.resolve("support.txt"),
      """set variable factor 3
        |""".stripMargin,
    )
    write(
      alpha.resolve("include_vars.test"),
      """# basic statements, errors, include, variables, loops, and hash results
        |statement ok
        |CREATE TABLE t(i INTEGER, s VARCHAR);
        |
        |statement ok
        |INSERT INTO t VALUES (1, 'a'), (2, ''), (NULL, 'c');
        |
        |query I
        |SELECT i FROM t ORDER BY i NULLS FIRST;
        |----
        |NULL
        |1
        |2
        |
        |query T
        |SELECT s FROM t WHERE i = 2;
        |----
        |(empty)
        |
        |query I rowsort
        |SELECT i FROM t WHERE i IS NOT NULL;
        |----
        |1
        |2
        |
        |query II nosort
        |SELECT i, s FROM t ORDER BY i NULLS FIRST;
        |----
        |NULL	c
        |1	a
        |2	(empty)
        |
        |statement error
        |SELECT unknown_column FROM t;
        |----
        |
        |include support.txt
        |
        |query I rowsort
        |SELECT i * {factor} FROM t WHERE i IS NOT NULL;
        |----
        |3
        |6
        |
        |foreach y 2 3
        |query I
        |SELECT i * {y} FROM t WHERE i = 1;
        |----
        |{y}
        |
        |endloop
        |
        |query I
        |SELECT i FROM t WHERE i IS NOT NULL ORDER BY i;
        |----
        |2 values hashing to 6ddb4095eb719e2a9f0a3f95677d24e0
        |""".stripMargin,
    )
    write(
      alpha.resolve("dml_and_modes.test"),
      """# data-modifying CTE, mode skip/unskip, valuesort, statement maybe, halt
        |statement ok
        |CREATE TABLE t(i INTEGER, s VARCHAR);
        |
        |statement ok
        |INSERT INTO t VALUES (1, 'a'), (2, ''), (NULL, 'c');
        |
        |query I
        |WITH ins AS (INSERT INTO t VALUES (3, 'z') RETURNING i)
        |SELECT * FROM ins;
        |----
        |3
        |
        |query I
        |SELECT count(*) FROM t;
        |----
        |4
        |
        |mode skip flaky
        |
        |query I
        |SELECT count(*) FROM t;
        |----
        |4
        |
        |mode unskip
        |
        |query I valuesort
        |SELECT i FROM t WHERE i IS NOT NULL;
        |----
        |1
        |2
        |3
        |
        |statement maybe
        |SELECT * FROM t;
        |
        |halt
        |
        |query I
        |SELECT count(*) FROM t;
        |----
        |999
        |""".stripMargin,
    )
    write(
      alpha.resolve("require_missing.test"),
      """require tpch
        |
        |query I
        |SELECT 1;
        |----
        |1
        |""".stripMargin,
    )
    write(
      beta.resolve("features.test"),
      """# typed rendering for decimal, timestamp and list values
        |statement ok
        |CREATE TABLE vals(d DECIMAL(10, 2), ts TIMESTAMP, l INTEGER[]);
        |
        |statement ok
        |INSERT INTO vals VALUES
        |  (1.50, TIMESTAMP '2024-01-02 03:04:05.120000', [1, NULL, 3]);
        |
        |query TTT
        |SELECT d, ts, l FROM vals;
        |----
        |1.50	2024-01-02 03:04:05.12	[1, NULL, 3]
        |
        |query I
        |SELECT count(*) FROM vals;
        |----
        |1
        |
        |skipif duckdb
        |query I
        |SELECT count(*) FROM vals;
        |----
        |999
        |
        |onlyif duckdb
        |query I
        |SELECT count(*) FROM vals;
        |----
        |1
        |
        |concurrentloop k 0 2
        |query I
        |SELECT count(*) FROM vals WHERE d > {k};
        |----
        |1
        |
        |endloop
        |""".stripMargin,
    )
    write(
      beta.resolve("sort_and_labels.test"),
      """statement ok
        |CREATE TABLE nums(i INTEGER);
        |
        |statement ok
        |INSERT INTO nums VALUES (2), (1);
        |
        |query I valuesort
        |SELECT i FROM nums;
        |----
        |1
        |2
        |
        |query I nosort lbl
        |SELECT i FROM nums;
        |----
        |
        |query I nosort lbl
        |SELECT i FROM nums;
        |----
        |
        |reset label lbl
        |
        |query I
        |SELECT count(*) FROM nums;
        |----
        |2
        |""".stripMargin,
    )

  override def afterEach(): Unit =
    if tempRoot != null then deleteTree(tempRoot)
    super.afterEach()

  private def write(path: Path, text: String): Unit =
    val _ = Files.writeString(path, text, StandardCharsets.UTF_8)

  "the conformance runner" should "run two small folders in smoke time" in {
    val out = tempRoot.resolve("smoke.tsv")
    val summary = tempRoot.resolve("smoke.summary.tsv")
    val before = System.nanoTime()
    val results = DuckDbConformance.run(
      DuckDbConformance.Config(
        corpusRoot = tempRoot,
        repoRoot = tempRoot,
        folders = Vector("alpha", "beta"),
        out = out,
        summaryOut = Some(summary),
      ),
    )
    val elapsedMs = (System.nanoTime() - before) / 1000000.0
    elapsedMs should be < 30000.0

    val byFolder = results.map(row => row.folder -> row).toMap
    val alpha = byFolder("alpha")
    val lines = Files.readAllLines(out, StandardCharsets.UTF_8).asScala.toVector
    val text = lines.mkString("\n")
    alpha.files shouldBe 3
    withClue(text) { alpha.differs shouldBe 0 }
    withClue(text) { alpha.harnessErrors shouldBe 0 }
    withClue(text) { alpha.refused shouldBe 0 }
    withClue(text) { alpha.skipped shouldBe 7 }
    withClue(text) { alpha.agrees shouldBe 12 }

    val beta = byFolder("beta")
    beta.files shouldBe 2
    withClue(text) { beta.differs shouldBe 0 }
    withClue(text) { beta.harnessErrors shouldBe 0 }
    withClue(text) { beta.refused shouldBe 0 }
    withClue(text) { beta.skipped shouldBe 5 }
    withClue(text) { beta.agrees shouldBe 9 }

    lines.size shouldBe alpha.records + beta.records
    text should include("mode skip flaky")
    text should include("require tpch")
    text should include("needs write support")
    text should include("skipif duckdb")
    val summaryLines = Files.readAllLines(summary, StandardCharsets.UTF_8).asScala.toVector
    summaryLines.headOption shouldBe Some(
      "folder\tfiles\trecords\tagrees\trefused\tdiffers\tskipped\tharness-error",
    )
    summaryLines.size shouldBe 3
  }

  private def deleteTree(path: Path): Unit =
    val walk = Files.walk(path)
    try
      walk
        .iterator()
        .asScala
        .toVector
        .sortBy(_.getNameCount)
        .reverse
        .foreach(item => Files.deleteIfExists(item))
    finally walk.close()
