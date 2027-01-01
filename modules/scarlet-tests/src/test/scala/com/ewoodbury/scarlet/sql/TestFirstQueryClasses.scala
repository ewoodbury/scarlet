package com.ewoodbury.scarlet.sql

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths}

import scala.jdk.CollectionConverters.*

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.sql.internal.Preload

/** The first query of a new process. [[TestFirstQueryClasses]] counts the classes it loads. */
object FirstQueryProgram:

  def main(args: Array[String]): Unit =
    val table = Dataset.fromColumns(
      Vector(
        Column.int32("k", Array(1, 2, 1)),
        Column.int32("v", Array(1, 2, 3)),
      ),
    )
    val result = Sql.run("select k, count(*) as c from t group by k order by k", Map("t" -> table))
    val rows = result match
      case QueryResult.Rows(rows) => rows.collect().size
      case _ => 0
    println(s"FIRST_QUERY rows=$rows")

/**
 * Holds down what a new process loads for a plain query, since loading classes is most of the time
 * of its first query. The counts depend on the code and not on the speed of the machine.
 */
class TestFirstQueryClasses extends AnyFlatSpec with Matchers:

  private val Own = "com.ewoodbury.scarlet."

  /** Names of the classes a new process loads. A class made for a lambda has a slash in it. */
  private def loaded(preload: Boolean): Vector[String] =
    val log = Files.createTempFile("scarlet-first-query", ".log")
    try
      val process = new ProcessBuilder(
        Paths.get(sys.props("java.home"), "bin", "java").toString,
        "-Xmx512m",
        s"-D${Preload.Property}=$preload",
        s"-Xlog:class+load:file=$log:none",
        "-cp",
        sys.props("java.class.path"),
        "com.ewoodbury.scarlet.sql.FirstQueryProgram",
      ).redirectErrorStream(true).start()
      val output = new String(process.getInputStream.readAllBytes(), StandardCharsets.UTF_8)
      withClue(output) {
        process.waitFor() shouldBe 0
        output should include("FIRST_QUERY rows=2")
      }
      names(log)
    finally
      val _ = Files.deleteIfExists(log)

  private def names(log: Path): Vector[String] =
    Files
      .readAllLines(log)
      .asScala
      .toVector
      .flatMap(_.split(" ").headOption)
      .filter(_.startsWith(Own))
      .filterNot(_.startsWith(Own + "sql.FirstQueryProgram"))

  "a plain first query" should "load few classes" in {
    // A plain group-by still verifies against join/window/spill code (Executor, PhysicalPlanner),
    // so class names cannot be forbidden; the counts below are the guard.
    val all = loaded(preload = false)
    val (lambdas, named) = all.partition(_.contains("/"))
    info(s"${named.size} classes and ${lambdas.size} lambdas")
    withClue(named.sorted.mkString("\n")) { named.size should be <= 640 }
    withClue(lambdas.map(_.takeWhile(_ != '/')).sorted.mkString("\n")) {
      lambdas.size should be <= 580
    }
  }

  "the class list" should "name classes that exist and cover a plain query" in {
    val listed = Preload.names().toVector
    val loader = getClass.getClassLoader
    val missing = listed.filterNot { name =>
      try
        val _ = Class.forName(name, false, loader)
        true
      catch case _: ClassNotFoundException => false
    }
    val hint = "docs/STARTUP.md tells how to write first-query.txt again"
    // Some drift is harmless: a wrong name is skipped, and a class that is not listed loads later.
    withClue(s"$hint; missing: $missing") { missing.size should be <= listed.size / 10 }
    val needed = loaded(preload = false).filterNot(_.contains("/")).distinct
    val absent = needed.filterNot(listed.toSet)
    withClue(s"$hint; not listed: $absent") { absent.size should be <= needed.size / 5 }
  }

  "a process that loads classes ahead" should "return the same rows" in {
    loaded(preload = true).size should be > 100
  }
