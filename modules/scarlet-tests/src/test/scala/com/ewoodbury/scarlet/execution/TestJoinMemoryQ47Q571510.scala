package com.ewoodbury.scarlet.execution

import java.nio.charset.StandardCharsets
import java.sql.{Connection, DriverManager}
import java.util.concurrent.TimeUnit

import scala.util.control.NonFatal

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.core.{MemoryLimitExceededException, Row}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 1510: the TPC-DS q47 and q57 out-of-memory errors from memory hunt 1500, reduced to
 * one generated case. Both queries self-join a grouped CTE on text keys and then filter on a `rn`
 * offset (`v1.rn = v1_lag.rn + 1`); the join materializes every pair sharing a key before the
 * offset filter runs, so a very common key exhausts the heap in
 * `LongHashJoin$BuildTable.writeIndicesDense`. The reduction below keeps that shape: two tables
 * whose `k` column is one value and whose `r` column runs 0..n-1. The run goes in a fresh child
 * JVM at `-Xmx256m`, where n = 4000 still dies with `OutOfMemoryError` on current main; n = 3500
 * answers correctly. A pass requires either the DuckDB answer or the named
 * `MemoryLimitExceededException`; an `OutOfMemoryError` or a wrong answer fails.
 */
object JoinMemoryProgram1510:

  def main(args: Array[String]): Unit =
    val n = args.headOption.map(_.toInt).getOrElse(4000)
    ExecutionModuleSupport.initialize()
    val input = Map("a" -> table(n), "b" -> table(n))
    try
      val out = Sql.run(
        "select count(*) as c from a, b where a.k = b.k and a.r = b.r + 1",
        input,
      ) match
        case QueryResult.Rows(found) => s"RESULT rows=${found.collect().toVector.length}"
        case QueryResult.Value(Some(value), _) => s"RESULT value=$value"
        case QueryResult.Value(None, _) => "RESULT value=none"
      println(out)
    catch
      case _: MemoryLimitExceededException =>
        println("MEMORY_LIMIT")
        System.exit(2)
      case failure: OutOfMemoryError =>
        println(s"OOM ${failure.getMessage}")
        System.exit(3)
      case NonFatal(failure) =>
        println(s"ERROR ${failure.getClass.getName}: ${failure.getMessage}")
        System.exit(1)

  private def table(n: Int): Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        WideInput.strings("k", Array.fill(n)("x")),
        WideInput.ints("r", Array.tabulate(n)(identity)),
      ),
      1,
    )

class TestJoinMemoryQ47Q571510 extends AnyFlatSpec with Matchers:

  private val n = 4000

  private def duckDbAnswer(): Long =
    Class.forName("org.duckdb.DuckDBDriver")
    val connection: Connection = DriverManager.getConnection("jdbc:duckdb:")
    try
      val statement = connection.createStatement()
      try
        val _ = statement.execute("create table a(k varchar, r integer)")
        val _ = statement.execute("create table b(k varchar, r integer)")
        val _ = statement.execute(
          s"insert into a select 'x', range from range($n)",
        )
        val _ = statement.execute(
          s"insert into b select 'x', range from range($n)",
        )
        val rs = statement.executeQuery(
          "select count(*) as c from a, b where a.k = b.k and a.r = b.r + 1",
        )
        try
          rs.next() shouldBe true
          rs.getLong(1)
        finally rs.close()
      finally statement.close()
    finally connection.close()

  "the common-key join with an rn offset" should "answer as DuckDB, or refuse with the memory limit" in {
    val expected = duckDbAnswer()
    expected shouldBe (n - 1).toLong
    val process = new ProcessBuilder(
      sys.props("java.home") + "/bin/java",
      "-Xmx256m",
      "-cp",
      sys.props("java.class.path"),
      "com.ewoodbury.scarlet.execution.JoinMemoryProgram1510",
      n.toString,
    ).redirectErrorStream(true).start()
    val finished = process.waitFor(60, TimeUnit.SECONDS)
    val output = new String(process.getInputStream.readAllBytes(), StandardCharsets.UTF_8)
    if !finished then
      process.destroyForcibly()
      fail(s"child JVM did not finish in 60 seconds:\n$output")
    val exit = process.exitValue()
    withClue(s"exit=$exit output:\n$output") {
      if exit == 0 then output should include(s"RESULT value=$expected")
      else if exit == 2 then output should include("MEMORY_LIMIT")
      else fail("child JVM failed: an OutOfMemoryError or a wrong answer must fail this test")
    }
  }
