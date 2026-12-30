#!/bin/sh
# Assignment 1338: standalone Spark 4.0 JVM UDF comparison harness.
#
# Spark was not installed on the host that produced the 1338 numbers, so this script
# was not run locally. It registers the same `risk` UDF shape as a JVM UDF, generates
# the same deterministic inputs with `range`, and times the UDF against the built-in
# expression equivalent. Requires Spark 4.0 (spark-shell on PATH) and JDK 17+.
set -eu

ROWS="${1:-1000000}"
ROUNDS="${2:-5}"

spark-shell <<SCALA
import org.apache.spark.sql.functions.{col, exp, lit, udf}
import scala.util.Random

val df = spark.range($ROWS).toDF("i")
val amount = (col("i") % 1000) * 1.37
val discount = (col("i") % 97) / 100.0

def risk(a: Double, d: Double): Double = a * (1.0 - d) + Math.exp(-d * 5.0)

spark.udf.register("risk", (a: Double, d: Double) => risk(a, d))

def timeIt(label: String, query: => org.apache.spark.sql.Dataset[org.apache.spark.sql.Row]): Unit = {
  for (_ <- 1 to 2) { query.count() }
  val samples = for (_ <- 1 to $ROUNDS) yield {
    val started = System.nanoTime()
    val rows = query.count()
    val ms = (System.nanoTime() - started).toDouble / 1e6
    println(s"SPARK1338 $label ms=\${"%.3f".format(ms)} rows=\$rows")
    ms
  }
  println(s"SPARK1338 $label medianMs=\${"%.3f".format(samples.sorted(samples.length / 2))}")
}

timeIt("builtin_risk", df.select((amount * (lit(1.0) - discount) + exp(-discount * 5.0)).as("score")))
timeIt("udf_risk", df.select(spark.udf.register("risk2", (a: Double, d: Double) => risk(a, d)).apply(amount, discount).as("score")))
SCALA
