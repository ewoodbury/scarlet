package com.ewoodbury.scarlet.execution

import java.nio.file.{Files, Path}
import java.sql.{Connection, DriverManager, ResultSet}

import scala.util.Try

import com.ewoodbury.scarlet.api.{Column, Dataset}
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.core.{Cell, Row}
import com.ewoodbury.scarlet.parquet.{ParquetReader, ParquetWriter}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 1603, part `h2o`. The ten group-by questions and five join questions from the public
 * H2O.ai db-benchmark, on a fixed-seed generator. A refusal is a result. A different answer is
 * not.
 *
 * The published join text uses `USING`. That syntax is still #2229, so these joins use the same
 * keys with `ON`.
 */
object H2oWorkload:

  /** Same seed the published R generators pass to `set.seed`. */
  val Seed: Int = 108

  /**
   * One row past a batch of 131072. The assignment names 100000 for CI, and that size is a single
   * batch, so the check uses the next row.
   */
  val CiRows: Int = 131073

  /** Cluster size named by the assignment. Not the CI size. */
  val ClusterRows: Int = 10000000

  val Groups: Int = 100

  final case class Question(name: String, sql: String)

  final case class Report(
      rows: Vector[(String, String)],
      agreed: Vector[String],
      refused: Vector[String],
      differed: Vector[String],
  )

  def questions: Vector[Question] =
    Vector(
      Question("g1", "SELECT id1, sum(v1) AS v1 FROM x GROUP BY id1"),
      Question("g2", "SELECT id1, id2, sum(v1) AS v1 FROM x GROUP BY id1, id2"),
      Question("g3", "SELECT id3, sum(v1) AS v1, avg(v3) AS v3 FROM x GROUP BY id3"),
      Question(
        "g4",
        "SELECT id4, avg(v1) AS v1, avg(v2) AS v2, avg(v3) AS v3 FROM x GROUP BY id4",
      ),
      Question(
        "g5",
        "SELECT id6, sum(v1) AS v1, sum(v2) AS v2, sum(v3) AS v3 FROM x GROUP BY id6",
      ),
      Question(
        "g6",
        "SELECT id4, id5, quantile_cont(v3, 0.5) AS median_v3, stddev(v3) AS sd_v3 " +
          "FROM x GROUP BY id4, id5",
      ),
      Question("g7", "SELECT id3, max(v1) - min(v2) AS range_v1_v2 FROM x GROUP BY id3"),
      Question(
        "g8",
        "SELECT id6, v3 AS largest2_v3 FROM (" +
          "SELECT id6, v3, row_number() OVER (PARTITION BY id6 ORDER BY v3 DESC) AS order_v3 " +
          "FROM x WHERE v3 IS NOT NULL) sub_query WHERE order_v3 <= 2",
      ),
      Question(
        "g9",
        "SELECT id2, id4, pow(corr(v1, v2), 2) AS r2 FROM x GROUP BY id2, id4",
      ),
      Question(
        "g10",
        "SELECT id1, id2, id3, id4, id5, id6, sum(v3) AS v3, count(*) AS count " +
          "FROM x GROUP BY id1, id2, id3, id4, id5, id6",
      ),
      Question(
        "j1",
        "SELECT x.id1, x.id2, x.id3, x.id4, x.id5, x.id6, x.v1, " +
          "small.id4 AS small_id4, small.v2 FROM x JOIN small ON x.id1 = small.id1",
      ),
      Question(
        "j2",
        "SELECT x.id1, x.id2, x.id3, x.id4, x.id5, x.id6, x.v1, " +
          "medium.id1 AS medium_id1, medium.id4 AS medium_id4, medium.id5 AS medium_id5, " +
          "medium.v2 FROM x JOIN medium ON x.id2 = medium.id2",
      ),
      Question(
        "j3",
        "SELECT x.id1, x.id2, x.id3, x.id4, x.id5, x.id6, x.v1, " +
          "medium.id1 AS medium_id1, medium.id4 AS medium_id4, medium.id5 AS medium_id5, " +
          "medium.v2 FROM x LEFT JOIN medium ON x.id2 = medium.id2",
      ),
      Question(
        "j4",
        "SELECT x.id1, x.id2, x.id3, x.id4, x.id5, x.id6, x.v1, " +
          "medium.id1 AS medium_id1, medium.id2 AS medium_id2, medium.id4 AS medium_id4, " +
          "medium.v2 FROM x JOIN medium ON x.id5 = medium.id5",
      ),
      Question(
        "j5",
        "SELECT x.id1, x.id2, x.id3, x.id4, x.id5, x.id6, x.v1, " +
          "big.id1 AS big_id1, big.id2 AS big_id2, big.id4 AS big_id4, big.id5 AS big_id5, " +
          "big.id6 AS big_id6, big.v2 FROM x JOIN big ON x.id3 = big.id3",
      ),
      Question("e1", "SELECT id1, sum(v1) AS v1 FROM e GROUP BY id1"),
      Question("n1", "SELECT id1, sum(v1) AS v1 FROM n GROUP BY id1"),
    )

  /**
   * Group-by and join each have a table named `x`, with different columns, so they run separately.
   */
  def compare(rows: Int): Report =
    val group = runPhase(rows, joins = false)
    val join = runPhase(rows, joins = true)
    Report(
      rows = group.rows ++ join.rows,
      agreed = group.agreed ++ join.agreed,
      refused = group.refused ++ join.refused,
      differed = group.differed ++ join.differed,
    )

  private def runPhase(rows: Int, joins: Boolean): Report =
    val dir = Files.createTempDirectory(if joins then "h2o-join" else "h2o-group")
    try
      val random = new java.util.Random(Seed)
      val names =
        if joins then Vector("x", "small", "medium", "big") else Vector("x", "e", "n")
      val picked =
        if joins then questions.filter(_.name.startsWith("j"))
        else questions.filter(question => !question.name.startsWith("j"))
      if joins then writeJoins(dir, rows, random)
      else
        writeGroup(dir.resolve("x.parquet"), rows, Groups, random)
        writeEmpty(dir.resolve("e.parquet"))
        writeNulls(dir.resolve("n.parquet"))
      ask(dir, names, picked)
    finally deleteTree(dir)

  private def ask(dir: Path, names: Vector[String], picked: Vector[Question]): Report =
    val saved = EngineConfig.get
    EngineConfig.set(saved.copy(columnarExecution = true, spillEnabled = false))
    val connection = DriverManager.getConnection("jdbc:duckdb:")
    try
      val statement = connection.createStatement()
      // One thread adds each double in file order. The default pool sums one row group, then
      // adds those partials, and that is a different quotient: id0000000001 averages to
      // 49.4094285131579 in file order and to 49.40942851315789 from the three row groups.
      statement.execute("SET threads=1")
      names.foreach { name =>
        val path = dir.resolve(s"$name.parquet").toAbsolutePath.toString
        statement.execute(s"CREATE VIEW $name AS SELECT * FROM read_parquet('$path')")
      }
      val tables = names.map(name => name -> readTable(dir, name)).toMap
      val outcomes = picked.map(question => question.name -> one(question, tables, connection))
      Report(
        rows = outcomes,
        agreed = outcomes.collect { case (name, "agreed") => name },
        refused = outcomes.collect { case (name, status) if status.startsWith("refused") => name },
        differed = outcomes.collect {
          case (name, status) if status.startsWith("differed") =>
            name
        },
      )
    finally
      try connection.close()
      finally EngineConfig.set(saved)

  private def one(
      question: Question,
      tables: Map[String, Dataset[Row]],
      connection: Connection,
  ): String =
    Try(scarletRows(question.sql, tables)).fold(
      thrown =>
        thrown match
          case _: IllegalArgumentException =>
            val text = Option(thrown.getMessage).getOrElse("refused")
            s"refused: ${text.take(160)}"
          case other => throw other
      ,
      found =>
        val wanted = duckRows(connection, question.sql)
        if found == wanted then "agreed"
        else differ(found, wanted),
    )

  private def differ(found: Vector[String], wanted: Vector[String]): String =
    val mismatch = found.iterator
      .zip(wanted.iterator)
      .zipWithIndex
      .collectFirst {
        case ((left, right), at) if left != right =>
          s" at $at scarlet ${clip(left)} duck ${clip(right)}"
      }
    val sample = mismatch match
      case Some(text) => text
      case None =>
        val extra = found.drop(wanted.length).headOption
        val missing = wanted.drop(found.length).headOption
        extra.orElse(missing).fold("") { row =>
          val kind = if extra.isDefined then "extra" else "missing"
          s" $kind ${clip(row)}"
        }
    s"differed: scarlet ${found.size} duck ${wanted.size}$sample"

  private def clip(text: String): String =
    if text.length <= 160 then text else text.take(160)

  private def scarletRows(sql: String, tables: Map[String, Dataset[Row]]): Vector[String] =
    Sql.run(sql, tables) match
      case QueryResult.Rows(result) =>
        result
          .collect()
          .iterator
          .map(row => normalize(row.cells.map(cellText)))
          .toVector
          .sorted
      case QueryResult.Value(_, _) =>
        throw new IllegalStateException("expected rows, got a scalar")

  private def duckRows(connection: Connection, sql: String): Vector[String] =
    val result = connection.createStatement().executeQuery(sql)
    try readDuck(result).map(normalize).toVector.sorted
    finally result.close()

  private def readDuck(result: ResultSet): Iterator[Vector[String]] =
    val width = result.getMetaData.getColumnCount
    Iterator.continually(result).takeWhile(_.next()).map { row =>
      Vector.tabulate(width)(index => duckField(row, index + 1))
    }

  private def duckField(row: ResultSet, column: Int): String =
    val text = row.getString(column)
    if row.wasNull then "null" else text

  private def normalize(fields: Vector[String]): String =
    fields.map(norm).mkString("\t")

  private def norm(text: String): String =
    val trimmed = text.trim
    if trimmed.equalsIgnoreCase("null") then "null"
    else
      Try(java.lang.Double.parseDouble(trimmed)).toOption match
        case Some(value) if value.isFinite && math.abs(value) < 1e15 =>
          val nearest = math.rint(value)
          if math.abs(value - nearest) < 1e-9 then nearest.toLong.toString
          else java.lang.Double.toString(value)
        case _ => trimmed

  private def cellText(cell: Cell): String = cell match
    case Cell.Null => "null"
    case Cell.Int32(value) => value.toString
    case Cell.Int64(value) => value.toString
    case Cell.Float64(value) => java.lang.Double.toString(value)
    case Cell.Bool(value) => value.toString
    case Cell.Utf8(value) => value
    case Cell.Float32(value) => java.lang.Float.toString(value)
    case Cell.Date(days) => days.toString
    case Cell.Timestamp(micros) => micros.toString
    case Cell.Time(micros) => micros.toString
    case Cell.Binary(_) => "binary"
    case Cell.Uuid(msb, lsb) => s"$msb:$lsb"
    case Cell.Decimal(_, scale, unscaled) =>
      java.math.BigDecimal.valueOf(unscaled, scale).toPlainString
    case Cell.WideDecimal(_, scale, unscaled) =>
      new java.math.BigDecimal(unscaled, scale).toPlainString
    case Cell.Struct(row) => row.cells.map(cellText).mkString(",")
    case Cell.List(values) => values.map(cellText).mkString(",")
    case Cell.Map(entries) =>
      entries.map((key, item) => cellText(key) + ":" + cellText(item)).mkString(",")

  private def writeGroup(path: Path, rows: Int, groups: Int, random: java.util.Random): Unit =
    val span = math.max(1, rows / groups)
    val data = Dataset.fromColumns(
      Vector(
        Column.utf8("id1", padded(rows, groups, 3, random)),
        Column.utf8("id2", padded(rows, groups, 3, random)),
        Column.utf8("id3", padded(rows, span, 10, random)),
        Column.int32("id4", ints(rows, groups, random)),
        Column.int32("id5", ints(rows, groups, random)),
        Column.int32("id6", ints(rows, span, random)),
        Column.int32("v1", ints(rows, 5, random)),
        Column.int32("v2", ints(rows, 15, random)),
        Column.float64("v3", measures(rows, random)),
      ),
    )
    ParquetWriter.write(data, path)

  private def writeJoins(dir: Path, rows: Int, random: java.util.Random): Unit =
    val smallN = math.max(2, rows / 1000000)
    val mediumN = math.max(2, rows / 1000)
    val x1 = covered(rows, smallN, random)
    val x2 = covered(rows, mediumN, random)
    val x3 = covered(rows, rows, random)
    write(
      dir.resolve("x.parquet"),
      Vector(
        Column.int32("id1", x1),
        Column.int32("id2", x2),
        Column.int32("id3", x3),
        Column.utf8("id4", texts(x1)),
        Column.utf8("id5", texts(x2)),
        Column.utf8("id6", texts(x3)),
        Column.float64("v1", measures(rows, random)),
      ),
    )
    val s1 = covered(smallN, smallN, random)
    write(
      dir.resolve("small.parquet"),
      Vector(
        Column.int32("id1", s1),
        Column.utf8("id4", texts(s1)),
        Column.float64("v2", measures(smallN, random)),
      ),
    )
    val m1 = covered(mediumN, smallN, random)
    val m2 = covered(mediumN, mediumN, random)
    write(
      dir.resolve("medium.parquet"),
      Vector(
        Column.int32("id1", m1),
        Column.int32("id2", m2),
        Column.utf8("id4", texts(m1)),
        Column.utf8("id5", texts(m2)),
        Column.float64("v2", measures(mediumN, random)),
      ),
    )
    val b1 = covered(rows, smallN, random)
    val b2 = covered(rows, mediumN, random)
    val b3 = covered(rows, rows, random)
    write(
      dir.resolve("big.parquet"),
      Vector(
        Column.int32("id1", b1),
        Column.int32("id2", b2),
        Column.int32("id3", b3),
        Column.utf8("id4", texts(b1)),
        Column.utf8("id5", texts(b2)),
        Column.utf8("id6", texts(b3)),
        Column.float64("v2", measures(rows, random)),
      ),
    )

  private def write(
      path: Path,
      columns: Vector[Column],
  ): Unit =
    ParquetWriter.write(Dataset.fromColumns(columns), path)

  private def writeEmpty(path: Path): Unit =
    write(
      path,
      Vector(
        Column.int32("id1", Array.empty[Int]),
        Column.int32("v1", Array.empty[Int]),
      ),
    )

  private def writeNulls(path: Path): Unit =
    val ids = Array(1, 1, 1, 2, 2)
    val values = Array(0, 4, 0, 7, 0)
    val present = Array(true, true, false, true, false)
    write(
      path,
      Vector(
        Column.int32("id1", ids),
        Column.nullableInt32("v1", values, present),
      ),
    )

  private def padded(
      count: Int,
      domain: Int,
      width: Int,
      random: java.util.Random,
  ): Array[String] =
    Array.tabulate(count)(_ => "id" + zeroPad(random.nextInt(domain) + 1, width))

  private def zeroPad(value: Int, width: Int): String =
    val digits = value.toString
    val missing = width - digits.length
    if missing <= 0 then digits else ("0" * missing) + digits

  private def ints(count: Int, domain: Int, random: java.util.Random): Array[Int] =
    Array.tabulate(count)(_ => random.nextInt(domain) + 1)

  private def covered(count: Int, domain: Int, random: java.util.Random): Array[Int] =
    Array.tabulate(count)(index =>
      if index < domain then index + 1 else random.nextInt(domain) + 1,
    )

  private def texts(ids: Array[Int]): Array[String] =
    Array.tabulate(ids.length)(index => s"id${ids(index)}")

  private def measures(count: Int, random: java.util.Random): Array[Double] =
    Array.tabulate(count) { _ =>
      val raw = random.nextDouble() * 100.0
      math.rint(raw * 1000000.0) / 1000000.0
    }

  private def readTable(dir: Path, name: String): Dataset[Row] =
    Dataset.fromSource(ParquetReader.source(dir.resolve(s"$name.parquet")))

  private def deleteTree(root: Path): Unit =
    if Files.exists(root) then
      if Files.isDirectory(root) then
        val kids = Files.list(root)
        try kids.forEach(path => deleteTree(path))
        finally kids.close()
      val _ = Files.deleteIfExists(root)
