package com.ewoodbury.scarlet.execution

import java.sql.{DriverManager, ResultSet, Statement}
import java.util.Locale

import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.WideInput
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Assignment 1519: an equality whose sides each read one input is a join key, including
 * `a.r = b.r + 1`. Plain column keys stay on the plan they have today. Outer `WHERE` stays a
 * filter. Compared with DuckDB, including a random set of at least 5,000 such joins.
 */
final class TestComputedJoinKeys1519 extends AnyFlatSpec with SqlBatch with SqlQueryCheck:

  private val input: Map[String, Dataset[Row]] = Map(
    "a" -> packed(
      (1, Some(1), Some(1), "x", Some(1L)),
      (2, Some(1), Some(2), "x", Some(2L)),
      (3, Some(1), Some(3), "y", Some(3L)),
      (4, None, Some(1), "x", Some(1L)),
      (5, Some(2), Some(1), "x", Some(9L)),
    ),
    "b" -> packed(
      (10, Some(1), Some(0), "x", Some(0L)),
      (11, Some(1), Some(1), "x", Some(1L)),
      (12, Some(1), Some(2), "y", Some(1L)),
      (13, None, Some(0), "x", Some(0L)),
      (14, Some(9), Some(0), "z", Some(0L)),
    ),
    "c" -> packed(
      (20, Some(1), Some(2), "x", Some(2L)),
      (21, Some(1), Some(3), "x", Some(3L)),
      (22, Some(1), Some(4), "y", Some(4L)),
      (23, Some(2), Some(2), "x", Some(2L)),
    ),
    "e" -> packed(),
    "one" -> packed((1, Some(1), Some(5), "x", Some(4L))),
    "other" -> packed((2, Some(1), Some(4), "x", Some(4L))),
    "da" -> decimals(2, (1, 1, 1, 100L), (2, 1, 2, 250L), (3, 1, 3, 100L)),
    "db" -> decimals(1, (10, 1, 0, 10L), (11, 1, 1, 25L), (12, 1, 2, 10L)),
    "oa" -> packed(
      (1, Some(Int.MaxValue), Some(0), "x", Some(0L)),
      (2, Some(1), Some(0), "x", Some(0L)),
    ),
    "ob" -> packed(
      (10, Some(Int.MinValue), Some(0), "x", Some(0L)),
      (11, Some(2), Some(0), "x", Some(0L)),
    ),
  )

  "a comma join on a key and an offset" should "agree with DuckDB" in {
    val _ = duckPaths(
      "select a.id, b.id from a, b where a.k = b.k and a.r = b.r + 1 order by a.id, b.id",
      input,
    )
  }

  "an explicit join on a key and an offset" should "agree with DuckDB" in {
    val _ = duckPaths(
      "select a.id, b.id from a join b on a.k = b.k and a.r = b.r + 1 order by a.id, b.id",
      input,
    )
  }

  "a left join on a key and an offset" should "agree with DuckDB" in {
    val _ = duckPaths(
      "select a.id, b.id from a left join b on a.k = b.k and a.r = b.r + 1 " +
        "order by a.id nulls last, b.id nulls last",
      input,
    )
  }

  "a right join on a key and an offset" should "agree with DuckDB" in {
    val _ = duckPaths(
      "select a.id, b.id from a right join b on a.k = b.k and a.r = b.r + 1 " +
        "order by a.id nulls last, b.id nulls last",
      input,
    )
  }

  "a full join on a key and an offset" should "agree with DuckDB" in {
    val _ = duckPaths(
      "select a.id, b.id from a full join b on a.k = b.k and a.r = b.r + 1 " +
        "order by a.id nulls last, b.id nulls last",
      input,
    )
  }

  "a semi join on a key and an offset" should "agree with DuckDB" in {
    val _ = duckPaths(
      "select a.id from a where exists (select 1 from b where a.k = b.k and a.r = b.r + 1) " +
        "order by a.id",
      input,
    )
  }

  "an anti join on a key and an offset" should "agree with DuckDB" in {
    val _ = duckPaths(
      "select a.id from a where not exists (select 1 from b where a.k = b.k and a.r = b.r + 1) " +
        "order by a.id",
      input,
    )
  }

  "a where offset on a left join" should "not be a key and agree with DuckDB" in {
    val _ = duckPaths(
      "select a.id, b.id from a left join b on a.k = b.k where a.r = b.r + 1 " +
        "order by a.id nulls last, b.id nulls last",
      input,
    )
  }

  "a three-way comma join on text and an rn offset" should "agree with DuckDB" in {
    val _ = duckPaths(
      "select a.id, b.id, c.id from a, b, c where a.s = b.s and a.s = c.s " +
        "and a.r = b.r + 1 and a.r = c.r - 1 order by a.id, b.id, c.id",
      input,
    )
  }

  "null keys" should "not match an offset" in {
    val _ = duckPaths(
      "select a.id, b.id from a, b where a.k = b.k and a.r = b.r + 1 and a.id = 4",
      input,
    )
  }

  "an empty input" should "agree with DuckDB" in {
    val _ = duckPaths(
      "select a.id, e.id from a join e on a.k = e.k and a.r = e.r + 1 order by a.id",
      input,
    )
  }

  "one row" should "agree with DuckDB" in {
    val _ = duckPaths(
      "select one.id, other.id from one join other on one.k = other.k and one.r = other.r + 1",
      input,
    )
  }

  "an int equal to a bigint plus one" should "agree with DuckDB" in {
    val _ = duckPaths(
      "select a.id, b.id from a join b on a.k = b.k and a.r = b.g + 1 order by a.id, b.id",
      input,
    )
  }

  "decimals of different scales" should "stay a filter and agree with DuckDB" in {
    val _ = duckPaths(
      "select da.id, db.id from da, db where da.k = db.k and da.r = db.r + 1 and da.d = db.d " +
        "order by da.id, db.id",
      input,
    )
  }

  "overflow of a computed key" should "match the same addition computed beside the join" in {
    val direct = "select oa.id, ob.id from oa join ob on oa.k + 1 = ob.k order by oa.id, ob.id"
    val beside =
      "select oa.id, ob.id from (select id, k + 1 as k from oa) oa join ob on oa.k = ob.k " +
        "order by oa.id, ob.id"
    attempt(direct) match
      case Right(_) =>
        val (joined, _) = samePaths(direct, input)
        val (added, _) = samePaths(beside, input)
        joined shouldBe added
      case Left(message) =>
        val missed = Left[String, List[Vector[Cell]]](message)
        attempt(beside) shouldBe missed
  }

  "a plain equi join" should "plan without a computed key" in {
    val plain = rows("select a.k from a join b on a.k = b.k", input, optimize = true)._2
    val computed =
      rows("select a.k from a join b on a.k = b.k and a.r = b.r + 1", input, optimize = true)._2
    plain.contains("WideCompute") shouldBe false
    plain.contains("\u200b") shouldBe false
    computed should not be plain
  }

  "many computed joins" should "agree with one DuckDB connection" in {
    val random = new scala.util.Random(1519)
    val sets = Vector.tabulate(51)(index => generated(random, index))
    Class.forName("org.duckdb.DuckDBDriver")
    val connection = DriverManager.getConnection("jdbc:duckdb:")
    try
      val statement = connection.createStatement()
      try
        val compared = sets.foldLeft(0) { (count, set) =>
          load(statement, "a", set._1)
          load(statement, "b", set._2)
          load(statement, "c", set._3)
          val tables = Map("a" -> dataset(set._1), "b" -> dataset(set._2), "c" -> dataset(set._3))
          offsets.foldLeft(count) { (soFar, offset) =>
            forms(offset).foldLeft(soFar) { (seen, sql) =>
              val found = scarletRows(sql, tables)
              val expected = duckRows(statement, sql)
              withClue(s"$sql\nscarlet=$found\nduck=$expected\n") {
                found shouldBe expected
              }
              seen + 1
            }
          }
        }
        compared should be >= 5000
      finally statement.close()
    finally connection.close()
  }

  private val offsets: List[Int] = List(-1, 0, 1, 2)

  private def forms(offset: Int): List[String] =
    val d = offset.toString
    List(
      s"select a.id, b.id from a, b where a.k = b.k and a.r = b.r + $d",
      s"select a.id, b.id from a join b on a.k = b.k and a.r = b.r + $d",
      s"select a.id, b.id from a left join b on a.k = b.k and a.r = b.r + $d",
      s"select a.id, b.id from a right join b on a.k = b.k and a.r = b.r + $d",
      s"select a.id, b.id from a full join b on a.k = b.k and a.r = b.r + $d",
      s"select a.id from a where exists (select 1 from b where a.k = b.k and a.r = b.r + $d)",
      s"select a.id from a where not exists (select 1 from b where a.k = b.k and a.r = b.r + $d)",
      s"select a.id, b.id from a join b on a.r = b.r + $d",
      s"select a.id, b.id from a left join b on a.r = b.r + $d",
      s"select a.id, b.id from a right join b on a.r = b.r + $d",
      s"select a.id, b.id from a full join b on a.r = b.r + $d",
      s"select a.id, b.id from a, b where a.s = b.s and a.r = b.r + $d",
      s"select a.id, b.id from a join b on a.s = b.s and a.r = b.r + $d",
      s"select a.id, b.id from a left join b on a.s = b.s and a.r = b.r + $d",
      s"select a.id, b.id from a join b on a.k = b.k and a.s = b.s and a.r = b.r + $d",
      s"select a.id, b.id from a left join b on a.k = b.k where a.r = b.r + $d",
      s"select a.id, b.id from a join b on a.k = b.k and a.r = b.k + $d",
      s"select a.id, b.id from a join b on a.k = b.k and a.r + $d = b.r",
      s"select a.id, b.id from a join b on a.k = b.k and a.r = b.g + $d",
      s"select count(*) from a, b where a.k = b.k and a.r = b.r + $d",
      s"select a.id, b.id, c.id from a, b, c where a.s = b.s and a.s = c.s and a.r = b.r + $d " +
        s"and a.r = c.r - $d",
      s"select a.id from a where exists (select 1 from b where a.s = b.s and a.r = b.r + $d)",
      s"select a.id from a where not exists (select 1 from b where a.s = b.s and a.r = b.r + $d)",
      s"select a.r, b.r from a join b on a.k = b.k and a.r = b.r + $d",
      s"select a.id, b.id from a left join b on a.k = b.k and a.r + $d = b.r + $d",
    )

  private def generated(
      random: scala.util.Random,
      index: Int,
  ): (Vector[GenRow], Vector[GenRow], Vector[GenRow]) =
    val width = index % 7
    (
      sample(random, width, index % 5 == 0),
      sample(random, width, false),
      sample(random, width, false),
    )

  private def sample(random: scala.util.Random, width: Int, sameText: Boolean): Vector[GenRow] =
    Vector.tabulate(width) { at =>
      val text = if sameText || random.nextInt(3) == 0 then "x" else "y"
      val key = if random.nextInt(5) == 0 then None else Some(random.nextInt(3))
      val rn = if random.nextInt(6) == 0 then None else Some(random.nextInt(5))
      val big = rn.map(value => if random.nextInt(4) == 0 then value.toLong + 1 else value.toLong)
      GenRow(at + 1, key, rn, text, big)
    }

  private def load(statement: Statement, name: String, found: Vector[GenRow]): Unit =
    val _ = statement.execute(s"drop table if exists $name")
    val _ = statement.execute(
      s"create table $name(id integer, k integer, r integer, s varchar, g bigint)",
    )
    found.foreach { row =>
      val _ = statement.execute(
        s"insert into $name values (${row.id}, ${sqlInt(row.k)}, ${sqlInt(row.r)}, " +
          s"'${row.s}', ${sqlLong(row.g)})",
      )
    }

  private def scarletRows(sql: String, tables: Map[String, Dataset[Row]]): Vector[String] =
    Sql.run(sql, tables) match
      case QueryResult.Rows(result) =>
        result.collect().toVector.map(row => row.cells.map(showCell).mkString(",")).sorted
      case QueryResult.Value(Some(value), _) => Vector(value.toString)
      case QueryResult.Value(None, _) => Vector("null")

  private def duckRows(statement: Statement, sql: String): Vector[String] =
    val rs = statement.executeQuery(sql)
    try
      val count = rs.getMetaData.getColumnCount
      def read(acc: List[String]): List[String] =
        if !rs.next() then acc
        else read((1 to count).map(at => jdbcCell(rs, at)).mkString(",") :: acc)
      read(Nil).reverse.toVector.sorted
    finally rs.close()

  private def jdbcCell(rs: ResultSet, ordinal: Int): String =
    if rs.getObject(ordinal) == null then "null"
    else
      val kind = rs.getMetaData.getColumnTypeName(ordinal).toLowerCase(Locale.ROOT)
      if kind.contains("char") || kind.contains("string") || kind.contains("text") then
        "s:" + rs.getString(ordinal)
      else new java.math.BigDecimal(rs.getString(ordinal)).stripTrailingZeros.toPlainString

  private def showCell(cell: Cell): String = cell match
    case Cell.Null => "null"
    case Cell.Int32(value) => value.toString
    case Cell.Int64(value) => value.toString
    case Cell.Utf8(value) => "s:" + value
    case Cell.Bool(value) => if value then "true" else "false"
    case Cell.Float64(value) => java.lang.Double.toString(value)
    case Cell.Float32(value) => java.lang.Float.toString(value)
    case Cell.Date(days) => days.toString
    case Cell.Timestamp(micros) => micros.toString
    case Cell.Time(micros) => micros.toString
    case Cell.Decimal(_, scale, unscaled) =>
      java.math.BigDecimal.valueOf(unscaled, scale).stripTrailingZeros.toPlainString
    case Cell.WideDecimal(_, scale, unscaled) =>
      new java.math.BigDecimal(unscaled, scale).stripTrailingZeros.toPlainString
    case Cell.Binary(_) => "binary"
    case Cell.Uuid(msb, lsb) => s"$msb/$lsb"
    case Cell.Struct(_) => "struct"
    case Cell.List(_) => "list"
    case Cell.Map(_) => "map"

  private def attempt(sql: String): Either[String, List[Vector[Cell]]] =
    try Right[String, List[Vector[Cell]]](rows(sql, input, optimize = true)._1)
    catch
      case failure: IllegalArgumentException =>
        Left[String, List[Vector[Cell]]](failure.getMessage)

  private def packed(
      fields: (Int, Option[Int], Option[Int], String, Option[Long])*,
  ): Dataset[Row] =
    dataset(fields.toVector.map { (id, key, rn, text, big) => GenRow(id, key, rn, text, big) })

  private def dataset(found: Vector[GenRow]): Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", found.map(_.id).toArray),
        intColumn("k", found)(_.k),
        intColumn("r", found)(_.r),
        WideInput.strings("s", found.map(_.s).toArray),
        longColumn("g", found)(_.g),
      ),
      1,
    )

  private def intColumn(name: String, found: Vector[GenRow])(
      pick: GenRow => Option[Int],
  ): WideInput =
    val values = found.map(row => pick(row).getOrElse(0)).toArray
    val present = found.map(row => pick(row).isDefined).toArray
    if present.forall(identity) then WideInput.ints(name, values)
    else WideInput.nullableInts(name, values, present)

  private def longColumn(
      name: String,
      found: Vector[GenRow],
  )(pick: GenRow => Option[Long]): WideInput =
    val values = found.map(row => pick(row).getOrElse(0L)).toArray
    val present = found.map(row => pick(row).isDefined).toArray
    if present.forall(identity) then WideInput.longs(name, values)
    else WideInput.nullableLongs(name, values, present)

  private def decimals(scale: Int, fields: (Int, Int, Int, Long)*): Dataset[Row] =
    DatasetPlans.ofColumns(
      Vector(
        WideInput.ints("id", fields.map(_._1).toArray),
        WideInput.ints("k", fields.map(_._2).toArray),
        WideInput.ints("r", fields.map(_._3).toArray),
        WideInput.decimals("d", 10, scale, fields.map(_._4).toArray),
      ),
      1,
    )

  private def sqlInt(value: Option[Int]): String = value.fold("null")(_.toString)

  private def sqlLong(value: Option[Long]): String = value.fold("null")(_.toString)

  private final case class GenRow(
      id: Int,
      k: Option[Int],
      r: Option[Int],
      s: String,
      g: Option[Long],
  )
