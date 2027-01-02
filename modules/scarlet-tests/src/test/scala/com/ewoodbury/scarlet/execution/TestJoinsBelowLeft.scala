package com.ewoodbury.scarlet.execution

import scala.util.Random

import org.scalatest.flatspec.AnyFlatSpec

/**
 * Inner joins move below a left join, and a left join whose right side must match becomes an inner
 * one. Every answer agrees with DuckDB, whatever order the joins are written in.
 */
class TestJoinsBelowLeft extends AnyFlatSpec with SpillCheck:

  private lazy val input = Map(
    "a" -> rowsOf(1500, 0),
    "b" -> rowsOf(700, 40),
    "c" -> rowsOf(300, 90),
    "e" -> rowsOf(60, 5),
  )

  private def check(sql: String): Unit =
    val wanted = DuckConformance.query(sql, input).toVector
    withClue(s"$sql in memory: ")(sameBag(inMemory(sql, input), wanted))
    withClue(s"$sql with files: ")(sameBag(spilled(sql, input, Tiny, 4)._1, wanted))

  "an inner join after a left join" should "keep the rows the left join did not match" in {
    check("select a.id, b.id from a left join b on a.id = b.id join c on a.id = c.id")
    check("select a.id, b.id, c.k from a left join b on a.k = b.k join e c on a.id = c.id")
    check(
      "select a.id, b.v, c.w, e.id from a left join b on a.id = b.id left join c on a.k = c.k " +
        "join e on a.id = e.id",
    )
  }

  it should "drop them when its key comes from the right side" in {
    check("select a.id, b.id, c.id from a left join b on a.id = b.id join c on b.id = c.id")
    check(
      "select a.id, c.id from a left join b on a.k = b.k join e c on b.id = c.id and a.hot = 7",
    )
    check("select a.id, c.k from a left join b on a.id = b.id join c on b.k = c.k and a.id = c.id")
  }

  "a condition after a left join" should "mean the same as in DuckDB" in {
    val from = "from a left join b on a.id = b.id join c on a.id = c.id where"
    Vector(
      "b.id is null",
      "b.id is not null",
      "b.k > 100",
      "b.k > 100 or b.k is null",
      "coalesce(b.k, 5) < 100",
      "b.k = a.k",
      "b.k < c.hot or a.id < 200",
      "not (b.k > 100)",
    ).foreach(where => check(s"select a.id, b.k, c.id $from $where"))
  }

  "a condition on a left join" should "only decide what matches" in {
    check(
      "select a.id, b.id from a left join b on a.id = b.id and b.k > 500 join c on a.id = c.id",
    )
  }

  private val names = Vector("a", "b", "c", "e")
  private val keys = Vector("id", "id", "id", "k")
  private val wheres = Vector(
    "%s.k > 300",
    "%s.k is null",
    "%s.id is not null",
    "%s.hot = 7",
    "coalesce(%s.k, 0) < 400",
    "(%s.b or %s.id is null)",
  )

  private def written(random: Random): String =
    def one(from: Vector[String]): String = random.shuffle(from).mkString("|").takeWhile(_ != '|')
    val order = random.shuffle(names)
    val joins = order.zipWithIndex.drop(1).map { (right, at) =>
      val left = one(order.take(at))
      val kind = one(Vector("join", "left join", "left join"))
      val key = one(keys)
      val more = random.nextInt(4) match
        case 0 => s" and $right.hot = $left.hot"
        case 1 => s" and $right.k > ${random.nextInt(600)}"
        case _ => ""
      s"$kind $right on $left.$key = $right.$key$more"
    }
    val where = Vector.fill(random.nextInt(3))(one(wheres).replace("%s", one(names)))
    val shown = names.map(name => s"$name.id as ${name}_id").mkString(", ")
    s"select $shown from ${order.take(1).mkString} ${joins.mkString(" ")}" +
      (if where.isEmpty then "" else where.mkString(" where ", " and ", ""))

  "a random chain of inner and left joins" should "agree with DuckDB" in {
    val random = new Random(20270102L)
    Vector.fill(150)(written(random)).foreach { sql =>
      val wanted = DuckConformance.query(sql, input).toVector
      withClue(s"$sql: ")(sameBag(inMemory(sql, input), wanted))
    }
  }
