package com.ewoodbury.scarlet.sql.internal

import net.sf.jsqlparser.parser.CCJSqlParserUtil
import net.sf.jsqlparser.statement.select.Select
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.internal.{WideFields, WideInput}
import com.ewoodbury.scarlet.execution.SqlFixtures

/** Which rows and columns of a `WITH` table are kept for all of its uses. */
class TestSqlWithNeeds extends AnyFlatSpec with Matchers:

  private def rows = SqlFixtures.columns(
    WideInput.ints("yr", Array(2000, 2001, 2002, 2003)),
    WideInput.strings("kind", Array("a", "b", "c", "a")),
    WideInput.longs("n", Array(-1L, 0L, 1L, 2L)),
  )

  private def narrowed(sql: String) =
    CCJSqlParserUtil.parse(s"with t as (select yr, kind, n from s) $sql") match
      case select: Select =>
        SqlWithNeeds.narrowed(rows, select.getWithItemsList.get(0), select)
      case _ => fail("not a select")

  /** How many of the four rows are kept for the uses in `sql`. */
  private def kept(sql: String): Long = narrowed(sql).count()

  /** The names of the columns that are kept for the uses in `sql`. */
  private def columns(sql: String): String =
    WideFields.known(narrowed(sql).plan).fold("")(_.map(_.name).mkString(" "))

  "a WITH table" should "keep the constants that its uses hold" in {
    kept("select * from t a, t b where a.yr = 2001 and b.yr = 2001+1") shouldBe 2L
    kept("select * from t a join t b on a.n = b.n where a.yr = 2001 and 2003 = b.yr") shouldBe 2L
    kept("select * from t a, t b where a.kind = 'a' and b.kind in ('a', 'b')") shouldBe 3L
    kept("select * from t a, T b where a.n = -1 and b.\"N\" = 2") shouldBe 2L
    kept("select * from t where yr = 2000 union all select * from t where yr = 2001") shouldBe 2L
    kept("select * from (select * from t where yr = 2000) x, t b where b.yr = 2000") shouldBe 1L
    kept("select * from t a, t b where a.yr = 2001 and a.kind = 'b' and b.yr = 2001") shouldBe 1L
  }

  it should "keep every row when a use may read any of them" in {
    kept("select * from t a, t b where a.yr = 2001") shouldBe 4L
    kept("select * from t a, t b where a.yr = 2001 and b.kind = 'a'") shouldBe 4L
    kept("select * from t a, t b where a.yr = 2001 or b.yr = 2001") shouldBe 4L
    kept("select * from t a, t b where a.yr = 2001 and b.yr > 2001") shouldBe 4L
    kept("select * from t a, t b where a.yr = 2001 and b.yr not in (2001)") shouldBe 4L
    kept("select * from t a, t b where yr = 2001 and b.yr = 2001") shouldBe 4L
    kept("select * from t a, t b where a.yr = 2001 and b.yr = a.n") shouldBe 4L
    kept("select * from t a left join t b on a.n = b.n and b.yr = 2001 where a.yr = 2001") shouldBe 4L
  }

  it should "keep every row when a use is inside an expression or under another WITH" in {
    val one = "select * from t a where a.yr = 2001"
    kept(s"$one and a.n in (select n from t where yr = 2001)") shouldBe 4L
    kept(s"$one and exists (select 1 from t b where b.yr = 2001)") shouldBe 4L
    kept("select (select max(n) from t) from t where yr = 2001") shouldBe 4L
    kept(s"$one group by a.n having a.n > (select min(n) from t where yr = 2001)") shouldBe 4L
    kept(s"$one union all select * from (with s as (select * from t) select * from s) y") shouldBe 4L
    kept(s"$one order by (select max(n) from t)") shouldBe 4L
  }

  it should "leave a comparison of another kind to the statement" in {
    kept("select * from t a, t b where a.kind = 1 and b.kind = 1") shouldBe 4L
    kept("select * from t a, t b where a.yr = '2001' and b.yr = '2001'") shouldBe 4L
    kept("select * from t a, t b where a.yr = 99999999999 and b.yr = 1") shouldBe 4L
    kept("select * from t a, t b where a.nope = 1 and b.nope = 1") shouldBe 4L
  }

  it should "tell the table from a column of its name" in {
    kept("select a.t, b.\"t\" from t a, t b where a.yr = 2001 and b.yr = 2001 and a.t > 1") shouldBe 1L
    kept("select t.t from t where yr = 2001") shouldBe 1L
    kept("select a.yr from t a where a.yr = 2001 and a.n in (select n from main.t)") shouldBe 4L
    columns("select a.t, a.yr from t a, main.t b") shouldBe "yr kind n"
  }

  it should "see a use inside a window or a group list" in {
    val one = "from t a where a.yr = 2001"
    kept(s"select sum(a.n) over (partition by (select max(n) from t)) $one") shouldBe 4L
    kept(s"select sum(a.n) over (order by (select max(n) from t)) $one") shouldBe 4L
    kept(s"select count(*) $one group by (select max(n) from t)") shouldBe 4L
    kept(s"select count(*) filter (where a.n > (select max(n) from t)) $one") shouldBe 4L
    kept(s"select case when a.n in (select n from t) then 1 end $one") shouldBe 4L
  }

  it should "leave out the columns that no use names" in {
    columns("select a.yr from t a, t b where a.n = b.n") shouldBe "yr n"
    columns("select count(*) from t a join t b using (kind)") shouldBe "kind"
    columns("select count(*) from t a, t b") shouldBe "yr"
    columns("select 1 from s where s.q in (select N from t) and s.q in (select \"n\" from t)") shouldBe "n"
    columns("select sum(a.n) over (partition by a.yr order by a.n) from t a, t b") shouldBe "yr n"
    columns("select t.n from t union all select yr from T") shouldBe "yr n"
  }

  it should "keep the columns of a use that names none" in {
    val all = "yr kind n"
    columns("select * from t a, t b where a.n = b.n") shouldBe all
    columns("select a.* from t a, t b where a.n = b.n") shouldBe all
    columns("select distinct * from t union select 1, 'a', n from t") shouldBe all
    columns("select a.n from t a natural join t b") shouldBe all
    columns("select x from t as a(x, y, z), t b") shouldBe all
    columns("select x from t a(x), t b") shouldBe all
    columns("select n from t where exists (select * from t b)") shouldBe all
  }
