package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{Sql, SqlResult}

/**
 * A small DuckDB oracle on SQL Scarlet already claims. Tables stay tiny so the suite is part of
 * `sbt test`. Values compare after integer and decimal widths are aligned; official PlanParity
 * pins are not changed.
 */
@SuppressWarnings(Array("org.wartremover.warts.Equals", "org.wartremover.warts.IsInstanceOf"))
class TestDuckConformance extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  private val original = ScarletConf.get
  private val base = original.copy(
    columnarExecution = true,
    columnarBatchSize = 4,
    threadPoolSize = 2,
    defaultShufflePartitions = 2,
    spillEnabled = false,
  )

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    ScarletConf.set(base)

  override def afterEach(): Unit =
    ScarletConf.set(original)
    ()

  "a folded sum" should "match DuckDB on a literal plus a literal" in {
    agree("select 1 + 2 as n from sales", sales)
  }

  "a tautology filter" should "match DuckDB after the predicate is dropped" in {
    agree("select k from sales where 1 + 1 = 2 order by k", sales)
  }

  "a count" should "match DuckDB" in {
    agree("select count(*) as n from sales", sales)
  }

  "a grouped sum" should "match DuckDB" in {
    agree("select k, sum(q) as total from sales group by k order by k", sales)
  }

  "an inner join" should "match DuckDB" in {
    val sql =
      """select offer.k, offer.q, supply.p
        |from offer join supply on offer.k = supply.k
        |order by offer.k, offer.q, supply.p""".stripMargin
    agree(sql, offer ++ supply)
  }

  "a projected inner join" should "match DuckDB after an unread join column is dropped" in {
    val sql =
      """select offer.k, supply.p
        |from offer join supply on offer.k = supply.k
        |order by offer.k, supply.p""".stripMargin
    agree(sql, offer ++ supply)
  }

  "a smaller left join" should "match DuckDB after the build side is swapped" in {
    val sql =
      """select supply.k, offer.q, supply.p
        |from supply join offer on supply.k = offer.k
        |order by supply.k, offer.q, supply.p""".stripMargin
    agree(sql, offer ++ supply)
  }

  "a filtered inner join" should "match DuckDB after predicates move to each side" in {
    val sql =
      """select offer.k, offer.q, supply.p
        |from offer join supply on offer.k = supply.k
        |where offer.q > 4 and supply.p > 1
        |order by offer.k, offer.q, supply.p""".stripMargin
    agree(sql, offer ++ supply)
  }

  "a grouped key filter" should "match DuckDB after the predicate moves under the group" in {
    val sql =
      """select k, total
        |from (
        |  select k, sum(q) as total from sales group by k
        |) t
        |where k > 1
        |order by k""".stripMargin
    agree(sql, sales)
  }

  "query 6" should "match DuckDB on the claimed revenue" in {
    agree(query6, lineitem, Set("l_shipdate"))
    scarlet(query6, lineitem).map(_.cells) shouldBe List(Vector(Cell.Decimal(18, 4, 85000L)))
  }

  "a decimal average" should "match DuckDB on the present prices" in {
    agree("select avg(price) as average from prices", prices)
  }

  "a decimal order" should "match DuckDB" in {
    agree("select price from prices order by price", prices)
  }

  "a three-key decimal order" should "match DuckDB" in {
    val sql = "select id, k, price from ranked order by price, k, id desc"
    agree(sql, ranked)
  }

  "a union all" should "match DuckDB" in {
    val sql = "select k from sales union all select k from supply order by k"
    agree(sql, sales ++ supply)
  }

  "a union" should "match DuckDB on distinct values" in {
    val sql = "select k from sales union select k from supply order by k"
    agree(sql, sales ++ supply)
  }

  "a select distinct" should "match DuckDB on distinct values" in {
    val sql = "select distinct k from sales order by k"
    agree(sql, sales)
  }

  "an intersect" should "match DuckDB on shared values" in {
    val sql = "select k from sales intersect select k from supply order by k"
    agree(sql, sales ++ supply)
  }

  "an except" should "match DuckDB on left-only values" in {
    val sql = "select k from sales except select k from supply order by k"
    agree(sql, sales ++ supply)
  }

  "an intersect all" should "match DuckDB on matching copies" in {
    val sql = "select k from sales intersect all select k from supply order by k"
    agree(sql, sales ++ supply)
  }

  "an except all" should "match DuckDB on leftover left copies" in {
    val sql = "select k from sales except all select k from supply order by k"
    agree(sql, sales ++ supply)
  }

  "a cte" should "match DuckDB on the named select" in {
    val sql = "with t as (select k from sales where k > 1) select k from t order by k"
    agree(sql, sales)
  }

  "a ranking window" should "match DuckDB on row_number, rank, and dense_rank" in {
    val sql =
      """select k, q,
        |  row_number() over (order by k, q) as rn,
        |  rank() over (order by k) as rk,
        |  dense_rank() over (order by k) as dk
        |from sales
        |order by k, q, rn""".stripMargin
    agree(sql, sales)
  }

  "a window aggregate" should "match DuckDB on a running sum, count, and avg" in {
    val sql =
      """select k, q,
        |  sum(q) over (order by k) as total,
        |  count(*) over (order by k) as n,
        |  avg(q) over (order by k) as mean
        |from sales
        |order by k, q""".stripMargin
    agree(sql, sales)
  }

  "a window frame" should "match DuckDB on ROWS and RANGE bounds" in {
    val sql =
      """select k, q,
        |  sum(q) over (order by k rows between 1 preceding and current row) as row_total,
        |  sum(q) over (order by k range between current row and unbounded following) as range_total,
        |  count(*) over (order by k rows between unbounded preceding and current row) as n
        |from sales
        |order by k, q""".stripMargin
    agree(sql, sales)
  }

  "a RANGE offset" should "match DuckDB on a value distance" in {
    val sql =
      """select k, q,
        |  sum(q) over (order by k range between 1 preceding and current row) as prev,
        |  sum(q) over (order by k range between current row and 1 following) as next
        |from sales
        |order by k, q""".stripMargin
    agree(sql, sales)
  }

  "a numeric cast" should "match DuckDB on int, bigint, double, and decimal" in {
    val sql =
      """select k,
        |  cast(k as bigint) as wide,
        |  cast(k as double) as d,
        |  cast(k as decimal(10, 2)) as price
        |from sales
        |order by k, q""".stripMargin
    agree(sql, sales)
  }

  "is null" should "match DuckDB on a present and a missing value" in {
    val sql =
      """select k, q,
        |  q is null as missing,
        |  q is not null as present
        |from measures
        |order by k, q""".stripMargin
    agree(sql, measures)
  }

  "coalesce and nullif" should "match DuckDB on a present and a missing value" in {
    val sql =
      """select k, q,
        |  coalesce(q, 0) as filled,
        |  nullif(q, 4) as skipped
        |from measures
        |order by k, q""".stripMargin
    agree(sql, measures)
  }

  "extract month and day" should "match DuckDB on a date and a timestamp literal" in {
    val sql =
      """select k,
        |  extract(month from d) as month,
        |  extract(day from d) as day,
        |  extract(month from cast('2020-12-31 23:00:00' as timestamp)) as ts_month,
        |  extract(day from cast('2020-12-31 23:00:00' as timestamp)) as ts_day
        |from calendar
        |order by k""".stripMargin
    agree(sql, calendar, dates = Set("d"))
  }

  "extract hour and second" should "match DuckDB on a date and a timestamp literal" in {
    val sql =
      """select k,
        |  extract(hour from d) as hour,
        |  extract(second from d) as sec,
        |  extract(hour from cast('2020-12-31 23:15:45' as timestamp)) as ts_hour,
        |  extract(second from cast('2020-12-31 23:15:45' as timestamp)) as ts_sec
        |from calendar
        |order by k""".stripMargin
    agree(sql, calendar, dates = Set("d"))
  }

  "extract dow, doy, quarter, and week" should "match DuckDB on a date and a timestamp literal" in {
    val sql =
      """select k,
        |  extract(dow from d) as dow,
        |  extract(doy from d) as doy,
        |  extract(quarter from d) as quarter,
        |  extract(week from d) as week,
        |  extract(week from cast('2021-01-01 00:00:00' as timestamp)) as ts_week
        |from calendar
        |order by k""".stripMargin
    agree(sql, calendar, dates = Set("d"))
  }

  "extract isodow and isoyear" should "match DuckDB on a date and a timestamp literal" in {
    val sql =
      """select k,
        |  extract(isodow from d) as isodow,
        |  extract(isoyear from d) as isoyear,
        |  extract(isoyear from cast('2019-12-30 00:00:00' as timestamp)) as prev,
        |  extract(isoyear from cast('2021-01-01 00:00:00' as timestamp)) as next
        |from calendar
        |order by k""".stripMargin
    agree(sql, calendar, dates = Set("d"))
  }

  "upper, lower, and trim" should "match DuckDB on mixed case, spaces, and a null" in {
    val sql =
      """select k,
        |  upper(w) as u,
        |  lower(w) as l,
        |  trim(w) as t,
        |  ltrim(w) as lt,
        |  rtrim(w) as rt,
        |  trim(w, 'xy') as cut
        |from words
        |order by k""".stripMargin
    agree(sql, words)
  }

  "concat and ||" should "match DuckDB on present and null strings" in {
    val sql =
      """select k,
        |  a || b as piped,
        |  concat(a, b) as joined,
        |  concat(a, b, '!') as tagged,
        |  concat(a) as just_a,
        |  concat(NULL, NULL) as empty,
        |  'A' || 'B' as folded
        |from parts
        |order by k""".stripMargin
    agree(sql, parts)
  }

  "concat_ws" should "match DuckDB on a separator, skipped nulls, and a null separator" in {
    val sql =
      """select k,
        |  concat_ws(',', a, b) as joined,
        |  concat_ws(',', a) as just_a,
        |  concat_ws(',', a, b, '!') as tagged,
        |  concat_ws(',', NULL, NULL) as empty,
        |  concat_ws(NULL, a, b) as missing,
        |  concat_ws(',', 'A', 'B') as folded
        |from parts
        |order by k""".stripMargin
    agree(sql, parts)
  }

  "substring and substr" should "match DuckDB on the comma form and a missing length" in {
    val sql =
      """select k,
        |  substring(w, 2, 3) as slice,
        |  substr(w, 2) as rest,
        |  substring(w from 1 for 2) as named
        |from words
        |order by k""".stripMargin
    agree(sql, words)
  }

  "ilike" should "match DuckDB on mixed case, ß, and a null" in {
    val sql =
      """select k,
        |  w ilike '%a%' as has_a,
        |  w not ilike 'A%' as not_a,
        |  'Straße' ilike 'STRAẞE' as folded
        |from words
        |order by k""".stripMargin
    agree(sql, words)
  }

  "left and right" should "match DuckDB on a positive, a negative, and a null count" in {
    val sql =
      """select k,
        |  left(w, n) as l,
        |  right(w, n) as r,
        |  left('hello', 2) as folded
        |from ends
        |order by k""".stripMargin
    agree(sql, ends)
  }

  "starts_with and ends_with" should "match DuckDB on a prefix, a suffix, empty, and a null" in {
    val sql =
      """select k,
        |  starts_with(w, 'he') as s,
        |  ends_with(w, 'lo') as e,
        |  prefix(w, '') as empty_prefix,
        |  suffix('hello', 'LO') as folded
        |from ends
        |order by k""".stripMargin
    agree(sql, ends)
  }

  "contains" should "match DuckDB on a substring, empty, and a folded literal" in {
    val sql =
      """select k,
        |  contains(w, 'll') as c,
        |  contains(w, 'LL') as upper,
        |  contains(w, '') as empty_needle,
        |  contains('hello', 'ell') as folded
        |from ends
        |order by k""".stripMargin
    agree(sql, ends)
  }

  "position, strpos, and instr" should "match DuckDB on a hit, a miss, empty, and a null" in {
    val sql =
      """select k,
        |  position('ll' in w) as p,
        |  strpos(w, 'ß') as s,
        |  instr(w, '') as empty_needle,
        |  position('ll' in 'hello') as folded
        |from ends
        |order by k""".stripMargin
    agree(sql, ends)
  }

  "replace" should "match DuckDB on a substitution, an empty search, and a null" in {
    val sql =
      """select k,
        |  replace(w, 'l', 'L') as r,
        |  replace(w, '', 'X') as empty_from,
        |  replace('hello', 'll', 'L') as folded
        |from ends
        |order by k""".stripMargin
    agree(sql, ends)
  }

  "translate" should "match DuckDB on a code-point map, a shorter to, and a null" in {
    val sql =
      """select k,
        |  translate(w, 'el', 'XY') as swapped,
        |  translate(w, 'ß', 'ss') as sharp,
        |  translate(w, '', 'X') as empty_from,
        |  translate('straße', 'ß', 'ss') as folded
        |from ends
        |order by k""".stripMargin
    agree(sql, ends)
  }

  "ascii and chr" should "match DuckDB on a first code point, an emoji, and a null" in {
    val sql =
      """select k,
        |  ascii(w) as a,
        |  chr(65) as letter,
        |  ascii('') as empty,
        |  chr(128512) as folded
        |from ends
        |order by k""".stripMargin
    agree(sql, ends)
  }

  "split_part" should "match DuckDB on a 1-based part, a negative index, and an empty delimiter" in {
    val sql =
      """select k,
        |  split_part(w, 'l', 1) as first,
        |  split_part(w, 'l', -1) as last,
        |  split_part('a-b-c', '-', 2) as folded,
        |  split_part(w, '', 1) as code
        |from ends
        |order by k""".stripMargin
    agree(sql, ends)
  }

  "repeat" should "match DuckDB on a positive, a non-positive, and a null count" in {
    val sql =
      """select k,
        |  repeat(w, n) as r,
        |  repeat(w, 0) as empty,
        |  repeat('ab', 3) as folded
        |from ends
        |order by k""".stripMargin
    agree(sql, ends)
  }

  "reverse" should "match DuckDB on a string, a combining mark, and a null" in {
    val sql =
      """select k,
        |  reverse(w) as r,
        |  reverse('é') as combining,
        |  reverse('hello') as folded
        |from ends
        |order by k""".stripMargin
    agree(sql, ends)
  }

  "lpad and rpad" should "match DuckDB on a pad, a truncate, and a null" in {
    val sql =
      """select k,
        |  lpad(w, 5, '.') as l,
        |  rpad(w, 5, '.') as r,
        |  lpad('hi', 0, '.') as empty,
        |  lpad('ab', 5, 'xy') as folded
        |from ends
        |order by k""".stripMargin
    agree(sql, ends)
  }

  "a window offset" should "match DuckDB on lag, lead, first_value, and last_value" in {
    val sql =
      """select k, q,
        |  lag(q) over (order by k, q) as prev,
        |  lead(q, 2, 0) over (order by k, q) as next,
        |  first_value(q) over (order by k, q) as first,
        |  last_value(q) over (order by k, q rows between unbounded preceding and unbounded following) as last
        |from sales
        |order by k, q""".stripMargin
    agree(sql, sales)
  }

  "a window ignore nulls" should "match DuckDB on lag, lead, first_value, and last_value" in {
    val sql =
      """select k, q,
        |  lag(q ignore nulls) over (order by k, q) as prev,
        |  lead(q ignore nulls) over (order by k, q) as next,
        |  first_value(q ignore nulls) over (
        |    order by k, q rows between unbounded preceding and unbounded following
        |  ) as first,
        |  last_value(q ignore nulls) over (order by k, q) as last
        |from measures
        |order by k, q""".stripMargin
    agree(sql, measures)
  }

  "a named window" should "match DuckDB on a shared partition and order" in {
    val sql =
      """select k, q,
        |  row_number() over w as rn,
        |  sum(q) over w as total
        |from sales
        |window w as (partition by k order by q)
        |order by k, q""".stripMargin
    agree(sql, sales)
  }

  "query 13" should "match DuckDB on the customer order counts" in {
    val sql =
      """select c_count, count(*) as custdist
        |from (
        |  select c_custkey, count(o_orderkey) as c_count
        |  from customer left outer join orders on c_custkey = o_custkey
        |  and o_comment not like '%special%requests%'
        |  group by c_custkey
        |) as c_orders (c_custkey, c_count)
        |group by c_count
        |order by custdist desc, c_count desc""".stripMargin
    agree(sql, customers)
  }

  private def agree(
      sql: String,
      tables: Map[String, DistCollection[WideRow]],
      dates: Set[String],
  ): Unit =
    val fromScarlet = scarlet(sql, tables).map(_.cells)
    val fromDuck = DuckConformance.query(sql, tables, dates)
    withClue(s"scarlet=$fromScarlet duck=$fromDuck") {
      sameRows(fromScarlet, fromDuck) shouldBe true
    }

  private def agree(sql: String, tables: Map[String, DistCollection[WideRow]]): Unit =
    agree(sql, tables, Set.empty[String])

  private def scarlet(
      sql: String,
      tables: Map[String, DistCollection[WideRow]],
  ): List[WideRow] =
    Sql.run(sql, tables) match
      case SqlResult.Rows(rows) => rows.collect().toList
      case SqlResult.Value(result, _) =>
        List(WideRow(Vector(ColumnField("n", ColumnKind.Int64)), Vector(Cell.Int64(result))))

  private def sameRows(left: List[Vector[Cell]], right: List[Vector[Cell]]): Boolean =
    left.sizeCompare(right) == 0 && left.zip(right).forall((a, b) => sameRow(a, b))

  private def sameRow(left: Vector[Cell], right: Vector[Cell]): Boolean =
    left.sizeCompare(right) == 0 && left.zip(right).forall((a, b) => sameCell(a, b))

  private def sameCell(left: Cell, right: Cell): Boolean = (left, right) match
    case (Cell.Null, Cell.Null) => true
    case (Cell.Utf8(a), Cell.Utf8(b)) => a == b
    case (Cell.Bool(a), Cell.Bool(b)) => a == b
    case _ =>
      (numeric(left), numeric(right)) match
        case (Some(a), Some(b)) => a.compareTo(b) == 0
        case _ => left == right

  private def numeric(cell: Cell): Option[java.math.BigDecimal] = cell match
    case Cell.Int32(value) => Some(java.math.BigDecimal.valueOf(value.toLong))
    case Cell.Int64(value) => Some(java.math.BigDecimal.valueOf(value))
    case Cell.Float64(value) => Some(java.math.BigDecimal.valueOf(value))
    case Cell.Float32(value) => Some(java.math.BigDecimal.valueOf(value.toDouble))
    case Cell.Decimal(_, scale, unscaled) => Some(java.math.BigDecimal.valueOf(unscaled, scale))
    case _ => None

  private def calendar: Map[String, DistCollection[WideRow]] =
    val first = DateRule.parseDay("2020-01-02").getOrElse(sys.error("2020-01-02"))
    val second = DateRule.parseDay("1995-09-17").getOrElse(sys.error("1995-09-17"))
    Map(
      "calendar" -> DistCollection.ofColumns(
        Vector(WideInput.ints("k", Array(1, 2)), WideInput.ints("d", Array(first, second))),
        1,
      ),
    )

  private def sales: Map[String, DistCollection[WideRow]] =
    Map(
      "sales" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 1, 2, 2, 3, 4)),
          WideInput.ints("q", Array(10, 1, 4, 5, 7, 8)),
        ),
        2,
      ),
    )

  private def measures: Map[String, DistCollection[WideRow]] =
    Map(
      "measures" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 1, 2, 3)),
          WideInput.nullableInts("q", Array(10, 0, 4, 0), Array(true, false, true, false)),
        ),
        2,
      ),
    )

  private def offer: Map[String, DistCollection[WideRow]] =
    Map(
      "offer" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 1, 2, 2)),
          WideInput.ints("q", Array(10, 1, 4, 8)),
        ),
        2,
      ),
    )

  private def supply: Map[String, DistCollection[WideRow]] =
    Map(
      "supply" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2, 2)),
          WideInput.ints("p", Array(100, 5, 0)),
        ),
        2,
      ),
    )

  private def ranked: Map[String, DistCollection[WideRow]] =
    Map(
      "ranked" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("id", Array(1, 2, 3, 4)),
          WideInput.strings("k", Array("a", "a", "b", "a")),
          WideInput.decimals("price", 4, 2, Array(100L, 50L, 100L, 100L)),
        ),
        1,
      ),
    )

  private def prices: Map[String, DistCollection[WideRow]] =
    Map(
      "prices" -> DistCollection.ofColumns(
        Vector(
          WideInput.nullableDecimals(
            "price",
            15,
            2,
            Array(150L, 0L, 250L),
            Array(true, false, true),
          ),
        ),
        2,
      ),
    )

  private def query6: String =
    """select sum(l_extendedprice * l_discount) as revenue
      |from lineitem
      |where l_shipdate >= date '1994-01-01'
      |and l_shipdate < date '1994-01-01' + interval '1' year
      |and l_discount between 0.06 - 0.01 and 0.06 + 0.01
      |and l_quantity < 24""".stripMargin

  private def lineitem: Map[String, DistCollection[WideRow]] =
    val inside = dayOf("1994-06-01")
    val edge = dayOf("1995-01-01")
    Map(
      "lineitem" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("l_shipdate", Array(inside, inside, inside, edge)),
          WideInput.decimals("l_discount", 12, 2, Array(6L, 5L, 7L, 6L)),
          WideInput.decimals("l_quantity", 15, 2, Array(1000L, 2000L, 2400L, 1000L)),
          WideInput.decimals("l_extendedprice", 15, 2, Array(10000L, 5000L, 1000L, 1000L)),
        ),
        2,
      ),
    )

  private def customers: Map[String, DistCollection[WideRow]] =
    Map(
      "customer" -> DistCollection.ofColumns(
        Vector(WideInput.ints("c_custkey", Array(1, 2, 3, 4, 5, 6, 7))),
        1,
      ),
      "orders" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("o_orderkey", Array(10, 11, 12, 13, 14, 15, 16, 17, 18)),
          WideInput.ints("o_custkey", Array(1, 1, 1, 2, 3, 3, 4, 6, 7)),
          WideInput.nullableStrings(
            "o_comment",
            Array(
              "ok",
              "special requests",
              "hello",
              "special requests only",
              "fine",
              "also",
              "gone",
              "ok",
              "ship",
            ),
            Array(true, true, true, true, true, true, false, true, true),
          ),
        ),
        1,
      ),
    )

  private def words: Map[String, DistCollection[WideRow]] =
    Map(
      "words" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2, 3, 4)),
          WideInput.nullableStrings(
            "w",
            Array("  AbC  ", "", "xxhiyy", "straße"),
            Array(true, false, true, true),
          ),
        ),
        2,
      ),
    )

  private def parts: Map[String, DistCollection[WideRow]] =
    Map(
      "parts" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2, 3, 4, 5)),
          WideInput.nullableStrings(
            "a",
            Array("hi", "hi", "", "", ""),
            Array(true, true, false, true, false),
          ),
          WideInput.nullableStrings(
            "b",
            Array("there", "", "there", "x", ""),
            Array(true, false, true, true, false),
          ),
        ),
        2,
      ),
    )

  private def ends: Map[String, DistCollection[WideRow]] =
    Map(
      "ends" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("k", Array(1, 2, 3, 4, 5)),
          WideInput.nullableStrings(
            "w",
            Array("hello", "hello", "hello", "", "straße"),
            Array(true, true, true, false, true),
          ),
          WideInput.nullableInts(
            "n",
            Array(2, 0, -1, 2, 3),
            Array(true, true, true, true, true),
          ),
        ),
        2,
      ),
    )

  private def dayOf(text: String): Int = DateRule.parseDay(text) match
    case Some(day) => day
    case None => fail(s"$text is not a date")
