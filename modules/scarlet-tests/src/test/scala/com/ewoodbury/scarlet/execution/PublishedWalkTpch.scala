package com.ewoodbury.scarlet.execution

import com.ewoodbury.scarlet.core.Cell
import com.ewoodbury.scarlet.core.internal.{DateRule, WideInput}

import PublishedWalk.*

/** The TPC-H entries of [[PublishedWalk]], split out to keep the suite file reviewable. */
object PublishedWalkTpch:
  def tpch: Vector[PublishedWalk.Entry] = Vector(
    ordered(
      "t1",
      "TpchSlice query 1. returnflag and linestatus. count, sum(quantity), avg(quantity), sum(price), sum(price * (1 - discount)), sum(price * (1 - discount) * (1 + tax)), and avg(price). Price, discount, and tax are longs. Discount is 0 on the kept rows, so the price sums match. The row past the 90-day cutoff stays out. The old rows were A/F count 2 sum 8 avg 4.0, and R/O count 1 sum 1 avg 1.0. The new cells are A/F sum price 40, sum disc 40, sum charge 50, avg price 20.0, and R/O sum price 4, sum disc 4, sum charge 8, avg price 4.0.",
      """select returnflag, linestatus, count(*), sum(quantity), avg(quantity),
        |sum(price), sum(price * (1 - discount)),
        |sum(price * (1 - discount) * (1 + tax)), avg(price) from lineitem
        |where shipdate <= date '1998-12-01' - interval '90' day
        |group by returnflag, linestatus order by returnflag, linestatus""".stripMargin,
    )(
      {
        val cutoff = DateRule.minusDays(day("1998-12-01"), 90)
        one(
          "lineitem",
          strings("returnflag", "A", "A", "R", "A"),
          strings("linestatus", "F", "F", "O", "F"),
          ints("quantity", 3, 5, 1, 9),
          longs("price", 10L, 30L, 4L, 100L),
          longs("discount", 0L, 0L, 0L, 5L),
          longs("tax", 1L, 0L, 1L, 9L),
          ints("shipdate", cutoff, cutoff - 1, cutoff, cutoff + 1),
        )
      },
      Vector(
        line(
          Cell.Utf8("A"),
          Cell.Utf8("F"),
          Cell.Int64(2L),
          Cell.Int64(8L),
          Cell.Float64(4.0),
          Cell.Int64(40L),
          Cell.Int64(40L),
          Cell.Int64(50L),
          Cell.Float64(20.0),
        ),
        line(
          Cell.Utf8("R"),
          Cell.Utf8("O"),
          Cell.Int64(1L),
          Cell.Int64(1L),
          Cell.Float64(1.0),
          Cell.Int64(4L),
          Cell.Int64(4L),
          Cell.Int64(8L),
          Cell.Float64(4.0),
        ),
      ),
    ),
    value(
      "t2",
      "TestSqlConvert correlated min. The region join, the limit, and the offer floor stay out.",
      """select count(*) from supply where cost = (
        |select min(cost) from offer where offer.part = supply.part)""".stripMargin,
    )(
      Map(
        "supply" -> scan(ints("part", 1, 1, 2), longs("cost", 10L, 30L, 4L)),
        "offer" -> scan(ints("part", 1, 1, 2, 2), longs("cost", 10L, 50L, 4L, 9L)),
      ),
      2L,
    ),
    ordered(
      "t3",
      "TpchSlice query 3. orderkey, orderdate, and shippriority. shipdate is after 1995-03-15. sum of price * (1 - discount), ordered by that sum descending, then orders.orderdate, limit 10. The sums differ, so the date does not change the order. The old rows were order 13 count 2 sum 6, then order 10 count 1 sum 5.",
      """select orders.orderkey, orders.orderdate, orders.shippriority, count(*),
        |sum(lineitem.price * (1 - lineitem.discount)) from customer
        |join orders on customer.custkey = orders.custkey
        |join lineitem on orders.orderkey = lineitem.orderkey
        |where customer.segment = 'BUILDING' and orders.orderdate < date '1995-03-15'
        |and lineitem.shipdate > date '1995-03-15'
        |group by orders.orderkey, orders.orderdate, orders.shippriority
        |order by sum(lineitem.price * (1 - lineitem.discount)) desc, orders.orderdate
        |limit 10""".stripMargin,
    )(
      {
        val before = day("1995-03-14")
        val boundary = day("1995-03-15")
        val after = day("1995-03-16")
        Map(
          "customer" -> scan(ints("custkey", 1, 2), strings("segment", "BUILDING", "AUTO")),
          "orders" -> scan(
            ints("orderkey", 10, 11, 12, 13),
            ints("custkey", 1, 1, 2, 1),
            ints("orderdate", before, boundary, before, before),
            ints("shippriority", 0, 0, 1, 1),
          ),
          "lineitem" -> scan(
            ints("orderkey", 10, 10, 11, 12, 13, 13),
            ints("price", 5, 7, 9, 8, 4, 6),
            longs("discount", 0L, 0L, 0L, 0L, 1L, 0L),
            ints("shipdate", after, boundary, after, after, after, after),
          ),
        )
      },
      Vector(
        line(
          Cell.Int32(13),
          Cell.Int32(day("1995-03-14")),
          Cell.Int32(1),
          Cell.Int64(2L),
          Cell.Int64(6L),
        ),
        line(
          Cell.Int32(10),
          Cell.Int32(day("1995-03-14")),
          Cell.Int32(0),
          Cell.Int64(1L),
          Cell.Int64(5L),
        ),
      ),
    ),
    ordered(
      "t4",
      "TpchSlice query 4. Exists of a late line. The window is 1995-07-01 inclusive to 1995-10-01.",
      """select priority, count(*) from orders
        |where orderdate >= date '1995-07-01' and orderdate < date '1995-10-01'
        |and exists (select * from lineitem
        |where lineitem.orderkey = orders.orderkey and commit < receipt)
        |group by priority order by priority""".stripMargin,
    )(
      {
        val july = day("1995-07-01")
        val october = day("1995-10-01")
        Map(
          "orders" -> scan(
            ints("orderkey", 0, 1, 2),
            ints("orderdate", july, july, october),
            ints("priority", 1, 1, 1),
          ),
          "lineitem" -> scan(
            ints("orderkey", 0, 1, 2),
            longs("commit", 1L, 5L, 1L),
            longs("receipt", 2L, 4L, 9L),
          ),
        )
      },
      Vector(line(Cell.Int32(1), Cell.Int64(1L))),
    ),
    ordered(
      "t5",
      "TpchSlice query 5 reduced to nation, customer, and orders. The window is 1994-01-01 inclusive to 1995-01-01.",
      """select nation.name, count(*) as c from nation
        |join customer on nation.nationkey = customer.nationkey
        |join orders on customer.custkey = orders.custkey
        |where orders.orderdate >= date '1994-01-01'
        |and orders.orderdate < date '1995-01-01'
        |group by nation.name order by c desc, nation.name""".stripMargin,
    )(
      {
        val inside = day("1994-06-01")
        val late = day("1994-12-31")
        val france = day("1994-02-01")
        val edge = day("1995-01-01")
        Map(
          "nation" -> scan(ints("nationkey", 1, 2), strings("name", "BRAZIL", "FRANCE")),
          "customer" -> scan(ints("custkey", 10, 11), ints("nationkey", 1, 2)),
          "orders" -> scan(
            ints("custkey", 10, 10, 11, 11),
            ints("orderdate", inside, late, france, edge),
          ),
        )
      },
      Vector(
        line(Cell.Utf8("BRAZIL"), Cell.Int64(2L)),
        line(Cell.Utf8("FRANCE"), Cell.Int64(1L)),
      ),
    ),
    value(
      "t6",
      "TestSqlConvert query 6 shape, on this fold. Between and interval '1' year stay out. Not TpchSlice.revenue.",
      """select sum(price * discount) from lineitem
        |where ship >= 100 and ship < 200 and discount >= 5 and discount <= 7
        |and quantity < 24""".stripMargin,
    )(
      one(
        "lineitem",
        longs("ship", 150L, 160L, 50L),
        longs("discount", 5L, 6L, 5L),
        longs("quantity", 10L, 10L, 10L),
        longs("price", 3L, 4L, 9L),
      ),
      39L,
    ),
    ordered(
      "t7",
      "TestSqlPins year extract. One group column. Two published nation names stay out.",
      """select extract(year from orderdate) as y, count(*) from orders
        |group by extract(year from orderdate) order by y""".stripMargin,
    )(
      one("orders", ints("orderdate", 0, 0, day("2013-07-01"))),
      Vector(line(Cell.Int32(1970), Cell.Int64(2L)), line(Cell.Int32(2013), Cell.Int64(1L))),
    ),
    value(
      "t8",
      "A searched case summed. TestSqlCase covers the case shape. The joins stay out.",
      "select sum(case when nation = 'BRAZIL' then price else 0 end) from lineitem",
    )(
      one(
        "lineitem",
        strings("nation", "BRAZIL", "BRAZIL", "FRANCE"),
        ints("price", 10, 30, 20),
      ),
      40L,
    ),
    ordered(
      "t9",
      "Year and sum of price. The published profit expression and the extra joins stay out.",
      """select extract(year from orderdate) as y, count(*), sum(price) from lineitem
        |group by extract(year from orderdate) order by y""".stripMargin,
    )(
      one(
        "lineitem",
        ints("orderdate", 0, 0, day("2013-07-01")),
        ints("price", 3, 4, 5),
      ),
      Vector(
        line(Cell.Int32(1970), Cell.Int64(2L), Cell.Int64(7L)),
        line(Cell.Int32(2013), Cell.Int64(1L), Cell.Int64(5L)),
      ),
    ),
    bag(
      "t10",
      "Three group columns.",
      "select a, b, c, count(*) from lineitem group by a, b, c",
    )(
      one(
        "lineitem",
        ints("a", 1, 1, 2),
        ints("b", 2, 2, 3),
        strings("c", "x", "x", "y"),
      ),
      Vector(
        line(Cell.Int32(1), Cell.Int32(2), Cell.Utf8("x"), Cell.Int64(2L)),
        line(Cell.Int32(2), Cell.Int32(3), Cell.Utf8("y"), Cell.Int64(1L)),
      ),
    ),
    ordered(
      "t11",
      "TpchSlice query 11. Having sum against a literal. The fraction of a scalar sum stays out.",
      """select part, sum(value) from partsupp group by part
        |having sum(value) > 10 order by part""".stripMargin,
    )(
      one("partsupp", ints("part", 1, 1, 2), ints("value", 6, 6, 3)),
      Vector(line(Cell.Int32(1), Cell.Int64(12L))),
    ),
    ordered(
      "t12",
      "Join of orders and lineitem, shipmode IN list, and a year from 1994-01-01. Commit before receipt and ship before commit stay out.",
      """select shipmode,
        |sum(case when priority = '1-URGENT' or priority = '2-HIGH' then 1 else 0 end)
        |as high_line_count,
        |sum(case when priority <> '1-URGENT' and priority <> '2-HIGH' then 1 else 0 end)
        |as low_line_count
        |from orders join lineitem on orders.orderkey = lineitem.orderkey
        |where shipmode in ('MAIL', 'SHIP')
        |and receiptdate >= date '1994-01-01'
        |and receiptdate < date '1994-01-01' + interval '1' year
        |group by shipmode order by shipmode""".stripMargin,
    )(
      {
        val inside = day("1994-06-01")
        val outside = day("1995-01-01")
        Map(
          "orders" -> scan(
            ints("orderkey", 1, 2, 3, 4),
            strings("priority", "1-URGENT", "3-MEDIUM", "1-URGENT", "1-URGENT"),
          ),
          "lineitem" -> scan(
            ints("orderkey", 1, 2, 3, 4),
            strings("shipmode", "MAIL", "SHIP", "AIR", "MAIL"),
            ints("receiptdate", inside, inside, inside, outside),
          ),
        )
      },
      Vector(
        line(Cell.Utf8("MAIL"), Cell.Int64(1L), Cell.Int64(0L)),
        line(Cell.Utf8("SHIP"), Cell.Int64(0L), Cell.Int64(1L)),
      ),
    ),
    value(
      "t13",
      "TpchSlice query 13. Left join count. The comment filter and the group by that count stay out.",
      "select count(*) from customer left join orders on customer.custkey = orders.custkey",
    )(
      Map(
        "customer" -> scan(ints("custkey", 1, 2)),
        "orders" -> scan(ints("orderkey", 10), ints("custkey", 1)),
      ),
      2L,
    ),
    value(
      "t14",
      "Part join, promo LIKE, and a month from 1995-09-01. The 100.00 ratio stays out. The old price sum was 10.",
      """select sum(case when kind like 'PROMO%' then price * (1 - discount) else 0 end)
        |from lineitem join part on lineitem.partkey = part.partkey
        |where ship >= date '1995-09-01'
        |and ship < date '1995-09-01' + interval '1' month""".stripMargin,
    )(
      {
        val first = day("1995-09-01")
        val middle = day("1995-09-15")
        val next = day("1995-10-01")
        Map(
          "lineitem" -> scan(
            ints("partkey", 1, 2, 1, 9),
            ints("price", 10, 20, 30, 40),
            ints("discount", 0, 0, 0, 0),
            ints("ship", first, middle, next, middle),
          ),
          "part" -> scan(ints("partkey", 1, 2), strings("kind", "PROMO", "BRASS")),
        )
      },
      10L,
    ),
    ordered(
      "t15",
      "TpchSlice query 15. An uncorrelated max. The published view stays out.",
      """select suppkey from revenue
        |where total = (select max(total) from revenue)
        |order by suppkey""".stripMargin,
    )(
      one("revenue", ints("suppkey", 1, 2, 3), longs("total", 10L, 40L, 25L)),
      Vector(line(Cell.Int32(2))),
    ),
    ordered(
      "t16",
      "NOT IN of one supplier key and comment NOT LIKE. Part join, brand, size IN, and grouped count(distinct) stay out.",
      """select suppkey from supplier
        |where comment not like '%Customer%Complaints%'
        |and suppkey not in (select suppkey from partsupp)
        |order by suppkey""".stripMargin,
    )(
      Map(
        "supplier" -> scan(
          ints("suppkey", 1, 2, 3),
          strings("comment", "ready", "ready", "Customer Complaints"),
        ),
        "partsupp" -> scan(ints("suppkey", 2)),
      ),
      Vector(line(Cell.Int32(1))),
    ),
    ordered(
      "t17",
      "SubquerySlice query 17. quantity below 0.2 times a correlated average. Part, brand, container, and divide-by-7 stay out.",
      """select id from line
        |where quantity < (select 0.2 * avg(hist.quantity) from hist
        |where hist.part = line.part)
        |order by id""".stripMargin,
    )(
      Map(
        "line" -> scan(ints("id", 1, 2), ints("part", 1, 1), ints("quantity", 1, 100)),
        "hist" -> scan(ints("part", 1, 1), ints("quantity", 10, 10)),
      ),
      Vector(line(Cell.Int32(1))),
    ),
    ordered(
      "t18",
      "SubquerySlice query 18. IN of a grouped key with having sum. The extra joins stay out.",
      """select orderkey from orders
        |where orderkey in (select orderkey from lineitem
        |group by orderkey having sum(qty) > 10)
        |order by orderkey""".stripMargin,
    )(
      Map(
        "orders" -> scan(ints("orderkey", 1, 2, 3)),
        "lineitem" -> scan(ints("orderkey", 1, 1, 2, 3), ints("qty", 6, 6, 3, 11)),
      ),
      Vector(line(Cell.Int32(1)), line(Cell.Int32(3))),
    ),
    value(
      "t19",
      "Three OR branches of one IN and compare shape. The part join stays out. The one-branch sum was 40.",
      """select sum(price * (1 - discount)) from lineitem
        |where (brand = 'Brand#12'
        |and container in ('SM CASE', 'SM BOX', 'SM PACK', 'SM PKG')
        |and quantity >= 1 and quantity <= 11
        |and psize >= 1 and psize <= 5
        |and shipmode in ('AIR', 'AIR REG')
        |and shipinstruct = 'DELIVER IN PERSON')
        |or (brand = 'Brand#23'
        |and container in ('MED BAG', 'MED BOX', 'MED PKG', 'MED PACK')
        |and quantity >= 10 and quantity <= 20
        |and psize >= 1 and psize <= 10
        |and shipmode in ('AIR', 'AIR REG')
        |and shipinstruct = 'DELIVER IN PERSON')
        |or (brand = 'Brand#34'
        |and container in ('LG CASE', 'LG BOX', 'LG PACK', 'LG PKG')
        |and quantity >= 20 and quantity <= 30
        |and psize >= 1 and psize <= 15
        |and shipmode in ('AIR', 'AIR REG')
        |and shipinstruct = 'DELIVER IN PERSON')""".stripMargin,
    )(
      one(
        "lineitem",
        longs("price", 10L, 20L, 30L, 7L, 9L),
        longs("discount", 0L, 0L, 0L, 0L, 0L),
        strings("brand", "Brand#12", "Brand#12", "Brand#12", "Brand#23", "Brand#34"),
        strings("container", "SM CASE", "MED BOX", "SM BOX", "MED BAG", "LG CASE"),
        longs("quantity", 1L, 1L, 5L, 10L, 20L),
        longs("psize", 1L, 1L, 4L, 1L, 15L),
        strings("shipmode", "AIR", "AIR", "AIR REG", "AIR", "AIR REG"),
        strings(
          "shipinstruct",
          "DELIVER IN PERSON",
          "DELIVER IN PERSON",
          "DELIVER IN PERSON",
          "DELIVER IN PERSON",
          "DELIVER IN PERSON",
        ),
      ),
      56L,
    ),
    ordered(
      "t20",
      "SubquerySlice query 20. Correlated IN of one supplier key. Nation, nested part IN, the date window, and LIKE stay out.",
      """select suppkey from supplier
        |where suppkey in (select partsupp.suppkey from partsupp
        |where partsupp.suppkey = supplier.suppkey and availqty > 5)
        |order by suppkey""".stripMargin,
    )(
      Map(
        "supplier" -> scan(ints("suppkey", 1, 2, 3)),
        "partsupp" -> scan(ints("suppkey", 1, 2, 3), ints("availqty", 10, 1, 9)),
      ),
      Vector(line(Cell.Int32(1)), line(Cell.Int32(3))),
    ),
    ordered(
      "t21",
      "SubquerySlice query 21. NOT EXISTS of a late line. Nation, status, and the other exists stay out.",
      """select suppkey from supplier
        |where not exists (select * from lineitem
        |where lineitem.suppkey = supplier.suppkey and receipt > commit)
        |order by suppkey""".stripMargin,
    )(
      Map(
        "supplier" -> scan(ints("suppkey", 1, 2, 3)),
        "lineitem" -> scan(
          ints("suppkey", 1, 2),
          longs("commit", 1L, 3L),
          longs("receipt", 2L, 3L),
        ),
      ),
      Vector(line(Cell.Int32(2)), line(Cell.Int32(3))),
    ),
    ordered(
      "t22",
      "Substring of phone plus NOT IN. The published text still needs a derived table (ParenthesedSelect) and an IN list of substring (Function). Correlated avg and group by substring stay out. SubquerySlice query 16 is the NOT IN shape.",
      """select substring(phone from 1 for 2) from customer
        |where id not in (select id from dropped)
        |order by id""".stripMargin,
    )(
      Map(
        "customer" -> scan(
          ints("id", 1, 2, 3, 4),
          WideInput.nullableStrings(
            "phone",
            Array("12345", "", "", "99999"),
            Array(true, true, false, true),
          ),
        ),
        "dropped" -> scan(ints("id", 4)),
      ),
      Vector(line(Cell.Utf8("12")), line(Cell.Utf8("")), line(Cell.Null)),
    ),
  )
