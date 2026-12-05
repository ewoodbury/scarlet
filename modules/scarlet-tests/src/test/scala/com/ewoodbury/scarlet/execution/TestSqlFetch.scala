package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*

/**
 * FETCH FIRST / NEXT n ROW[S] ONLY is a limit, including after UNION [ALL], INTERSECT [ALL], and
 * EXCEPT [ALL]. OFFSET combines with it. WITH TIES and a FETCH together with LIMIT are refused.
 * Rows match optimize off, the row path, and DuckDB.
 */
@SuppressWarnings(Array("org.wartremover.warts.Equals"))
class TestSqlFetch extends AnyFlatSpec with BeforeAndAfterEach with SqlQueryCheck:

  private val original = ScarletConf.get
  private val base = original.copy(
    columnarExecution = true,
    columnarBatchSize = 4,
    threadPoolSize = 2,
    defaultShufflePartitions = 2,
    spillEnabled = false,
    sqlRel = true,
  )

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    ScarletConf.set(base)

  override def afterEach(): Unit =
    ScarletConf.set(original)
    ()

  private def same(sql: String, expected: List[Vector[Cell]]): String =
    val (columnar, shape) = rows(sql, tables, optimize = true)
    val (plain, _) = rows(sql, tables, optimize = false)
    val (rowPath, _) = rows(sql, tables, optimize = true, columnar = false)
    columnar shouldBe expected
    columnar shouldBe plain
    columnar shouldBe rowPath
    sameRows(columnar, DuckConformance.query(sql, tables, Set.empty)) shouldBe true
    shape

  private def ints(values: Int*): List[Vector[Cell]] =
    values.toList.map(v => Vector(Cell.Int32(v)))

  // ids 1..8
  "a fetch first" should "keep the first rows under one limit" in {
    val sql = "select id from ids order by id fetch first 3 rows only"
    same(sql, ints(1, 2, 3)) shouldBe "WideLimit(WideSort(Scan))"
  }

  it should "accept next and a singular row" in {
    val sql = "select id from ids order by id fetch next 1 row only"
    same(sql, ints(1)) shouldBe "WideLimit(WideSort(Scan))"
  }

  it should "treat a missing count as one row" in {
    val sql = "select id from ids order by id fetch first row only"
    same(sql, ints(1)) shouldBe "WideLimit(WideSort(Scan))"
  }

  it should "combine with an offset" in {
    val sql = "select id from ids order by id offset 2 fetch first 3 rows only"
    same(sql, ints(3, 4, 5)) shouldBe "WideLimit(2,WideSort(Scan))"
  }

  it should "name with ties" in {
    refused("select id from ids order by id fetch first 3 rows with ties", "Fetch", tables)
  }

  it should "name a fetch together with a limit" in {
    refused("select id from ids order by id limit 2 fetch first 3 rows only", "Fetch", tables)
  }

  "a fetch after a union all" should "keep the first ordered rows" in {
    val sql =
      "select id from ids where id <= 4 union all select id from ids where id >= 6 " +
        "order by id fetch first 3 rows only"
    same(
      sql,
      ints(1, 2, 3),
    ) shouldBe "WideLimit(WideSort(Union(WideFilter0(Scan), WideFilter0(Scan))))"
  }

  it should "combine with an offset" in {
    val sql =
      "select id from ids where id <= 4 union all select id from ids where id >= 6 " +
        "order by id offset 3 fetch first 3 rows only"
    same(sql, ints(4, 6, 7)) shouldBe
      "WideLimit(3,WideSort(Union(WideFilter0(Scan), WideFilter0(Scan))))"
  }

  it should "name with ties" in {
    refused(
      "select id from ids union all select id from ids order by id fetch first 3 rows with ties",
      "Fetch",
      tables,
    )
  }

  it should "name a fetch together with a limit" in {
    refused(
      "select id from ids union all select id from ids order by id limit 2 fetch first 3 rows only",
      "Fetch",
      tables,
    )
  }

  // dups: 1,1,2,2,2,3,3   others: 1,2,2,4,1
  "a fetch after a union" should "dedupe then keep the first rows" in {
    val sql =
      "select id from dups union select id from others order by id fetch first 3 rows only"
    same(sql, ints(1, 2, 3)) shouldBe
      "WideLimit(WideSort(WideDistinct(Union(Scan, Scan))))"
  }

  "a fetch after an intersect" should "keep the first shared values" in {
    val sql =
      "select id from dups intersect select id from others order by id fetch first 1 row only"
    same(sql, ints(1)) should include("WideLimit(WideSort(WideIntersect(")
  }

  "a fetch after an intersect all" should "keep the first copies" in {
    val sql =
      "select id from dups intersect all select id from others order by id fetch first 3 rows only"
    same(sql, ints(1, 1, 2)) should include("WideLimit(WideSort(WideIntersect(")
  }

  "a fetch after an except" should "keep the first leftover values" in {
    val sql =
      "select id from dups except select id from others order by id fetch first 1 row only"
    same(sql, ints(3)) should include("WideLimit(WideSort(WideExcept(")
  }

  "a fetch after an except all" should "keep the first leftover copies" in {
    val sql =
      "select id from dups except all select id from others order by id fetch first 2 rows only"
    same(sql, ints(2, 3)) should include("WideLimit(WideSort(WideExcept(")
  }

  private def tables: Map[String, DistCollection[WideRow]] =
    Map(
      "ids" -> DistCollection.ofColumns(
        Vector(WideInput.ints("id", Array(1, 2, 3, 4, 5, 6, 7, 8))),
        1,
      ),
      "dups" -> DistCollection.ofColumns(
        Vector(WideInput.ints("id", Array(1, 1, 2, 2, 2, 3, 3))),
        1,
      ),
      "others" -> DistCollection.ofColumns(
        Vector(WideInput.ints("id", Array(1, 2, 2, 4, 1))),
        1,
      ),
    )
