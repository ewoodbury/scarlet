package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*

/**
 * A derived table whose body is a set operation, with WHERE above it. The optimizer pushes the
 * filter under DISTINCT, INTERSECT [ALL], and EXCEPT [ALL]; rows match optimize off, the row path,
 * and DuckDB.
 */
@SuppressWarnings(Array("org.wartremover.warts.Equals"))
class TestSqlDerivedSet extends AnyFlatSpec with BeforeAndAfterEach with SqlQueryCheck:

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

  private def same(sql: String, expected: List[Vector[Cell]]): String =
    val (columnar, shape) = rows(sql, tables, optimize = true)
    val (plain, _) = rows(sql, tables, optimize = false)
    val (rowPath, _) = rows(sql, tables, optimize = true, columnar = false)
    columnar shouldBe expected
    columnar shouldBe plain
    columnar shouldBe rowPath
    sameRows(columnar, DuckConformance.query(sql, tables, Set.empty)) shouldBe true
    shape

  private def ids(values: Int*): List[Vector[Cell]] = values.toList.map(v => Vector(Cell.Int32(v)))

  "a filter over a derived distinct" should "match DuckDB" in {
    val sql = "select id from (select distinct id from dups) t where id > 1 order by id"
    val _ = same(sql, ids(2, 3))
  }

  "a filter over a derived intersect" should "match DuckDB" in {
    val sql =
      "select id from (select id from dups intersect select id from others) t " +
        "where id > 1 order by id"
    same(sql, ids(2)) should include("WideIntersect(WideFilter0(Scan), WideFilter0(Scan))")
  }

  "a filter over a derived intersect all" should "keep the smaller count" in {
    val sql =
      "select id from (select id from dups intersect all select id from others) t " +
        "where id > 1 order by id"
    val _ = same(sql, ids(2, 2))
  }

  "a filter over a derived except" should "match DuckDB" in {
    val sql =
      "select id from (select id from dups except select id from others) t " +
        "where id > 1 order by id"
    same(sql, ids(3)) should include("WideExcept(WideFilter0(Scan), WideFilter0(Scan))")
  }

  "a filter over a derived except all" should "subtract copies under the filter" in {
    val sql =
      "select id from (select id from dups except all select id from others) t " +
        "where id > 1 order by id"
    val _ = same(sql, ids(2, 3, 3))
  }

  "a filter over a derived union all" should "match DuckDB" in {
    val sql =
      "select id from (select id from dups union all select id from others) t " +
        "where id < 2 order by id"
    val _ = same(sql, ids(1, 1, 1, 1))
  }

  "a filter over a derived limit" should "stay above the limit" in {
    val sql =
      "select id from (select id from dups order by id limit 3) t where id > 1 order by id"
    val _ = same(sql, ids(2))
  }

  "a filter over a derived group" should "push the key and keep the measure above" in {
    val sql =
      "select id, n from (select id, count(*) as n from dups group by id) t " +
        "where id > 1 and n > 2 order by id"
    val (columnar, _) = rows(sql, tables, optimize = true)
    val (plain, _) = rows(sql, tables, optimize = false)
    val (rowPath, _) = rows(sql, tables, optimize = true, columnar = false)
    columnar shouldBe List(Vector(Cell.Int32(2), Cell.Int64(3)))
    columnar shouldBe plain
    columnar shouldBe rowPath
    sameRows(columnar, DuckConformance.query(sql, tables, Set.empty)) shouldBe true
  }

  "a derived set operation with a column list" should "rename and filter by the new name" in {
    val sql =
      "select x from (select id from dups intersect all select id from others) t(x) " +
        "where x < 3 order by x"
    val _ = same(sql, ids(1, 1, 2, 2))
  }

  "a nested derived set operation" should "match DuckDB" in {
    val sql =
      "select id from (select id from (select id from dups except all select id from others) a " +
        "where id > 1) b where id < 3 order by id"
    val _ = same(sql, ids(2))
  }

  "a project over a derived union all" should "match DuckDB under an order by" in {
    val sql =
      "select v from (select id, v from left_pairs union all select id, v from right_pairs) t " +
        "order by v"
    val (columnar, shape) = rows(sql, pairs, optimize = true)
    val (plain, _) = rows(sql, pairs, optimize = false)
    val (rowPath, _) = rows(sql, pairs, optimize = true, columnar = false)
    columnar shouldBe List(1, 1, 2, 3).map(v => Vector(Cell.Int32(v)))
    columnar shouldBe plain
    columnar shouldBe rowPath
    sameRows(columnar, DuckConformance.query(sql, pairs, Set.empty)) shouldBe true
    shape shouldBe "WideSort(Union(WideProject(Scan), WideProject(Scan)))"
  }

  it should "keep the project above the sort when it orders by a dropped column" in {
    val sql =
      "select v from (select id, v from left_pairs union all select id, v from right_pairs) t " +
        "order by id desc, v"
    val (columnar, shape) = rows(sql, pairs, optimize = true)
    val (plain, _) = rows(sql, pairs, optimize = false)
    val (rowPath, _) = rows(sql, pairs, optimize = true, columnar = false)
    columnar shouldBe List(1, 2, 3, 1).map(v => Vector(Cell.Int32(v)))
    columnar shouldBe plain
    columnar shouldBe rowPath
    sameRows(columnar, DuckConformance.query(sql, pairs, Set.empty)) shouldBe true
    shape should startWith("WideProject(WideSort(")
  }

  it should "push the project into both arms when nothing sorts above it" in {
    val sql =
      "select v from (select id, v from left_pairs union all select id, v from right_pairs) t"
    val (columnar, shape) = rows(sql, pairs, optimize = true)
    val (plain, _) = rows(sql, pairs, optimize = false)
    val (rowPath, _) = rows(sql, pairs, optimize = true, columnar = false)
    val byValue = (rows: List[Vector[Cell]]) => rows.sortBy(_.toString)
    byValue(columnar) shouldBe byValue(List(1, 2, 1, 3).map(v => Vector(Cell.Int32(v))))
    byValue(columnar) shouldBe byValue(plain)
    byValue(columnar) shouldBe byValue(rowPath)
    sameRows(
      byValue(columnar),
      byValue(DuckConformance.query(sql, pairs, Set.empty)),
    ) shouldBe true
    shape shouldBe "Union(WideProject(Scan), WideProject(Scan))"
  }

  "a project over a derived union" should "keep every column under the distinct" in {
    val sql =
      "select v from (select id, v from left_pairs union select id, v from right_pairs) t " +
        "order by v"
    val (columnar, _) = rows(sql, pairs, optimize = true)
    val (plain, _) = rows(sql, pairs, optimize = false)
    columnar shouldBe List(1, 1, 2, 3).map(v => Vector(Cell.Int32(v)))
    columnar shouldBe plain
    sameRows(columnar, DuckConformance.query(sql, pairs, Set.empty)) shouldBe true
  }

  "a filter over a derived union" should "dedupe after filtering both arms" in {
    val sql =
      "select id from (select id from dups union select id from others) t " +
        "where id > 1 order by id"
    same(sql, ids(2, 3, 4)) should include(
      "WideDistinct(Union(WideFilter0(Scan), WideFilter0(Scan)))",
    )
  }

  it should "drop the values the filter rejects on either arm" in {
    val sql =
      "select id from (select id from dups union select id from others) t " +
        "where id < 3 order by id"
    val _ = same(sql, ids(1, 2))
  }

  "a derived set operation without an alias" should "name the node" in {
    refused(
      "select id from (select id from dups except select id from others) where id > 1",
      "ParenthesedSelect",
      tables,
    )
  }

  "a lateral derived table" should "keep each matching id" in {
    val sql =
      "select d.id from dups d, lateral (select id from others where others.id = d.id) t " +
        "order by d.id"
    val _ = same(sql, List.fill(4)(Vector(Cell.Int32(1))) ++ List.fill(6)(Vector(Cell.Int32(2))))
  }

  "an uncorrelated lateral" should "match the same derived table" in {
    val lateral =
      "select d.id from dups d, lateral (select id from others) t where d.id = t.id order by d.id"
    val plain =
      "select d.id from dups d, (select id from others) t where d.id = t.id order by d.id"
    val _ = same(lateral, ids(1, 1, 1, 1, 2, 2, 2, 2, 2, 2))
    val (without, _) = rows(plain, tables, optimize = true)
    val (withLateral, _) = rows(lateral, tables, optimize = true)
    withLateral shouldBe without
  }

  "a lateral value" should "keep the joined column" in {
    val sql =
      "select t.v from left_pairs d, lateral (select v from right_pairs where right_pairs.id = d.id) t " +
        "order by t.v"
    val (columnar, _) = rows(sql, pairs, optimize = true)
    val (rowPath, _) = rows(sql, pairs, optimize = true, columnar = false)
    columnar shouldBe List(Vector(Cell.Int32(3)))
    columnar shouldBe rowPath
  }

  "a non-equality lateral" should "stay rejected" in {
    refused(
      "select d.id from dups d, lateral (select id from others where others.id > d.id) t",
      "correlated",
      tables,
    )
  }

  "a lateral values list" should "name the node" in {
    refused(
      "select * from lateral (values (1)) t",
      "LateralSubSelect",
      tables,
    )
  }

  "a pivot" should "name the node" in {
    refused(
      "select * from dups pivot (count(id) for id in (1, 2)) p",
      "Pivot",
      tables,
    )
  }

  // left_pairs: (1,1) (2,2)   right_pairs: (3,1) (2,3)
  private def pairs: Map[String, DistCollection[WideRow]] =
    Map(
      "left_pairs" -> DistCollection.ofColumns(
        Vector(WideInput.ints("id", Array(1, 2)), WideInput.ints("v", Array(1, 2))),
        1,
      ),
      "right_pairs" -> DistCollection.ofColumns(
        Vector(WideInput.ints("id", Array(3, 2)), WideInput.ints("v", Array(1, 3))),
        1,
      ),
    )

  // dups: 1,1,2,2,2,3,3   others: 1,2,2,4,1
  private def tables: Map[String, DistCollection[WideRow]] =
    Map(
      "dups" -> DistCollection.ofColumns(
        Vector(WideInput.ints("id", Array(1, 1, 2, 2, 2, 3, 3))),
        1,
      ),
      "others" -> DistCollection.ofColumns(
        Vector(WideInput.ints("id", Array(1, 2, 2, 4, 1))),
        1,
      ),
    )
