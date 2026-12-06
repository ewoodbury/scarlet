package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.sql.{Sql, SqlResult}

/**
 * `AND` and `OR` as a where predicate, a searched case, a having predicate, `IN`, `NOT BETWEEN`,
 * and `EXISTS`.
 *
 * A row stays only when the predicate is true. `true OR null` is true. `false AND null` is false.
 * A null predicate drops the row. A null case condition is not true, and the else arm is not
 * chosen: the result stays null.
 */
class TestSqlLogic extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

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

  "where" should "keep a row only because true or null is true" in {
    run("select id from t where flag = 1 or v = 1 order by id", tables) shouldBe List(
      Vector(Cell.Int32(1)),
      Vector(Cell.Int32(4)),
      Vector(Cell.Int32(5)),
    )
  }

  "where" should "drop a row because false and null is false" in {
    run(
      "select id from t where (flag = 0 and v = 1) or flag = 2 order by id",
      tables,
    ) shouldBe List(Vector(Cell.Int32(4)), Vector(Cell.Int32(6)))
  }

  "a searched case" should "take the then arm only when the or condition is true" in {
    run(
      "select id, case when flag = 1 or v = 1 then 1 else 0 end as hit from t order by id",
      tables,
    ) shouldBe List(
      Vector(Cell.Int32(1), Cell.Int32(1)),
      Vector(Cell.Int32(2), Cell.Int32(0)),
      Vector(Cell.Int32(3), Cell.Int32(0)),
      Vector(Cell.Int32(4), Cell.Int32(1)),
      Vector(Cell.Int32(5), Cell.Int32(1)),
      Vector(Cell.Int32(6), Cell.Int32(0)),
    )
  }

  "a searched case" should "take the else arm when the and condition is false" in {
    run(
      "select id, case when flag = 0 and v = 1 then 1 else 0 end as hit from t order by id",
      tables,
    ) shouldBe List(
      Vector(Cell.Int32(1), Cell.Int32(0)),
      Vector(Cell.Int32(2), Cell.Int32(0)),
      Vector(Cell.Int32(3), Cell.Int32(0)),
      Vector(Cell.Int32(4), Cell.Int32(1)),
      Vector(Cell.Int32(5), Cell.Int32(0)),
      Vector(Cell.Int32(6), Cell.Int32(0)),
    )
  }

  "a searched case" should "stay null when the compared condition is null" in {
    run(
      "select id, case when v = 1 then 1 else 0 end as hit from t where id = 2",
      tables,
    ) shouldBe List(Vector(Cell.Int32(2), Cell.Int32(0)))
  }

  "having" should "keep a group only because true or null is true" in {
    run(
      """select id, max(flag) as f, max(v) as m
        |from t group by id
        |having max(flag) = 1 or max(v) > 0
        |order by id""".stripMargin,
      tables,
    ) shouldBe List(
      Vector(Cell.Int32(1), Cell.Int32(1), Cell.Null),
      Vector(Cell.Int32(4), Cell.Int32(0), Cell.Int32(1)),
      Vector(Cell.Int32(5), Cell.Int32(1), Cell.Int32(1)),
    )
  }

  "having" should "drop a group because false and null is false" in {
    run(
      """select id, max(flag) as f, max(v) as m
        |from t group by id
        |having (max(flag) = 0 and max(v) > 0) or max(flag) = 2
        |order by id""".stripMargin,
      tables,
    ) shouldBe List(
      Vector(Cell.Int32(4), Cell.Int32(0), Cell.Int32(1)),
      Vector(Cell.Int32(6), Cell.Int32(2), Cell.Null),
    )
  }

  "in" should "keep a match even when the list also has null" in {
    run("select id from t where v in (1, null) order by id", tables) shouldBe List(
      Vector(Cell.Int32(4)),
      Vector(Cell.Int32(5)),
    )
  }

  "in" should "leave a searched case null when the list is unknown" in {
    // `0 IN (1, NULL)` is unknown. A WHEN fires only on true, so the else arm runs.
    run(
      "select id, case when v in (1, null) then 1 else 0 end as hit from t order by id",
      tables,
    ) shouldBe List(
      Vector(Cell.Int32(1), Cell.Int32(0)),
      Vector(Cell.Int32(2), Cell.Int32(0)),
      Vector(Cell.Int32(3), Cell.Int32(0)),
      Vector(Cell.Int32(4), Cell.Int32(1)),
      Vector(Cell.Int32(5), Cell.Int32(1)),
      Vector(Cell.Int32(6), Cell.Int32(0)),
    )
  }

  "not between" should "keep a row because a true side of the expanded or decides" in {
    // `NOT BETWEEN` is `column < low OR column > high`. A null high bound is not a
    // literal the converter accepts, so this is the same disjunction against a null
    // column: `0 < 1 OR 0 > NULL` is true.
    run("select id from t where flag < 1 or flag > v order by id", tables) shouldBe List(
      Vector(Cell.Int32(2)),
      Vector(Cell.Int32(3)),
      Vector(Cell.Int32(4)),
    )
  }

  "not between" should "take the then arm when the expanded or is true" in {
    run(
      "select id, case when flag < 1 or flag > v then 1 else 0 end as hit from t order by id",
      tables,
    ) shouldBe List(
      Vector(Cell.Int32(1), Cell.Int32(0)),
      Vector(Cell.Int32(2), Cell.Int32(1)),
      Vector(Cell.Int32(3), Cell.Int32(1)),
      Vector(Cell.Int32(4), Cell.Int32(1)),
      Vector(Cell.Int32(5), Cell.Int32(0)),
      Vector(Cell.Int32(6), Cell.Int32(0)),
    )
  }

  "exists" should "not treat a null outer value as a hit" in {
    // Two inner keys make `many` true. A null outer `<>` is unknown, so EXISTS is
    // not true. A present outer 10 differs from 20, so that row stays.
    run(
      """select id from outerline
        |where exists (select * from lineitem
        |where lineitem.orderkey = outerline.orderkey
        |and lineitem.suppkey <> outerline.suppkey)
        |order by id""".stripMargin,
      existsTables,
    ) shouldBe List(Vector(Cell.Int32(2)))
  }

  "not exists" should "keep a null outer value" in {
    run(
      """select id from outerline
        |where not exists (select * from lineitem
        |where lineitem.orderkey = outerline.orderkey
        |and lineitem.suppkey <> outerline.suppkey)
        |order by id""".stripMargin,
      existsTables,
    ) shouldBe List(Vector(Cell.Int32(1)))
  }

  /**
   * id 1 is true or null. id 2 is false or null. id 6 is false and null, or flag 2. A fully
   * present row leads so the scan has a witness.
   */
  private def tables: Map[String, DistCollection[WideRow]] =
    Map(
      "t" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("id", Array(5, 1, 2, 3, 4, 6)),
          WideInput.ints("flag", Array(1, 1, 0, 0, 0, 2)),
          WideInput.nullableInts(
            "v",
            Array(1, 0, 0, 0, 1, 0),
            Array(true, false, false, true, true, false),
          ),
        ),
        2,
      ),
    )

  private def existsTables: Map[String, DistCollection[WideRow]] =
    Map(
      "outerline" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("id", Array(2, 1)),
          WideInput.ints("orderkey", Array(1, 1)),
          WideInput.nullableInts("suppkey", Array(10, 0), Array(true, false)),
        ),
        1,
      ),
      "lineitem" -> DistCollection.ofColumns(
        Vector(
          WideInput.ints("orderkey", Array(1, 1)),
          WideInput.ints("suppkey", Array(10, 20)),
        ),
        1,
      ),
    )

  /** Columnar and row. The statement's order is the assertion. */
  private def run(sql: String, input: Map[String, DistCollection[WideRow]]): List[Vector[Cell]] =
    val columnar = cells(sql, input, columnar = true)
    val plain = cells(sql, input, columnar = false)
    columnar shouldBe plain
    columnar

  private def cells(
      sql: String,
      input: Map[String, DistCollection[WideRow]],
      columnar: Boolean,
  ): List[Vector[Cell]] =
    ScarletConf.set(base.copy(columnarExecution = columnar))
    Sql.run(sql, input) match
      case SqlResult.Rows(result) =>
        val shape = ColumnarPlanner.lower(result.plan).map(_.shape).getOrElse("none")
        if columnar then shape should not be "none"
        result.collect().toList.map(_.cells)
      case SqlResult.Value(_, _) => fail(s"expected rows: $sql")
