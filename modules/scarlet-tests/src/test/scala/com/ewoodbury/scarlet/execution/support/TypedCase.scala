package com.ewoodbury.scarlet.execution

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.core.internal.EngineConfig

/**
 * One row of a typed-API case table (slim-cd D.3).
 *
 * `build` makes a fresh collection for each run. `expected` is hand-written and is the only
 * oracle: the columnar run and the row path (`columnarExecution = false`) must both equal it, in
 * order when `ordered`, else as a multiset. The shape, probe and columnar checks force
 * `columnarExecution = true` whatever the suite conf says, so a row-path suite conf cannot make
 * them pass trivially. `shape` is the lowered columnar shape; `Some(None)` pins a decline (no
 * columnar lowering). `probes` are `(counter name, expected delta)` pairs over the columnar run;
 * the names resolve through the suite's [[TypedCaseSuite.counters]], so a coverage script can
 * match a removed test's `*ForTest` assertion to a kept row by name. A probe with an unknown name
 * fails the row. No DuckDB.
 */
final case class TypedCase[A](
    id: String,
    build: () => Dataset[A],
    expected: Seq[A],
    shape: Option[Option[String]] = None,
    ordered: Boolean = false,
    probes: Seq[(String, Long)] = Nil,
    rowPath: Boolean = true,
)

/**
 * Registers each [[TypedCase]] of a table as one test named `table/id`. The suite sets up its own
 * conf (`beforeEach`) as before; this trait only runs rows.
 */
trait TypedCaseSuite extends AnyFlatSpec with Matchers with RowPathSupport:

  /** Counter readers by probe name, for example `"HashCount.byKeyCallsForTest"`. */
  protected def counters: Map[String, () => Long] = Map.empty

  protected final def table(name: String)(cases: TypedCase[?]*): Unit =
    val ids = cases.map(_.id)
    require(
      ids.distinct.size == ids.size,
      s"$name has duplicate case ids: ${ids.diff(ids.distinct)}",
    )
    cases.foreach(typed => s"$name/${typed.id}" should "match its expected rows" in check(typed))

  /**
   * Runs one row; a failed expectation throws. Public to the suite so the harness can test itself.
   */
  protected final def check[A](typed: TypedCase[A]): Unit =
    columnarConf {
      typed.shape.foreach { shape =>
        withClue("lowered shape: ")(
          PhysicalPlanner.lower(typed.build().plan).map(_.shape) shouldBe shape,
        )
      }
      val readers = typed.probes.map { (name, _) =>
        name -> counters.getOrElse(name, fail(s"unknown probe $name (add it to counters)"))
      }
      val before = readers.map((name, read) => name -> read())
      val columnar = collect(typed.build())
      val deltas =
        readers.zip(before).map { case ((name, read), (_, start)) => name -> (read() - start) }
      withClue("probe deltas: ")(deltas shouldBe typed.probes)
      withClue("columnar rows: ")(same(columnar, typed))
    }
    if (typed.rowPath) then withClue("row path rows: ")(same(rowCollect(typed.build()), typed))

  private def columnarConf(body: => Unit): Unit =
    val saved = EngineConfig.get
    try
      EngineConfig.set(saved.copy(columnarExecution = true))
      body
    finally EngineConfig.set(saved)

  private def same[A](actual: Seq[A], typed: TypedCase[A]): Unit =
    if (typed.ordered) then actual shouldBe typed.expected
    else actual should contain theSameElementsAs typed.expected
