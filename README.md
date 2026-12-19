# Scarlet

Scarlet is a single-node data processing engine written in Scala 3. It is inspired by Spark's
execution model: lazy, immutable datasets, shuffle-based wide transformations, vectorized
column kernels, and SQL over the same plans.

## Requirements

- JDK 17 or newer. The build is exercised on JDK 17 and JDK 25; CI runs on 17 and 25.
- Scala 3.10.1 (set in `build.sbt`).
- sbt 1.10.11 (set in `project/build.properties`).

## Build and test

```sh
sbt compile          # build every module
sbt test             # the aggregated ScalaTest suite
make lint            # lint and formatting checks
make test-spill      # the spill suites in a forked JVM with a 128 MB heap
```

`make test-one T=<suite>` runs a single suite. Scarlet is built from source with sbt; the
build carries the 0.1.0 publish metadata (MIT license, early-semver versioning, POM fields),
and the version is `0.1.0-SNAPSHOT`. `scarlet-tests` is excluded from publishing.

## Using the dependency

The `scarlet` module is the umbrella artifact: one dependency line brings in `scarlet-api`,
`scarlet-sql`, and `scarlet-execution`, and through them `scarlet-core`, `scarlet-columnar`,
and `scarlet-runtime`.

```scala
libraryDependencies += "com.ewoodbury" %% "scarlet" % "0.1.0-SNAPSHOT"
```

No remote repository serves the artifact yet. Run `sbt publishLocal` in this repository first;
it publishes the seven publishable modules to the local Ivy repository, and the line above
then resolves in a consumer build.

## Architecture

One relational tree, one planner, one runner:

- `scarlet-core` holds the `Plan` ADT and `Rel`, the one relational tree. Every transformation
  on a `DistCollection`, wide or typed, and every SQL statement builds a `Plan` tree; nothing
  runs until an action.
- `Optimize.simplify` is the one rewrite engine. The typed and wide Scala API and the SQL
  frontend (`Sql.run` in `scarlet-sql`) all build trees that go through it.
- `PhysicalPlanner` (`scarlet-execution`) is the one planner. It lowers an eligible plan to a
  `PhysicalOp` tree, which `Executor` interprets through the `Run*` kernels; the wide-row path
  runs on the same `Executor`. A tree the columnar path does not accept is refused there, not
  silently rewritten.
- Refused plans run on the row path (`StageBuilder` and `DAGScheduler`, also in
  `scarlet-execution`). Type erasure is confined to named boundaries.
- `scarlet-columnar` holds the column batches, the vector kernels, the hash aggregate and join
  kernels, and the local hash exchange. `scarlet-runtime` holds the execution SPIs
  (scheduler, shuffle, partitioner, broadcast) and local in-memory implementations.

The full module map, the accepted plan shapes, and the routing rules are in
[`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) and [`docs/EXECUTION.md`](docs/EXECUTION.md).

## Example: the typed Scala API

```scala
import com.ewoodbury.scarlet.api.DistCollection

object Purchases:
  def main(args: Array[String]): Unit =
    val orders = DistCollection(
      Seq(
        "ada" -> 40,
        "ada" -> 15,
        "grace" -> 20,
        "grace" -> 80,
        "linus" -> 5,
      ),
      numPartitions = 2,
    )

    val totals = orders
      .filter { case (_, amount) => amount >= 10 }
      .map { case (customer, amount) => customer -> amount.toLong }
      .reduceByKey(_ + _)

    val loyal = totals.filter { case (_, spent) => spent >= 50 }

    println(loyal.collect())
    println(loyal.map { case (_, spent) => spent }.sum)
```

The example runs from any package: `ElemKind`, which `map` and `filter` resolve, is public, and
`reduceByKey` takes its combine function after the collection's key/value evidence, so the
placeholder form infers. `externaluser.TestExternalUser` in the test suite compiles and runs
this example from outside `com.ewoodbury.scarlet`.

## Example: SQL

The wide-row API and `Sql.run` share the same plans. `Sql.run` converts one SELECT statement
into wide `DistCollection` builders; a statement outside the supported set throws and names the
node.

```scala
import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.{WideInput, WideRow}
import com.ewoodbury.scarlet.sql.{Sql, SqlResult}

object Totals:
  def main(args: Array[String]): Unit =
    val orders: DistCollection[WideRow] = DistCollection.ofColumns(
      Vector(
        WideInput.ints("customer", Array(1, 1, 2, 2, 3)),
        WideInput.longs("amount", Array(40L, 15L, 20L, 80L, 5L)),
      ),
      numPartitions = 2,
    )

    Sql
      .run(
        "select customer, sum(amount) as total from orders group by customer",
        Map("orders" -> orders),
      ) match
      case SqlResult.Rows(rows) => rows.collect().foreach(row => println(row.cells))
      case SqlResult.Value(total, _) => println(total)
```

## Known limitations for 0.1.0

- **Spill is opt-in.** `spillEnabled` defaults to `false` (`ScarletConf`). Disk spill exists and
  is tested (`make test-spill`), but a query does not spill unless it is turned on.
- **A generic `map` or `filter` on a `WideRow` collection loses the schema.** The column
  schema is unknown afterwards, so `compute` and `sortColumn` throw at plan-build time. The
  other wide calls — filter, project, limit, join, group, distinct, set operations, and window
  — still build and run on the row path and return correct rows.
- **Single node, no cost-based optimization.** Scarlet runs one JVM. Join strategy is chosen
  by hint (shuffle-hash, broadcast, or sort-merge); cost-based join reordering and a full
  ClickBench/TPC-H benchmark push are post-0.1.0.