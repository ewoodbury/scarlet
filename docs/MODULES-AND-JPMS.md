# Modules, artifacts, and JPMS

Which sbt project builds which jar, what a host must depend on, and the automatic module name
on each jar. Every claim was checked on `origin/main` (`7d253841`). This document adds no API.
The short path from a host process to a query is [EMBEDDING.md](EMBEDDING.md). The Java and
Kotlin facade is [JAVA-KOTLIN-EMBEDDING.md](JAVA-KOTLIN-EMBEDDING.md).

Nothing here is published. `build.sbt:3` sets `ThisBuild / version := "0.1.0-SNAPSHOT"`, and
`build.sbt` does not set `publishTo`.

## Projects

Eleven projects live under `modules/`. The build root is a twelfth project, `scarlet-root`
(`build.sbt:314-329`): it aggregates every module except `scarlet-bench`, has no sources, and
sets `publish / skip := true`. It is not an artifact a host depends on. The umbrella `scarlet`
is the project at `build.sbt:303`; its base directory `modules/scarlet` has no sources of its
own.

| Project | `name` | `dependsOn` | `Automatic-Module-Name` |
| --- | --- | --- | --- |
| `scarlet-core` | `scarlet-core` (`:147`) | none | `com.ewoodbury.scarlet.core` (`:150`) |
| `scarlet-api` | `scarlet-api` (`:136`) | `scarlet-core` (`:142`) | `com.ewoodbury.scarlet.api` (`:139`) |
| `scarlet-runtime` | `scarlet-runtime` (`:157`) | `scarlet-core` (`:163`) | `com.ewoodbury.scarlet.runtime` (`:160`) |
| `scarlet-columnar` | `scarlet-columnar` (`:180`) | `scarlet-core` (`:186`) | `com.ewoodbury.scarlet.columnar` (`:183`) |
| `scarlet-execution` | `scarlet-execution` (`:168`) | `scarlet-api`, `scarlet-core`, `scarlet-runtime`, `scarlet-columnar` (`:174`) | `com.ewoodbury.scarlet.execution` (`:171`) |
| `scarlet-sql` | `scarlet-sql` (`:191`) | `scarlet-api`, `scarlet-columnar` (`:198`) | `com.ewoodbury.scarlet.sql` (`:194`) |
| `scarlet-io` | `scarlet-io` (`:204`) | `scarlet-api`, `scarlet-core` (`:210`) | `com.ewoodbury.scarlet.io` (`:207`) |
| `scarlet-parquet` | `scarlet-parquet` (`:218`) | `scarlet-api`, `scarlet-core` (`:224`) | `com.ewoodbury.scarlet.parquet` (`:221`) |
| `scarlet` | `scarlet` (`:305`) | `scarlet-api`, `scarlet-sql`, `scarlet-execution` (`:311`) | `com.ewoodbury.scarlet` (`:308`) |
| `scarlet-tests` | `scarlet-tests` (`:229`) | `scarlet-api`, `scarlet-execution`, `scarlet-runtime`, `scarlet-columnar`, `scarlet-sql`, `scarlet-io`, `scarlet-parquet` (`:276-284`) | none |
| `scarlet-bench` | `scarlet-bench` (`:291`) | `scarlet-tests` in the `test->test` scope (`:299`) | none |

`scarlet-tests` (`:230`) and `scarlet-bench` (`:294`) set `publish / skip := true`. The other
nine do not. `scarlet-bench` is also outside the root aggregate, so `sbt test` does not compile
it (`:287-288`).

Organization is `com.ewoodbury` (`build.sbt:1`). Scala 3 artifacts use the `_3` suffix. The jars
`sbt package` wrote are `modules/<project>/target/scala-3.10.1/<name>_3-0.1.0-SNAPSHOT.jar`.

## Dependencies a host actually gets

`"com.ewoodbury" %% "scarlet"` is the umbrella. `scarlet/makePom` wrote a POM that depends on
`com.ewoodbury:scarlet-api_3`, `com.ewoodbury:scarlet-sql_3`, and
`com.ewoodbury:scarlet-execution_3` at `0.1.0-SNAPSHOT`, plus
`org.scala-lang:scala3-library_3:3.10.1`. Those three pull in the rest:

| POM | Scarlet dependencies | Other compile dependencies |
| --- | --- | --- |
| `scarlet-api_3` | `scarlet-core_3` | `scala3-library_3` |
| `scarlet-core_3` | none | `scala3-library_3` |
| `scarlet-runtime_3` | `scarlet-core_3` | `scala3-library_3` |
| `scarlet-columnar_3` | `scarlet-core_3` | `scala3-library_3` |
| `scarlet-execution_3` | `scarlet-api_3`, `scarlet-core_3`, `scarlet-runtime_3`, `scarlet-columnar_3` | `scala3-library_3` |
| `scarlet-sql_3` | `scarlet-api_3`, `scarlet-columnar_3` | `scala3-library_3`, `com.github.jsqlparser:jsqlparser:5.3` |
| `scarlet-io_3` | `scarlet-api_3`, `scarlet-core_3` | `scala3-library_3` |
| `scarlet-parquet_3` | `scarlet-api_3`, `scarlet-core_3` | `scala3-library_3` |

`jsqlparser` is the only third-party library on a published compile classpath
(`build.sbt:196`). `scarlet-io` and `scarlet-parquet` say so in the build comments
(`:200-201`, `:212-215`): the umbrella does not depend on them, and Parquet adds no
third-party library of its own. Add `"com.ewoodbury" %% "scarlet-io"` or
`"com.ewoodbury" %% "scarlet-parquet"` when the host reads or writes those formats.
[IO-FORMATS.md](IO-FORMATS.md) is the format reference.

`scarlet-tests` depends on ScalaTest `3.2.17` and `org.duckdb:duckdb_jdbc:2.0.1.0`, both
`% Test` (`build.sbt:131`, `:237-238`). `scarlet-bench` depends on ScalaTest `% Test`
(`:293`). Neither is on a host classpath.

Creating an engine needs `scarlet-execution` on the classpath. `ScarletEngine.apply` calls
private `create`, which loads that module (`ScarletEngine.scala:176-177`, `:186-187`). The load is
`Class.forName("com.ewoodbury.scarlet.execution.ExecutionModuleInit")`
(`DistCollectionService.scala:23`), and `initialize` registers the engine runtime
(`ExecutionModuleInit.scala:19-22`). If the class is absent, creation throws
`IllegalStateException` with the message `cannot create a ScarletEngine: the execution module
is not on the classpath (scarlet-execution installs the engine runtime)`
(`ScarletEngine.scala:191-194`). The umbrella POM depends on `scarlet-execution_3`, so a host
that depends on `"com.ewoodbury" %% "scarlet"` has that module. A host that depends only on
`scarlet-api` does not.

## Packages

Each package below is in exactly one jar. `jar --describe-module` printed one `contains` line
per package, and no package appeared twice. `com.ewoodbury.scarlet.javaapi` (in `scarlet-api`)
and `com.ewoodbury.scarlet.javaapi.sql` (in `scarlet-sql`) are different packages, so the Java
facade is not a split package. There is no `module-info.java` in the tree.

| Jar | Packages |
| --- | --- |
| `scarlet-api` | `com.ewoodbury.scarlet.api`, `com.ewoodbury.scarlet.javaapi` |
| `scarlet-core` | `com.ewoodbury.scarlet.core` |
| `scarlet-runtime` | `com.ewoodbury.scarlet.runtime`, `com.ewoodbury.scarlet.runtime.api`, `com.ewoodbury.scarlet.runtime.local` |
| `scarlet-execution` | `com.ewoodbury.scarlet.execution`, `com.ewoodbury.scarlet.execution.schema` |
| `scarlet-columnar` | `com.ewoodbury.scarlet.columnar` |
| `scarlet-sql` | `com.ewoodbury.scarlet.sql`, `com.ewoodbury.scarlet.javaapi.sql` |
| `scarlet-io` | `com.ewoodbury.scarlet.io` |
| `scarlet-parquet` | `com.ewoodbury.scarlet.parquet` |
| `scarlet` | none (manifest and `META-INF/LICENSE` only) |

The facade types in those two `javaapi` packages are listed in
[JAVA-KOTLIN-EMBEDDING.md](JAVA-KOTLIN-EMBEDDING.md).

## JPMS

The nine published jars are automatic modules. The manifest attribute is
`Automatic-Module-Name`, set by `Compile / packageBin / packageOptions` at the lines in the
table above. There is no `module-info.class`. On Homebrew OpenJDK 17.0.16,
`jar --describe-module --file` printed `No module descriptor found. Derived automatic module.`
and then:

```text
com.ewoodbury.scarlet@0.1.0-SNAPSHOT automatic
com.ewoodbury.scarlet.api@0.1.0-SNAPSHOT automatic
com.ewoodbury.scarlet.core@0.1.0-SNAPSHOT automatic
com.ewoodbury.scarlet.runtime@0.1.0-SNAPSHOT automatic
com.ewoodbury.scarlet.columnar@0.1.0-SNAPSHOT automatic
com.ewoodbury.scarlet.execution@0.1.0-SNAPSHOT automatic
com.ewoodbury.scarlet.sql@0.1.0-SNAPSHOT automatic
com.ewoodbury.scarlet.io@0.1.0-SNAPSHOT automatic
com.ewoodbury.scarlet.parquet@0.1.0-SNAPSHOT automatic
```

Each of those also printed `requires java.base mandated` and the `contains` packages in the
table. The umbrella jar has no `contains` line. A class in `scarlet-core`
(`com.ewoodbury.scarlet.core.ScarletConf`) is class-file major version 61, which is the
`-release:17` flag (`build.sbt:73`).

`scarlet-tests` and `scarlet-bench` do not set `Automatic-Module-Name`. Their jars contain
only the manifest and `META-INF/LICENSE`. `jar --describe-module` refused both:

```text
scarlet.tests.3: Invalid module name: '3' is not a Java identifier
scarlet.bench.3: Invalid module name: '3' is not a Java identifier
```

The `_3` in the file name is the Scala binary suffix. Without the manifest attribute, JDK 17
treats that suffix as part of the module name. Those two jars are not published and are not
meant for `--module-path`.

This check did not place the jars on `--module-path` and did not launch a modular program.
The names above are the `jar --describe-module` output.

## JDK and Scala floor

`build.sbt:2` sets `ThisBuild / scalaVersion := "3.10.1"`. `build.sbt:71-73` passes
`-release:17`, so the class files stay major version 61 when a newer JDK runs the compiler.
sbt is `1.10.11` (`project/build.properties:1`). The version stays `0.1.0-SNAPSHOT`.
