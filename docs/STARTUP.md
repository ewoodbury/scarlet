# Starting Scarlet: the first query and the JVM

The first small query in a new JVM is much slower than the second, because the JVM
has to read, verify and link the classes it needs. This page says how to measure
that time, how to cut it with a class archive, and how the class list that Scarlet
preloads is kept up to date.

All numbers on this page are from a developer laptop (JDK 17.0.16, 21.0.7 and
24.0.1, `-Xmx1g`, medians of 5 or 10 fresh processes) and serve only to choose
the work. Official benchmark numbers come from the `bench` queue.

## The latency program

`Latency` lives in `scarlet-bench` (test scope) and measures both Scarlet and
DuckDB through JDBC over the 25 rows of a tiny Parquet file, a table in memory
and a prepared statement over the file:

    sbt "scarlet-bench/Test/runMain com.ewoodbury.scarlet.execution.Latency"

It starts `LATENCY_PROCESSES` new processes (default 5) for each engine and
case and prints the median of:

- `first_ms`: from the entry of `main` to the last row of the first query. It
  includes opening the engine and making the table, and does not include the
  start of the JVM.
- `jvm_ms`: the same from the start of the JVM.
- `classes`: classes loaded after the first query, with about 30 classes of the
  counter itself.
- `runs2_21_ms`: median of runs 2 to 21 in the same process.
- `warm_p50_ms` / `warm_p99_ms` / `callers16_p50_ms` / `callers16_p99_ms`:
  after warm-up (default 2,000 runs) alone and with 16 callers.

Environment variables choose subsets: `LATENCY_ENGINES` (`scarlet,duckdb`),
`LATENCY_CASES` (`parquet,memory,prepared`), `LATENCY_JVM` (extra flags for the
new processes) and `LATENCY_WARM` (number of warm-up runs; `0` stops each
process after 21 runs).

With `names FILE` the program writes the classes a first query loads, in order,
to `FILE`:

    sbt "scarlet-bench/Test/runMain com.ewoodbury.scarlet.execution.Latency names \
      modules/scarlet-sql/src/main/resources/com/ewoodbury/scarlet/sql/internal/first-query.txt" \
      "scarlet-sql/copyResources"

That file is the list `Preload` loads on spare threads. It must be generated
with `-Dscarlet.preload=false`, which the program does itself; otherwise the list
would feed itself and keep classes no query needs. Commit the regenerated file
and run `TestFirstQueryClasses`.

## What a first query loads

`TestFirstQueryClasses` starts a new process for a plain grouped query over a
table in memory and counts the Scarlet classes it loads:

    sbt "scarlet-tests/testOnly com.ewoodbury.scarlet.sql.TestFirstQueryClasses"

It also checks that `first-query.txt` names classes that exist and covers what a
plain query needs. The limits are in that test (640 named classes and 580
lambdas today). The count depends on the code, not on the speed of the machine.

Two things cut the count and the time:

- **Preloading.** `Preload` links the classes of `first-query.txt` on two spare
  threads while the caller parses and binds its first query. No class is
  initialised on those threads, and they are daemons. Set
  `-Dscarlet.preload=false` to turn it off. On a single-CPU machine it does
  nothing.
- **Fewer classes on the start path.** Function tables and helper objects that
  a plain query does not use no longer make classes or lambdas at start.

Measured with `Latency` (tiny Parquet query, `LATENCY_WARM=0`, JDK 21, median of
5 fresh processes):

| Build | `first_ms` | `jvm_ms` | classes loaded |
| --- | ---: | ---: | ---: |
| `main` before the change | 536 | 629 | 3849 |
| with preloading and fewer classes | 252 | 345 | 3512 |
| the same with a class archive | 171 | 188 | 3366 |

Earlier 10-process medians on the same laptop were 561 ms, 270 ms and 177 ms.
Runs 2 to 21 stay around 3.2 ms in all three cases.

## Class archives

The JVM can write the classes it loaded to a file and map them back on the next
run, so later processes do not verify and link them again.

### JDK 17 and 21: `-XX:ArchiveClassesAtExit`

Run the program once with `-XX:ArchiveClassesAtExit` to write the archive, then
run later processes with `-XX:SharedArchiveFile` to use it. Put the classpath
of `scarlet-bench` test scope in `CP` (for example from
`sbt "export scarlet-bench/Test/fullClasspath"`):

    # write the archive (first run, slower)
    java -Xmx1g -XX:ArchiveClassesAtExit=scarlet.jsa -cp "$CP" \
      com.ewoodbury.scarlet.execution.Latency child scarlet parquet nation.parquet

    # later runs
    java -Xmx1g -XX:SharedArchiveFile=scarlet.jsa -cp "$CP" \
      com.ewoodbury.scarlet.execution.Latency child scarlet parquet nation.parquet

Measured with `LATENCY_WARM=0`:

| JDK | no archive | with archive |
| --- | ---: | ---: |
| 17.0.16 | 254 ms | 167 ms |
| 21.0.7 | 252 ms | 171 ms |

Write the archive with the same JVM version and classpath that will use it;
otherwise the JVM ignores it and starts normally.

### JDK 19 and later: `-XX:+AutoCreateSharedArchive`

One flag writes the archive on the first run and uses it afterwards:

    java -Xmx1g -XX:+AutoCreateSharedArchive -XX:SharedArchiveFile=scarlet.jsa -cp "$CP" \
      com.ewoodbury.scarlet.execution.Latency child scarlet parquet nation.parquet

Tested on JDK 21.0.7: the first run created the 22 MB archive (`first_ms` 258),
the next run used it (`first_ms` 171).

### JDK 24 and later: the AOT cache

JDK 24 has a new ahead-of-time class cache with three commands:

    java -Xmx1g -XX:AOTMode=record -XX:AOTConfiguration=scarlet.aotconf -cp "$CP" \
      com.ewoodbury.scarlet.execution.Latency child scarlet parquet nation.parquet
    java -Xmx1g -XX:AOTMode=create -XX:AOTConfiguration=scarlet.aotconf -XX:AOTCache=scarlet.aot -cp "$CP"
    java -Xmx1g -XX:AOTCache=scarlet.aot -cp "$CP" \
      com.ewoodbury.scarlet.execution.Latency child scarlet parquet nation.parquet

Tested on JDK 24.0.1: the 33 MB cache took `first_ms` from 289 ms to 206 ms.

**Not tested:** JDK 25's cache that also keeps JIT profiles (only JDK 17, 21 and
24 were installed on this laptop), and Windows or Linux. Measure them before
quoting numbers.

## In an existing JVM application

An application that already runs a JVM pays none of the start of the JVM
itself. Scarlet adds the first-query cost once (252 ms without an archive,
171 ms with one) and around 3 ms per query for the first few hundred, falling
below 1 ms once warm. The archive can include Scarlet's classes alongside the
application's own if the archive is written from the whole classpath.

A public `warmUp()` method that runs a tiny built-in query at application start
would let a latency-sensitive service pay the first-query cost before it serves
traffic. It is new API and **not implemented**; the numbers above suggest its
benefit but no further measurement was made. Ethan must approve the signature
before any code is written.

## GraalVM native image

Not tried. Likely blockers to expect: `MethodHandles.privateLookupIn` in several
files, lambda reflection (`FunctionWitness`, `PredicatePlan`), about 300
`productElement` calls, and generated classes that the preload list names.
A trial should list what actually fails on a small example application.

## Harness wiring (proposal, not done)

A `latency` part of the harness, off by default, could run the `Latency`
program against the built jars on the benchmark host: the tiny file, memory and
prepared cases for both engines, 1 and 16 callers, and report `first_ms`,
`jvm_ms`, classes, runs 2 to 21 and warm p50/p99. A scored run should require
two runs of one commit to agree within 10%.
