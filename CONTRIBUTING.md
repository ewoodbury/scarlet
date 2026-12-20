# Contributing to Scarlet

Thanks for your interest. Scarlet is a single-node data processing engine in Scala 3. This
document covers what you need to build, test, and submit a change. The workflow rules live in
[`AGENTS.md`](AGENTS.md); the module map, plan shapes, and routing rules live in
[`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md).

## Requirements

- JDK 17 or newer. The build emits JDK 17 bytecode (`-release:17`) even on newer JDKs, and CI
  runs on JDK 17 and JDK 25.
- Scala 3.10.1 (set in `build.sbt`).
- sbt 1.10.11 (set in `project/build.properties`).

## Build

```sh
sbt compile    # build every module
```

## The full gate

Run this before opening a pull request:

```sh
sbt ";checkFileLength; scalafixAll --check; scalafmtCheck; test"
```

- `checkFileLength` fails any Scala file above 1,200 lines. 1,200 is allowed; aim near 1,000.
- `scalafixAll --check` fails on import-order diffs and other fixes. `make lint` rewrites
  formatting; `make test-lint` only checks.
- `scalafmtCheck` checks formatting. Format the files you touched, never a global rewrite.
- `test` runs the aggregated ScalaTest suite. `scarlet-tests` runs in two forked JVMs; a warm
  full run is a few minutes.

CI runs the same pieces: `make test-lint`, `sbt test`, PerfCheck (`make perf-check`), then
`make test-spill`.

## The zero-warning bar

Every module compiles with global `-Werror`, `-deprecation`, `-feature`, `-unchecked`,
`-Wunused:all`, and (for main sources) `-Wvalue-discard` and `-Wnonunit-statement`; the
`-Wconf` settings in `build.sbt` promote deprecation, feature, unchecked, and selected diagnostic
warnings to errors. WartRemover runs with `wartremoverErrors` across all projects: the enforced
set and its exclusions are defined at the top of `build.sbt`, and `Wart.Any` and
`Wart.AsInstanceOf` are errors — the named erasure boundaries are the only exceptions, each
suppressed with a comment (see the "Type erasure policy" section of `docs/ARCHITECTURE.md`).

**A new compiler warning or WartRemover warning is a failed pull request.** Do not silence a
warning with `@SuppressWarnings` unless a real fix is impossible; if you must, keep it narrow
(method-level), comment it, and say so in the pull request.

## The spill suites

```sh
make test-spill
```

The spill suites and the spill bench each run in a forked JVM capped at 128 MB; the launcher sbt
process gets 1 GB so compilation does not compete. The suites force spill with byte budgets and
the bench asserts the file and merge counters, so a path that stops spilling fails on a counter.
The heap cap bounds each forked process (in-memory Off mode and the bench digest included) but is
not itself the spill oracle. The suites are (from the `Makefile`):

- `com.ewoodbury.scarlet.columnar.Test*Spill` (any suite matching that pattern)
- `com.ewoodbury.scarlet.columnar.TestSpillSum`
- `com.ewoodbury.scarlet.columnar.TestSpillStore`
- `com.ewoodbury.scarlet.columnar.TestSortMergeRuns`
- `com.ewoodbury.scarlet.execution.TestRankSplitRuns`
- `com.ewoodbury.scarlet.execution.TestRankSplitLongRuns`
- `com.ewoodbury.scarlet.execution.TestStringSortSpill`
- `com.ewoodbury.scarlet.execution.TestSelectionSort`
- `com.ewoodbury.scarlet.execution.TestWideStageSpill`
- `com.ewoodbury.scarlet.execution.TestWideStageSpillHeap`

plus `com.ewoodbury.scarlet.execution.SpillBench`. `SPILL_SUITE_FLOOR` is 19; raise it when you
add a spill suite, because `testOnly` exits 0 on a name it cannot find.

## Documentation and benchmarks

```sh
sbt doc                        # must finish with no "Couldn't resolve a member" warnings
sbt "scarlet-bench/Test/compile"   # the benchmark sources must compile
```

Recorded benchmark numbers live in [`docs/BENCHMARKS.md`](docs/BENCHMARKS.md) and
[`docs/CROSS-ENGINE.md`](docs/CROSS-ENGINE.md). Never edit a recorded number to fit a new run;
add a new dated section.

## Branches and pull requests

- Cut a branch from current `origin/main`. One branch owns a file while it is open.
- Commit in your worktree. Push and open the pull request after the gates for that change have
  passed.
- One imperative sentence per commit. Do not amend a commit that has been pushed.
- One pull request per change, against `main`.

## Binary compatibility

The 0.1.x binary-compatibility policy — what is public, what may change before 1.0, and the rules
for changing SPI traits, case classes, enums, and sealed traits — is in
[`docs/BINARY-COMPATIBILITY.md`](docs/BINARY-COMPATIBILITY.md). There is no MiMa gate yet; the doc
records how to check a change by hand.
