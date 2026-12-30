# Security policy

## Reporting a vulnerability

Please report security vulnerabilities privately through GitHub's private vulnerability
reporting for this repository: open the **Security** tab of
[`ewoodbury/scarlet`](https://github.com/ewoodbury/scarlet) and choose **Report a
vulnerability**, or go directly to
<https://github.com/ewoodbury/scarlet/security/advisories/new>. Do not open a public issue for
an unfixed vulnerability.

## Supported versions

Scarlet is pre-1.0. The only version that exists is `0.1.0-SNAPSHOT`, built from source with
sbt; no artifact is served from a remote repository yet. There are no released versions and
therefore no supported-release line: fixes land on `main`.

## Scope: Scarlet is not a sandbox

Scarlet executes user-supplied Scala functions and SQL text **in the same JVM as the engine**.
SQL statements are parsed with [jsqlparser](https://github.com/JSQLParser/JSqlParser) (version
5.3, pinned in `build.sbt`) and converted into the engine's plan trees; the typed Scala API takes
arbitrary functions. Nothing isolates that code from the rest of the process: a malicious or
buggy user function can read and write anything the JVM can reach. Run Scarlet only with input
and code you trust.

## Resource limits that exist today

Process-wide defaults live in `EngineConfig` (`modules/scarlet-core`), installed on an engine
instance with `ScarletEngine(conf)`; the ones that bound resource use, with their real names
and defaults:

| setting | default | what it bounds |
| --- | --- | --- |
| `spillEnabled` | `false` | Disk spill is opt-in. A query does not spill unless this is turned on. |
| `spillBudgetBytes` | 64 MiB | The retained-size estimate at which a spilling operator starts writing to disk. |
| `spillMaxFiles` | 1024 | Cap on spill files per spilling operator; exceeding it throws. |
| `spillMaxBytes` | 8 GiB | Cap on spill bytes per spilling operator; exceeding it throws. |
| `broadcastBuildBudgetBytes` | 64 MiB | Budget for the broadcast-hash-join build side. |
| `threadPoolSize` | 4 | Width of the local row-path task pool, and the default width of the morsel (columnar) pool. |
| `scarlet.memory.limit` (system property) | half the max heap | Shared cap on what all queries in the process may take from the memory pool at once. A share such as `50%` or a size such as `512m`. Read once, at the first query. |

The full list, with the meaning of each field, is in the `EngineConfig` source.

Per-query bounds are set with `QueryOptions`, which never mutates the process-wide settings:

```scala
import com.ewoodbury.scarlet.core.{CancellationToken, QueryOptions}
import scala.concurrent.duration.*

val options = QueryOptions.default.copy(
  timeout = Some(30.seconds),
  cancellation = Some(new CancellationToken()),
  memoryLimitBytes = Some(64L * 1024 * 1024),
  maxInputRows = Some(1_000_000),
  maxResultRows = Some(10_000),
)
```

Every field defaults to no limit, no timeout, and no cancellation. `timeout` and
`cancellation` work through one cooperative token: a timeout fires the query's
`CancellationToken` when it elapses, and `CancellationToken.cancel()` fires it from any
thread. The query fails at its next checkpoint — query start, a task attempt, or a morsel
dispatch — with `java.util.concurrent.TimeoutException` for a timeout or
`com.ewoodbury.scarlet.core.ScarletCancellationException` for an explicit cancel, and those
failures are never retried. Cancellation is cooperative: a single long user function cannot
be preempted, and a token that fires after the query's last checkpoint stops nothing already
past it. `memoryLimitBytes` bounds the accounted working set (the group, sort, and live
column-batch reservations), not the whole heap; exceeding it fails the query with
`MemoryLimitExceededException`. `maxInputRows` and `maxResultRows` fail the action with
`RowLimitExceededException` when exceeded. The Java API exposes the same bounds through
`QueryOptions.builder()`.

## Limits that do not exist yet

Stated plainly, so no one assumes otherwise:

- **No sandboxing or isolation** of user code, as described above. Timeouts and cancellation
  bound how long a query runs, not what user code may do while it runs.
