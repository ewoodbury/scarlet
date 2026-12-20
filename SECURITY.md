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

Scarlet exposes configuration knobs in `ScarletConf` (`modules/scarlet-core`). The ones that
bound resource use, with their real names and defaults:

| setting | default | what it bounds |
| --- | --- | --- |
| `spillEnabled` | `false` | Disk spill is opt-in. A query does not spill unless this is turned on. |
| `spillBudgetBytes` | 64 MiB | The retained-size estimate at which a spilling operator starts writing to disk. |
| `spillMaxFiles` | 1024 | Cap on spill files per spilling operator; exceeding it throws. |
| `spillMaxBytes` | 8 GiB | Cap on spill bytes per spilling operator; exceeding it throws. |
| `broadcastBuildBudgetBytes` | 64 MiB | Budget for the broadcast-hash-join build side. |
| `threadPoolSize` | 4 | Width of the local row-path task pool, and the default width of the morsel (columnar) pool. |

The full list, with the meaning of each field, is in the `ScarletConf` source.

## Limits that do not exist yet

Stated plainly, so no one assumes otherwise:

- **No query timeout.** There is no way to bound how long a query may run.
- **No cancellation.** A running query cannot be cancelled; the only timeouts in the codebase
  are internal waits when a pool is shut down.
- **No sandboxing or isolation** of user code, as described above.

Adding a timeout or cancellation mechanism is future work, not current behavior.
