package com.ewoodbury.scarlet.execution

import java.sql.Connection

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.core.Row
import com.ewoodbury.scarlet.sql.Sql

import DuckDbProfile.{NamedSql, Settings, Timed}

/**
 * First-run mode (assignment 1440, `BENCH_MODE=first-run`): one cold run of one engine in a
 * fresh JVM (`PROFILE_FIRST_RUN=1`). The harness launches this once per query, per engine, per
 * repetition. `scarlet` first checks the answer against DuckDB in the same fresh process, then
 * times one cold Scarlet run; `duck` times one cold DuckDB run. Prints
 * `FIRST <suite> <name> <engine> <ms> <status>` for run.sh to collect.
 */
object FirstRun:

  def line(
      connection: Connection,
      query: NamedSql,
      tables: Map[String, Dataset[Row]],
      settings: Settings,
      suite: String,
  ): Option[Timed] =
    if !settings.firstRun then None
    else
      def emit(msText: String, status: String): Timed =
        println(s"FIRST $suite ${query.name} ${settings.firstEngine} $msText $status")
        Timed(
          query.name,
          if settings.firstEngine == "duck" then "" else msText,
          if settings.firstEngine == "duck" then msText else "",
          "",
          DuckDbProfile.hypothesis(query.sql),
          status,
        )
      if settings.firstEngine == "duck" then
        DuckDbProfile.attempt(
          DuckDbProfile.time(0, 1) { () => DuckDbProfile.consumeDuck(connection, query.sql) },
        ) match
          case scala.util.Success(value) => Some(emit(DuckDbProfile.ms(value), "ok"))
          case scala.util.Failure(error) =>
            Some(emit("", "unsupported " + DuckDbProfile.clip(DuckDbProfile.errorText(error))))
      else
        val scarlet = DuckDbProfile.attempt(DuckDbProfile.render(Sql.run(query.sql, tables)))
        val duck = DuckDbProfile.attempt(DuckDbProfile.duckRows(connection, query.sql))
        (scarlet.toOption, duck.toOption) match
          case (Some(left), Some(right)) =>
            DuckDbProfile.timedStatus(query.sql, left, right).orElse(
              DuckDbProfile.tieLimitStatus(connection, query.sql, left, right),
            ) match
              case Some(ok) =>
                DuckDbProfile.attempt(
                  DuckDbProfile.measureScarlet(0, 1) { () => DuckDbProfile.consume(Sql.run(query.sql, tables)) },
                ) match
                  case scala.util.Success(timing) =>
                    Some(emit(DuckDbProfile.ms(timing.medianMs), ok))
                  case scala.util.Failure(error) =>
                    Some(emit("", "unsupported " + DuckDbProfile.clip(DuckDbProfile.errorText(error))))
              case None =>
                Some(emit("", "mismatch " + DuckDbProfile.clip(DuckDbProfile.diffText(left, right))))
          case _ =>
            Some(
              emit(
                "",
                "unsupported " + DuckDbProfile.clip(
                  DuckDbProfile.failureText(scarlet) + " | " + DuckDbProfile.failureText(duck),
                ),
              ),
            )
