package com.ewoodbury.scarlet.execution

import scala.io.Source
import scala.util.Using

import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.{Plan, ScarletConf}
import com.ewoodbury.scarlet.runtime.ScarletRuntime

/** Publish, row-path, and allowlist helpers for the long and string slot stacks. */
trait SlotStackSupport extends Matchers:

  protected def published[A](plan: Plan[A]): Seq[A] =
    ScarletRuntime.get.shuffle.clear()
    val parts =
      ColumnarPlanner.tryRun(plan).getOrElse(fail("columnar path did not publish a batch"))
    parts.flatMap(_.data.toSeq)

  protected def row[A](body: => A): A =
    val current = ScarletConf.get
    try
      ScarletConf.set(current.copy(columnarExecution = false))
      ScarletRuntime.get.shuffle.clear()
      body
    finally
      ScarletConf.set(current)
      ScarletRuntime.get.shuffle.clear()

  protected def allowlistLines: Seq[String] =
    val stream = Option(getClass.getClassLoader.getResourceAsStream("admission-allowlist.txt"))
      .getOrElse(fail("admission-allowlist.txt is missing"))
    Using.resource(Source.fromInputStream(stream, "UTF-8")) { source =>
      source.mkString
        .replace("\r\n", "\n")
        .split("\n")
        .toSeq
        .map(_.trim)
        .filter(line => line.nonEmpty && !line.startsWith("#"))
    }

  /** The fused entry. A blank pin is empty. */
  protected def entry(line: String): String =
    val fields = line.split("\t", -1)
    if (fields.length < 3) then "" else fields(2)
