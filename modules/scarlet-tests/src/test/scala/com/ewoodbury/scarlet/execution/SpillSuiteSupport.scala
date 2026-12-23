package com.ewoodbury.scarlet.execution

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}

import org.scalatest.{BeforeAndAfterEach, Suite}

import com.ewoodbury.scarlet.core.internal.EngineConfig

/**
 * Shared conf snapshot, row-count fixtures, and the UTF-8 length helper for the spill suite
 * family. Suites take the snapshot at construction and restore it in their own `afterEach` bodies,
 * so the trait carries no lifecycle behavior beyond the [[BeforeAndAfterEach]] hook they override;
 * it extends that hook so the suites need not mix it in separately.
 */
trait SpillSuiteSupport extends BeforeAndAfterEach:
  this: Suite =>

  protected val originalConf = EngineConfig.get

  protected val twoPassRows = 64

  protected val spillingRows = 9

  protected val fittingRows = 8

  protected val hotCopies = 4

  protected val morselRows = 4

  protected val accent = "é"

  protected val decomposed = "e\u0301"

  protected val emoji = "😀"

  protected def utf8Length(text: String): Long =
    text.getBytes(StandardCharsets.UTF_8).length.toLong

  /**
   * Run `body` in a fresh spill directory with spill enablement, budget, and directory set from
   * the snapshot and `extra` applied on top. The spill registry is reset before the conf is set
   * and again on restore, and the directory tree is deleted afterwards.
   */
  protected def withSpillConf[A](
      prefix: String,
      reset: () => Unit,
      enabled: Boolean,
      budget: Long,
      extra: EngineConfig => EngineConfig = identity,
  )(body: Path => A): A =
    val dir = Files.createTempDirectory(prefix)
    reset()
    EngineConfig.set(
      extra(
        originalConf.copy(
          spillEnabled = enabled,
          spillBudgetBytes = budget,
          spillDirectory = dir.toString,
        ),
      ),
    )
    try body(dir)
    finally
      EngineConfig.set(originalConf)
      reset()
      SuiteFixtures.deleteTree(dir)
