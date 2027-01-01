package com.ewoodbury.scarlet.javaapi

import java.lang.invoke.MethodHandles
import java.nio.file.Path

import scala.annotation.unused

import com.ewoodbury.scarlet.core.{EngineOptions as CoreEngineOptions, SpillOptions}
import com.ewoodbury.scarlet.javaapi.internal.EngineOptionsHandles

/**
 * Settings for a new engine, with Java types at the boundary: the worker thread count, and a
 * shared spill cap and folder. Build one with [[EngineOptions.builder]]; the default is four
 * threads with spilling on at the default disk cap.
 */
final class EngineOptions private[javaapi] (@unused private val options: CoreEngineOptions)

/** Builds [[EngineOptions]] values. */
object EngineOptions:
  EngineOptionsHandles.install(MethodHandles.lookup())

  /** Starts a builder with every field at its default. */
  def builder(): Builder =
    val default = CoreEngineOptions()
    new Builder(
      default.threads,
      default.spill.map(spill => (spill.directory, spill.maxBytes)),
    )

  /** Sets the fields one at a time and builds the options. */
  final class Builder private[javaapi] (threads: Int, spill: Option[(Path, Long)]):

    /** The number of worker threads the engine owns; must be 1 or more. */
    def threads(value: Int): Builder =
      new Builder(value, spill)

    /**
     * Turns spilling on with one shared cap for all queries of the engine. `maxBytes` must be
     * positive; `directory` is made when missing.
     */
    def spillTo(directory: Path, maxBytes: Long): Builder =
      new Builder(threads, Some((directory, maxBytes)))

    /** Turns spilling off. */
    def spillOff(): Builder =
      new Builder(threads, None)

    /** Builds the options; every field left unset keeps its default. */
    def build(): EngineOptions =
      new EngineOptions(
        CoreEngineOptions(
          threads = threads,
          spill = spill.map((directory, maxBytes) => SpillOptions(maxBytes, directory)),
        ),
      )
