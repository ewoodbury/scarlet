package com.ewoodbury.scarlet.javaapi

import java.lang.invoke.MethodHandles

import scala.annotation.unused

import com.ewoodbury.scarlet.core.EngineOptions as CoreEngineOptions
import com.ewoodbury.scarlet.javaapi.internal.EngineOptionsHandles

/**
 * Settings for a new engine, with Java types at the boundary: the worker thread count. Build one
 * with [[EngineOptions.builder]]; the default is four threads.
 */
final class EngineOptions private[javaapi] (@unused private val options: CoreEngineOptions)

/** Builds [[EngineOptions]] values. */
object EngineOptions:
  EngineOptionsHandles.install(MethodHandles.lookup())

  /** Starts a builder with every field at its default. */
  def builder(): Builder =
    new Builder(CoreEngineOptions().threads)

  /** Sets the fields one at a time and builds the options. */
  final class Builder private[javaapi] (threads: Int):

    /** The number of worker threads the engine owns; must be 1 or more. */
    def threads(value: Int): Builder =
      new Builder(value)

    /** Builds the options; every field left unset keeps its default. */
    def build(): EngineOptions =
      new EngineOptions(CoreEngineOptions(threads = threads))
