package com.ewoodbury.scarlet.core.internal

/**
 * A step of a scan worker's loop that the JIT compiles on its own.
 *
 * A step handles thousands of rows, so a call to it costs nothing. But a step that calls the next
 * one is compiled with that one inside it, and with all that follows. Every step then holds a copy
 * of the rest of the scan, takes 0.1 to 0.3 s to compile, and is compiled again when a later query
 * has another shape. All steps are called from [[Apart.go]]. Many classes meet there, so the JIT
 * calls each and inlines none.
 *
 * A caller keeps its step in a field. The JIT looks through a step it can see being made.
 */
private[scarlet] abstract class Apart:
  def run(): Unit

private[scarlet] object Apart:
  def go(step: Apart): Unit = step.run()
