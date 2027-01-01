package com.ewoodbury.scarlet.sql

/** The full checked-query corpus. Runs nightly, not in the default test run. */
final class TestCheckedQueryCorpus extends CheckedQueryCorpusBase:
  def cases: Vector[CorpusCase] = CheckedQueryCorpusCases.all
