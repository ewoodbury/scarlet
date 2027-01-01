package com.ewoodbury.scarlet.sql

/** The fast subset of the checked-query corpus, for the normal PR gates. */
final class TestCheckedQueryCorpusFast extends CheckedQueryCorpusBase:
  def cases: Vector[CorpusCase] = CheckedQueryCorpusCases.all.filter(_.fast)
