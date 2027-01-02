package com.ewoodbury.scarlet.conformance

/** One parsed sqllogictest file, before loop expansion and execution. */
object SqllogicModel:

  enum SortMode:
    case NoSort, RowSort, ValueSort

  final case class Condition(text: String, skipIf: Boolean, line: Int)

  final case class TestBlock(
      kind: String,
      expect: String,
      types: String,
      sort: SortMode,
      connection: Option[String],
      label: Option[String],
      sql: String,
      expected: Vector[String],
      expectedError: String,
      conditions: Vector[Condition],
      line: Int,
  )

  sealed trait Node:
    def conditions: Vector[Condition]
    def line: Int

  final case class TestNode(block: TestBlock) extends Node:
    def conditions: Vector[Condition] = block.conditions
    def line: Int = block.line

  final case class DirectiveNode(
      name: String,
      args: Vector[String],
      conditions: Vector[Condition],
      line: Int,
  ) extends Node

  final case class LoopNode(
      iterator: String,
      tokens: Vector[String],
      start: Int,
      end: Int,
      concurrent: Boolean,
      body: Vector[Node],
      conditions: Vector[Condition],
      line: Int,
  ) extends Node

  enum IncludeResult:
    case Parsed(nodes: Vector[Node])
    case Missing(path: String)

end SqllogicModel
