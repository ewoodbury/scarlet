package com.ewoodbury.scarlet.runtime

import java.nio.file.{FileSystems, Files, Path}

import scala.jdk.CollectionConverters.*
import scala.util.Using

import org.objectweb.asm.ClassReader
import org.objectweb.asm.tree.analysis.{Analyzer, BasicInterpreter}
import org.objectweb.asm.tree.{ClassNode, JumpInsnNode, LineNumberNode, MethodNode}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.Dataset
import com.ewoodbury.scarlet.columnar.internal.ColumnBatch
import com.ewoodbury.scarlet.core.Cell
import com.ewoodbury.scarlet.execution.QueryContext
import com.ewoodbury.scarlet.parquet.ParquetReader
import com.ewoodbury.scarlet.sql.Sql

/**
 * HotSpot cannot replace a running loop with compiled code while a value waits on the operand
 * stack, so a method that is called once and loops over every row stays in the interpreter, about
 * thirty times slower. That happens when a loop is written inside an expression: in the
 * initializer of a field, in an argument, or in a `finally` after a result. Put the loop in a
 * method of its own, or assign its result to a `val` first.
 */
class TestCompiledLoops extends AnyFlatSpec with Matchers:

  private val modules: Vector[Class[?]] = Vector(
    classOf[Cell],
    classOf[ColumnBatch],
    classOf[QueryContext],
    classOf[Dataset[?]],
    ParquetReader.getClass,
    Sql.getClass,
    ScarletRuntime.getClass,
  )

  "a loop of the engine" should "start with an empty operand stack" in {
    val found = modules.flatMap(one => classesOf(one).flatMap(loops))
    found shouldBe empty
  }

  it should "be found by this check when it does not" in {
    val own = classesOf(classOf[TestCompiledLoops.Sample]).filter(_.name.endsWith("$Sample"))
    own.flatMap(loops).size shouldBe 1
  }

  private def classesOf(one: Class[?]): Vector[ClassNode] =
    val at = Path.of(one.getProtectionDomain.getCodeSource.getLocation.toURI)
    if Files.isDirectory(at) then read(at)
    else Using.resource(FileSystems.newFileSystem(at))(jar => read(jar.getPath("/")))

  private def read(root: Path): Vector[ClassNode] =
    Using.resource(Files.walk(root)) { files =>
      files.iterator.asScala
        .filter(_.toString.endsWith(".class"))
        .map { file =>
          val node = new ClassNode
          new ClassReader(Files.readAllBytes(file)).accept(node, 0)
          node
        }
        .toVector
    }

  private def loops(owner: ClassNode): Vector[String] =
    owner.methods.asScala.toVector.filter(backward(_).nonEmpty).flatMap { method =>
      val frames = new Analyzer(new BasicInterpreter).analyze(owner.name, method)
      backward(method).distinct
        .filter(at => Option(frames(at)).exists(_.getStackSize > 0))
        .map(at => s"${owner.name}.${method.name}:${line(method, at)}")
    }

  /** Where the jumps go that lead back. */
  private def backward(method: MethodNode): Vector[Int] =
    method.instructions.iterator.asScala.zipWithIndex.collect {
      case (jump: JumpInsnNode, at) if method.instructions.indexOf(jump.label) <= at =>
        method.instructions.indexOf(jump.label)
    }.toVector

  private def line(method: MethodNode, from: Int): Int =
    method.instructions.iterator.asScala
      .drop(from)
      .collectFirst { case node: LineNumberNode => node.line }
      .getOrElse(-1)

object TestCompiledLoops:

  /** A loop in the initializer of a field. */
  @SuppressWarnings(Array("org.wartremover.warts.Var", "org.wartremover.warts.While"))
  final class Sample(rows: Int):
    val sum: Long =
      var total = 0L
      var row = 0
      while row < rows do
        total += row
        row += 1
      total
