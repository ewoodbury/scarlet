package com.ewoodbury.scarlet.execution

import org.scalatest.BeforeAndAfterEach
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.core.*

/** The ClickBench hits schema loads one synthetic row. */
class TestHitsLoad extends AnyFlatSpec with Matchers with BeforeAndAfterEach:

  private val original = ScarletConf.get
  private val base = original.copy(
    columnarExecution = true,
    columnarBatchSize = 4,
    threadPoolSize = 2,
    defaultShufflePartitions = 2,
    spillEnabled = false,
  )

  override def beforeEach(): Unit =
    super.beforeEach()
    ExecutionModuleSupport.initialize()
    ScarletConf.set(base)

  override def afterEach(): Unit =
    ScarletConf.set(original)
    ()

  "hits" should "name 105 columns in file order" in {
    val fields = HitsLoad.fields
    fields.size shouldBe 105
    fields.map(_.name).distinct.size shouldBe 105
    kind("WatchID") shouldBe LoadKind.Int64
    kind("EventTime") shouldBe LoadKind.Epoch
    kind("EventDate") shouldBe LoadKind.Day
    kind("Title") shouldBe LoadKind.Utf8
    kind("ClientIP") shouldBe LoadKind.Int64
    kind("URLHash") shouldBe LoadKind.Int64
    fields.lift(0).map(_.name) shouldBe Some("WatchID")
    fields.lift(104).map(_.name) shouldBe Some("CLID")
  }

  "a hits row" should "load a day, a timestamp, and a long past Int32" in {
    val fields = HitsLoad.fields
    val tokens = fields.map { field =>
      if same(field.name, "WatchID") then "7"
      else if same(field.name, "ClientIP") then "3000000000"
      else token(field)
    }
    val text = tokens.mkString("\t")
    val row = DelimitedTable.read(text + "\n", fields, '\t', Vector.empty, 1).collect().toList
    row.size shouldBe 1
    val cells = row.lift(0).map(_.cells).getOrElse(fail("missing row"))
    cells.lift(index("WatchID")) shouldBe Some(Cell.Int64(7L))
    cells.lift(index("ClientIP")) shouldBe Some(Cell.Int64(3000000000L))
    cells.lift(index("EventDate")) shouldBe Some(Cell.Int32(15887))
    cells.lift(index("EventTime")) shouldBe Some(Cell.Int64(15887L * 86400L + 1L))
    cells.lift(index("Title")) shouldBe Some(Cell.Utf8("x"))
  }

  private def kind(name: String): LoadKind =
    HitsLoad.fields.lift(index(name)).map(_.kind).getOrElse(fail(name))

  private def index(name: String): Int =
    val found = HitsLoad.fields.indexWhere(field => same(field.name, name))
    if found < 0 then fail(name) else found

  private def same(left: String, right: String): Boolean =
    left.compareTo(right) == 0

  private def token(field: LoadField): String = field.kind match
    case LoadKind.Int64 => "0"
    case LoadKind.Utf8 => "x"
    case LoadKind.Day => "2013-07-01"
    case LoadKind.Epoch => "2013-07-01 00:00:01"
    case LoadKind.Int32 | LoadKind.Float64 | LoadKind.Bool | LoadKind.Scaled(_) =>
      fail(s"${field.name} is ${field.kind}")
