package com.ewoodbury.scarlet.execution

import java.sql.{DriverManager, ResultSet, ResultSetMetaData, Types}

import scala.util.Using

import com.ewoodbury.scarlet.columnar.internal.ClosedKernelRefusal
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.EngineConfig
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Runs one seed, or a range, of [[CorrectnessGen]] against DuckDB.
 *
 * Unordered results are sorted before they are compared. Integers compare as numbers, so an
 * `Int32` and an `Int64` of the same value match. A matching number with a different kind is
 * `kind`, not a wrong answer and not an agreement. Names are compared only when the numbers match.
 * A wrong answer stops a range. Refusals and kind or name gaps do not.
 *
 * {{{
 * sbt -J-Xmx4g "scarlet-tests/Test/runMain com.ewoodbury.scarlet.execution.CorrectnessSearch 1"
 * sbt -J-Xmx4g "scarlet-tests/Test/runMain com.ewoodbury.scarlet.execution.CorrectnessSearch 1 50"
 * }}}
 *
 * The second form is inclusive. Exit 0 is no wrong answer and no error. Exit 2 is a wrong answer.
 * Exit 1 is an error. Exit 3 is a bad argument.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Var",
    "org.wartremover.warts.SeqApply",
  ),
)
object CorrectnessSearch:

  enum Status:
    case Agreed, Refused, Wrong, Error, Kind, Name

  final case class Result(
      seed: Long,
      status: Status,
      rows: Int,
      shape: String,
      millis: Long,
      settings: String,
      sql: String,
      detail: String,
  )

  def main(args: Array[String]): Unit =
    val code = args match
      case Array(one) =>
        val result = runSeed(one.toLong)
        printResult(result)
        exitCode(result.status)
      case Array(from, until) =>
        runRange(from.toLong, until.toLong)
      case _ =>
        Console.err.println(
          "usage: CorrectnessSearch <seed> | CorrectnessSearch <from> <until>",
        )
        3
    sys.exit(code)

  /** Inclusive. Stops at the first wrong answer. An earlier error still fails the range. */
  def runRange(from: Long, until: Long): Int =
    var seed = from
    var code = 0
    var stop = false
    while seed <= until && !stop do
      val result = runSeed(seed)
      printResult(result)
      if result.status == Status.Wrong then
        code = 2
        stop = true
      else if result.status == Status.Error && code == 0 then code = 1
      seed += 1
    code

  def runSeed(seed: Long): Result =
    ExecutionModuleSupport.initialize()
    val generated = CorrectnessGen.generate(seed)
    val started = System.nanoTime()
    val outcome = run(generated)
    val millis = (System.nanoTime() - started) / 1000000L
    Result(
      seed,
      outcome._1,
      generated.rows,
      CorrectnessGen.shapeName(generated.shape),
      millis,
      generated.settings.text,
      generated.sql,
      outcome._2,
    )

  /** A finished answer, or a refusal or error that stops the comparison. */
  private enum Held:
    case Table(answer: Answer)
    case Stopped(result: (Status, String))

  private def run(generated: CorrectnessGen.Generated): (Status, String) =
    scarletHeld(generated) match
      case Held.Stopped(done) => done
      case Held.Table(rows) =>
        duckHeld(generated) match
          case Held.Stopped(done) => done
          case Held.Table(other) => compare(rows, other)

  private def scarletHeld(generated: CorrectnessGen.Generated): Held =
    try Held.Table(scarletRows(generated))
    catch
      case failure: ScarletUserException => Held.Stopped(refused(failure))
      case failure: ScarletUnsupportedException => Held.Stopped(refused(failure))
      case failure: ScarletResourceException => Held.Stopped(refused(failure))
      case failure: ClosedKernelRefusal => Held.Stopped(refused(failure))
      case failure: Throwable =>
        Held.Stopped((Status.Error, oneLine(shown(failure))))

  private def duckHeld(generated: CorrectnessGen.Generated): Held =
    try Held.Table(duckRows(generated))
    catch
      case failure: Throwable =>
        Held.Stopped((Status.Error, "duck " + oneLine(shown(failure))))

  private def scarletRows(generated: CorrectnessGen.Generated): Answer =
    val settings = generated.settings
    val base = EngineConfig.get
    EngineConfig.withOverride(
      base.copy(
        threadPoolSize = settings.threads,
        columnarBatchSize = settings.batch,
        optimize = settings.optimize,
        columnarExecution = settings.columnar,
        spillEnabled = settings.spill,
        spillBudgetBytes = if settings.spill then settings.spillBudget else base.spillBudgetBytes,
      ),
    ) {
      Sql.run(generated.sql, Map("t" -> generated.table)) match
        case QueryResult.Rows(found) =>
          val rows = found.collect().toVector
          val names = rows.headOption.map(_.fields.map(_.name)).getOrElse(Vector.empty[String])
          Answer(names, rows.map(_.cells))
        case QueryResult.Value(value, _) =>
          val cell = value match
            case Some(number) => Cell.Int64(number)
            case None => Cell.Null
          Answer(Vector("value"), Vector(Vector(cell)))
    }

  private def duckRows(generated: CorrectnessGen.Generated): Answer =
    val _ = Class.forName("org.duckdb.DuckDBDriver")
    Using.resource(DriverManager.getConnection("jdbc:duckdb:")) { connection =>
      Using.resource(connection.createStatement()) { statement =>
        val _ = statement.execute(ddl(generated))
      }
      insert(connection, generated)
      Using.resource(connection.createStatement()) { statement =>
        Using.resource(statement.executeQuery(generated.sql))(read)
      }
    }

  private def ddl(generated: CorrectnessGen.Generated): String =
    val columns = generated.columns
      .map { column =>
        val sqlType = column.kind match
          case CorrectnessGen.GenKind.Int32 => "INTEGER"
          case CorrectnessGen.GenKind.Int64 => "BIGINT"
        s"${q(column.name)} $sqlType"
      }
      .mkString(", ")
    s"create table ${q("t")} ($columns)"

  private def insert(connection: java.sql.Connection, generated: CorrectnessGen.Generated): Unit =
    val columns = generated.columns
    if columns.nonEmpty && generated.rows > 0 then
      val marks = columns.map(_ => "?").mkString(", ")
      Using.resource(
        connection.prepareStatement(s"insert into ${q("t")} values ($marks)"),
      ) { insert =>
        var row = 0
        while row < generated.rows do
          var ordinal = 0
          while ordinal < columns.length do
            bind(insert, ordinal + 1, columns(ordinal), row)
            ordinal += 1
          insert.addBatch()
          if row % 2048 == 2047 then
            val _ = insert.executeBatch()
          row += 1
        val _ = insert.executeBatch()
      }

  private def bind(
      insert: java.sql.PreparedStatement,
      index: Int,
      column: CorrectnessGen.ColumnData,
      row: Int,
  ): Unit =
    if !column.present(row) then
      val sqlType = column.kind match
        case CorrectnessGen.GenKind.Int32 => Types.INTEGER
        case CorrectnessGen.GenKind.Int64 => Types.BIGINT
      insert.setNull(index, sqlType)
    else
      column.kind match
        case CorrectnessGen.GenKind.Int32 => insert.setInt(index, column.values(row).toInt)
        case CorrectnessGen.GenKind.Int64 => insert.setLong(index, column.values(row))

  private def read(results: ResultSet): Answer =
    val meta = results.getMetaData
    val width = meta.getColumnCount
    val names = Vector.tabulate(width)(ordinal => meta.getColumnLabel(ordinal + 1))
    var rows = List.empty[Vector[Cell]]
    while results.next() do
      var cells = List.empty[Cell]
      var ordinal = width
      while ordinal >= 1 do
        cells = cellOf(results, meta, ordinal) :: cells
        ordinal -= 1
      rows = cells.toVector :: rows
    Answer(names, rows.reverse.toVector)

  private def cellOf(results: ResultSet, meta: ResultSetMetaData, ordinal: Int): Cell =
    val raw = results.getObject(ordinal)
    if results.wasNull then Cell.Null
    else
      meta.getColumnType(ordinal) match
        case Types.INTEGER | Types.SMALLINT | Types.TINYINT =>
          Cell.Int32(results.getInt(ordinal))
        case Types.BIGINT => Cell.Int64(results.getLong(ordinal))
        case Types.DECIMAL | Types.NUMERIC => decimalCell(results.getBigDecimal(ordinal))
        case Types.OTHER => otherCell(raw)
        case other =>
          throw new IllegalArgumentException(
            s"duckdb jdbc type $other class ${raw.getClass.getName}",
          )

  /** DuckDB `sum` of a bigint comes back as a huge integer under JDBC type `OTHER`. */
  private def otherCell(raw: AnyRef): Cell = raw match
    case number: java.math.BigInteger => Cell.Int64(number.longValueExact)
    case number: java.math.BigDecimal => decimalCell(number)
    case _ =>
      throw new IllegalArgumentException(
        s"duckdb jdbc type ${Types.OTHER} class ${raw.getClass.getName}",
      )

  private def decimalCell(value: java.math.BigDecimal): Cell =
    val fixed = if value.scale < 0 then value.setScale(0) else value
    val scale = fixed.scale
    val unscaled = fixed.unscaledValue.longValueExact
    val precision = math.max(1, math.max(scale + 1, decimalDigits(unscaled)))
    Cell.Decimal(math.min(18, precision), scale, unscaled)

  /** Digit count of a scaled long. `Long.MinValue` has 19 digits and does not negate. */
  private def decimalDigits(unscaled: Long): Int =
    if unscaled == Long.MinValue then 19
    else
      var rest = if unscaled < 0 then -unscaled else unscaled
      var count = 1
      while rest > 9L do
        rest /= 10L
        count += 1
      count

  private final case class Answer(names: Vector[String], rows: Vector[Vector[Cell]])

  private def compare(left: Answer, right: Answer): (Status, String) =
    val scarlet = sorted(left.rows)
    val duck = sorted(right.rows)
    if scarlet.length != duck.length then
      (
        Status.Wrong,
        s"row count ${scarlet.length} vs ${duck.length}; ${sample(scarlet, duck)}",
      )
    else
      firstValueDiff(scarlet, duck) match
        case Some(detail) => (Status.Wrong, detail)
        case None if left.names.nonEmpty && left.names != right.names =>
          (Status.Name, s"names ${left.names.mkString(",")} vs ${right.names.mkString(",")}")
        case None if kindDiff(scarlet, duck) =>
          (Status.Kind, "same numbers, different kinds")
        case None =>
          (Status.Agreed, s"rows ${scarlet.length}")

  private def firstValueDiff(
      scarlet: Vector[Vector[Cell]],
      duck: Vector[Vector[Cell]],
  ): Option[String] =
    var at = 0
    var found: Option[String] = None
    while at < scarlet.length && found.isEmpty do
      if !sameRow(scarlet(at), duck(at)) then
        val note =
          if swapped(scarlet(at), duck(at)) then " columns swapped" else ""
        found = Some(s"row $at scarlet ${show(scarlet(at))} duck ${show(duck(at))}$note")
      at += 1
    found

  private def kindDiff(
      scarlet: Vector[Vector[Cell]],
      duck: Vector[Vector[Cell]],
  ): Boolean =
    var at = 0
    var differs = false
    while at < scarlet.length && !differs do
      val left = scarlet(at)
      val right = duck(at)
      var column = 0
      while column < left.length && column < right.length && !differs do
        if kindTag(left(column)) != kindTag(right(column)) then differs = true
        column += 1
      at += 1
    differs

  private def sameRow(left: Vector[Cell], right: Vector[Cell]): Boolean =
    left.length == right.length && {
      var at = 0
      var same = true
      while at < left.length && same do
        if !sameValue(left(at), right(at)) then same = false
        at += 1
      same
    }

  private def sameValue(left: Cell, right: Cell): Boolean =
    (numberOf(left), numberOf(right)) match
      case (Some(a), Some(b)) => a.compareTo(b) == 0
      case _ =>
        (left, right) match
          case (Cell.Null, Cell.Null) => true
          case _ => false

  private def swapped(left: Vector[Cell], right: Vector[Cell]): Boolean =
    left.length == 2 && right.length == 2 && sameValue(left(0), right(1)) &&
      sameValue(left(1), right(0)) && !sameRow(left, right)

  private def numberOf(cell: Cell): Option[java.math.BigDecimal] = cell match
    case Cell.Int32(value) => Some(java.math.BigDecimal.valueOf(value.toLong))
    case Cell.Int64(value) => Some(java.math.BigDecimal.valueOf(value))
    case Cell.Decimal(_, scale, unscaled) => Some(java.math.BigDecimal.valueOf(unscaled, scale))
    case _ => None

  private def kindTag(cell: Cell): String = cell match
    case Cell.Null => "null"
    case Cell.Int32(_) => "int32"
    case Cell.Int64(_) => "int64"
    case Cell.Decimal(precision, scale, _) => s"decimal($precision,$scale)"
    case Cell.Float64(_) => "float64"
    case Cell.Float32(_) => "float32"
    case Cell.Bool(_) => "bool"
    case Cell.Utf8(_) => "utf8"
    case Cell.Date(_) => "date"
    case Cell.Timestamp(_) => "timestamp"
    case Cell.Time(_) => "time"
    case Cell.Binary(_) => "binary"
    case Cell.Uuid(_, _) => "uuid"

  private def sorted(rows: Vector[Vector[Cell]]): Vector[Vector[Cell]] =
    rows.sortWith((left, right) => compareRows(left, right) < 0)

  private def compareRows(left: Vector[Cell], right: Vector[Cell]): Int =
    val width = math.min(left.length, right.length)
    var at = 0
    var found = 0
    while at < width && found == 0 do
      found = compareCells(left(at), right(at))
      at += 1
    if found != 0 then found else left.length.compare(right.length)

  private def compareCells(left: Cell, right: Cell): Int =
    (numberOf(left), numberOf(right)) match
      case (Some(a), Some(b)) =>
        val compared = a.compareTo(b)
        if compared != 0 then compared else kindTag(left).compare(kindTag(right))
      case (None, None) =>
        (left, right) match
          case (Cell.Null, Cell.Null) => 0
          case (Cell.Null, _) => -1
          case (_, Cell.Null) => 1
          case _ => showCell(left).compare(showCell(right))
      case (Some(_), None) => -1
      case (None, Some(_)) => 1

  private def sample(
      scarlet: Vector[Vector[Cell]],
      duck: Vector[Vector[Cell]],
  ): String =
    s"first scarlet ${scarlet.headOption.map(show).getOrElse("none")} " +
      s"duck ${duck.headOption.map(show).getOrElse("none")}"

  private def show(row: Vector[Cell]): String = row.map(showCell).mkString("[", ",", "]")

  private def showCell(cell: Cell): String = cell match
    case Cell.Null => "null"
    case Cell.Int32(value) => s"$value"
    case Cell.Int64(value) => s"$value"
    case Cell.Decimal(precision, scale, unscaled) => s"d$precision,$scale,$unscaled"
    case Cell.Bool(value) => s"$value"
    case Cell.Float64(value) => s"$value"
    case Cell.Float32(value) => s"$value"
    case Cell.Utf8(value) => value
    case Cell.Date(value) => s"date $value"
    case Cell.Timestamp(value) => s"ts $value"
    case Cell.Time(value) => s"time $value"
    case Cell.Binary(_) => "binary"
    case Cell.Uuid(msb, lsb) => s"uuid $msb,$lsb"

  private def refused(failure: Throwable): (Status, String) =
    (Status.Refused, oneLine(Option(failure.getMessage).getOrElse("")))

  private def printResult(result: Result): Unit =
    println(
      s"${result.seed}\t${result.status}\t${result.rows}\t${result.shape}\t" +
        s"${result.millis}\t${result.settings}\t${result.detail}",
    )
    if result.status == Status.Wrong || result.status == Status.Error then
      println(s"sql ${result.sql}")

  private def exitCode(status: Status): Int = status match
    case Status.Wrong => 2
    case Status.Error => 1
    case _ => 0

  private def shown(failure: Throwable): String =
    val message = Option(failure.getMessage).getOrElse("")
    failure.getClass.getName + " " + message

  private def oneLine(text: String): String =
    val flat = text.replace('\n', ' ').replace('\t', ' ')
    if flat.length <= 240 then flat else flat.take(240)

  private def q(name: String): String = "\"" + name + "\""
