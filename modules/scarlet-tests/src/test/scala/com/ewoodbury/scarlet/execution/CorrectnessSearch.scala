package com.ewoodbury.scarlet.execution

import java.math.{BigDecimal as JBigDecimal, BigInteger}
import java.nio.file.Files
import java.sql.{DriverManager, ResultSet, ResultSetMetaData, Types}

import scala.util.Using
import scala.util.control.NonFatal

import com.ewoodbury.scarlet.api.internal.DatasetPlans.*
import com.ewoodbury.scarlet.columnar.internal.ClosedKernelRefusal
import com.ewoodbury.scarlet.core.*
import com.ewoodbury.scarlet.core.internal.{EngineConfig, WideFields}
import com.ewoodbury.scarlet.sql.{QueryResult, Sql}

/**
 * Runs one seed, or a range, of [[CorrectnessGen]] against DuckDB.
 *
 * Unordered results are sorted before they are compared. Integers compare as numbers, so an
 * `Int32` and an `Int64` of the same value match. A matching number with a different kind is
 * `Kind`, and differing column names are `Name`; both fail the range and CI test. A Scarlet
 * refusal where DuckDB answers is `Refused` and fails unless it matches an explicit allowlisted
 * refusal (currently only a memory-limit refusal under a drawn spill budget). A DuckDB failure is
 * reported distinctly as `DuckDbError`.
 *
 * {{{
 * sbt -J-Xmx4g "scarlet-tests/Test/runMain com.ewoodbury.scarlet.execution.CorrectnessSearch 1"
 * sbt -J-Xmx4g "scarlet-tests/Test/runMain com.ewoodbury.scarlet.execution.CorrectnessSearch 1 50"
 * }}}
 *
 * The second form is inclusive. Exit 0 is all agreed (or allowlisted refusals). Exit 2 is a wrong
 * answer. Exit 1 is any other failure (Kind, Name, disallowed Refused, Error, DuckDbError). Exit 3
 * is a bad argument.
 */
@SuppressWarnings(
  Array(
    "org.wartremover.warts.Var",
    "org.wartremover.warts.SeqApply",
  ),
)
object CorrectnessSearch:

  enum Status:
    case Agreed, Refused, Wrong, Error, DuckDbError, Kind, Name

  final case class Result(
      seed: Long,
      status: Status,
      rows: Int,
      shape: String,
      millis: Long,
      settings: String,
      sql: String,
      detail: String,
      allowlisted: Boolean = false,
  )

  private enum CompareCell:
    case Scarlet(cell: Cell)
    case HugeInt(value: BigInteger)
    case BigDec(precision: Int, scale: Int, value: JBigDecimal)

  private final case class Answer(names: Vector[String], rows: Vector[Vector[CompareCell]])

  /** A finished answer, or a refusal or error that stops the comparison. */
  private enum Held:
    case Table(answer: Answer)
    case Refused(message: String, allowlisted: Boolean)
    case Stopped(status: Status, detail: String)

  def main(args: Array[String]): Unit =
    val code = args match
      case Array(one) =>
        val result = runSeed(one.toLong)
        printResult(result)
        exitCode(result)
      case Array(from, until) =>
        runRange(from.toLong, until.toLong)
      case _ =>
        Console.err.println(
          "usage: CorrectnessSearch <seed> | CorrectnessSearch <from> <until>",
        )
        3
    sys.exit(code)

  /** Inclusive. Stops at the first wrong answer. Earlier Kind/Name/Refused/Error still fail. */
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
      else if isFailure(result) && code == 0 then code = 1
      seed += 1
    code

  def isFailure(result: Result): Boolean = result.status match
    case Status.Agreed => false
    case Status.Refused => !result.allowlisted
    case Status.Wrong | Status.Error | Status.DuckDbError | Status.Kind | Status.Name => true

  def runSeed(seed: Long): Result =
    ExecutionModuleSupport.initialize()
    val generated = CorrectnessGen.generate(seed)
    val started = System.nanoTime()
    val (status, detail, allowlisted) = run(generated)
    val millis = (System.nanoTime() - started) / 1000000L
    Result(
      seed,
      status,
      generated.rows,
      if generated.parquet then "parquet-" + CorrectnessGen.shapeName(generated.shape)
      else CorrectnessGen.shapeName(generated.shape),
      millis,
      generated.settings.text,
      generated.sql,
      detail,
      allowlisted,
    )

  private[execution] def compareForTest(
      scarletNames: Vector[String],
      scarletRows: Vector[Vector[Cell]],
      duckNames: Vector[String],
      duckRows: Vector[Vector[Cell]],
      floatTolerance: Boolean = false,
      sql: String = "",
  ): (Status, String) =
    compare(
      Answer(scarletNames, scarletRows.map(_.map(CompareCell.Scarlet.apply))),
      Answer(duckNames, duckRows.map(_.map(CompareCell.Scarlet.apply))),
      floatTolerance,
      sql,
    )

  private def run(generated: CorrectnessGen.Generated): (Status, String, Boolean) =
    if generated.parquet then
      val path = Files.createTempFile("correctness-parquet-", ".parquet")
      try
        CorrectnessParquet.write(generated, path)
        runParquet(generated, path)
      finally
        val _ = Files.deleteIfExists(path)
    else
      scarletHeld(generated) match
        case Held.Stopped(status, detail) => (status, detail, false)
        case Held.Refused(message, allowlisted) =>
          duckHeld(generated) match
            case Held.Table(_) => (Status.Refused, message, allowlisted)
            case Held.Stopped(Status.DuckDbError, duckDetail) =>
              (Status.DuckDbError, s"scarlet refused ($message); $duckDetail", false)
            case Held.Stopped(status, detail) => (status, detail, false)
            case Held.Refused(other, _) => (Status.Refused, other, allowlisted)
        case Held.Table(rows) =>
          duckHeld(generated) match
            case Held.Stopped(status, detail) => (status, detail, false)
            case Held.Refused(message, allowlisted) => (Status.Refused, message, allowlisted)
            case Held.Table(other) =>
              val (status, detail) = compare(
                rows,
                other,
                floatTolerance = false,
                generated.sql,
                generated.tolerantOrdinals.toSet,
              )
              (status, detail, false)

  /** Both engines read the same Parquet file written by [[CorrectnessParquet]]. */
  private def runParquet(
      generated: CorrectnessGen.Generated,
      path: java.nio.file.Path,
  ): (Status, String, Boolean) =
    scarletHeldParquet(generated, path) match
      case Held.Stopped(status, detail) => (status, detail, false)
      case Held.Refused(message, allowlisted) =>
        duckHeldParquet(generated, path) match
          case Held.Table(_) => (Status.Refused, message, allowlisted)
          case Held.Stopped(Status.DuckDbError, duckDetail) =>
            (Status.DuckDbError, s"scarlet refused ($message); $duckDetail", false)
          case Held.Stopped(status, detail) => (status, detail, false)
          case Held.Refused(other, _) => (Status.Refused, other, allowlisted)
      case Held.Table(rows) =>
        duckHeldParquet(generated, path) match
          case Held.Stopped(status, detail) => (status, detail, false)
          case Held.Refused(message, allowlisted) => (Status.Refused, message, allowlisted)
          case Held.Table(other) =>
            val (status, detail) = compare(
              rows,
              other,
              floatTolerance = false,
              generated.sql,
              generated.tolerantOrdinals.toSet,
            )
            (status, detail, false)

  private def scarletHeld(generated: CorrectnessGen.Generated): Held =
    try Held.Table(scarletRows(generated, generated.table))
    catch
      case failure: MemoryLimitExceededException =>
        Held.Refused(
          oneLine(Option(failure.getMessage).getOrElse("")),
          allowlisted = generated.settings.spill,
        )
      case failure: ScarletUserException =>
        Held.Refused(oneLine(Option(failure.getMessage).getOrElse("")), allowlisted = false)
      case failure: ScarletUnsupportedException =>
        Held.Refused(oneLine(Option(failure.getMessage).getOrElse("")), allowlisted = false)
      case failure: ScarletResourceException =>
        Held.Refused(oneLine(Option(failure.getMessage).getOrElse("")), allowlisted = false)
      case failure: ClosedKernelRefusal =>
        Held.Refused(oneLine(Option(failure.getMessage).getOrElse("")), allowlisted = false)
      case failure: Throwable =>
        Held.Stopped(Status.Error, oneLine(shown(failure)))

  private def scarletHeldParquet(
      generated: CorrectnessGen.Generated,
      path: java.nio.file.Path,
  ): Held =
    try Held.Table(scarletRows(generated, CorrectnessParquet.dataset(generated, path)))
    catch
      case failure: MemoryLimitExceededException =>
        Held.Refused(
          oneLine(Option(failure.getMessage).getOrElse("")),
          allowlisted = generated.settings.spill,
        )
      case failure: ScarletUserException =>
        Held.Refused(oneLine(Option(failure.getMessage).getOrElse("")), allowlisted = false)
      case failure: ScarletUnsupportedException =>
        Held.Refused(oneLine(Option(failure.getMessage).getOrElse("")), allowlisted = false)
      case failure: ScarletResourceException =>
        Held.Refused(oneLine(Option(failure.getMessage).getOrElse("")), allowlisted = false)
      case failure: ClosedKernelRefusal =>
        Held.Refused(oneLine(Option(failure.getMessage).getOrElse("")), allowlisted = false)
      case failure: Throwable =>
        Held.Stopped(Status.Error, oneLine(shown(failure)))

  private def duckHeld(generated: CorrectnessGen.Generated): Held =
    try Held.Table(duckRows(generated))
    catch
      case NonFatal(failure) =>
        Held.Stopped(Status.DuckDbError, "duck " + oneLine(shown(failure)))

  private def duckHeldParquet(
      generated: CorrectnessGen.Generated,
      path: java.nio.file.Path,
  ): Held =
    try Held.Table(duckQuery(CorrectnessParquet.duckSql(generated, path)))
    catch
      case NonFatal(failure) =>
        Held.Stopped(Status.DuckDbError, "duck " + oneLine(shown(failure)))

  private def scarletRows(
      generated: CorrectnessGen.Generated,
      table: com.ewoodbury.scarlet.api.Dataset[Row],
  ): Answer =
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
      val tables = if generated.secondColumns.nonEmpty then generated.tables else Map("t" -> table)
      Sql.run(generated.sql, tables) match
        case QueryResult.Rows(found) =>
          val schemaNames = WideFields.known(found.plan).map(_.map(_.name))
          val rows = found.collect().toVector
          val names = schemaNames
            .orElse(rows.headOption.map(_.fields.map(_.name)))
            .getOrElse(Vector.empty[String])
          Answer(names, rows.map(_.cells.map(CompareCell.Scarlet.apply)))
        case QueryResult.Value(value, source) =>
          val cell = value match
            case Some(number) => Cell.Int64(number)
            case None => Cell.Null
          val names = WideFields
            .known(source.plan)
            .map(_.map(_.name))
            .filter(_.length == 1)
            .getOrElse(Vector("value"))
          Answer(names, Vector(Vector(CompareCell.Scarlet(cell))))
    }

  private def duckRows(generated: CorrectnessGen.Generated): Answer =
    val _ = Class.forName("org.duckdb.DuckDBDriver")
    Using.resource(DriverManager.getConnection("jdbc:duckdb:")) { connection =>
      Using.resource(connection.createStatement()) { statement =>
        ddl(generated).foreach(sql => statement.execute(sql))
      }
      insert(connection, generated)
      duckQueryOn(connection, generated.sql)
    }

  private def duckQuery(sql: String): Answer =
    val _ = Class.forName("org.duckdb.DuckDBDriver")
    Using.resource(DriverManager.getConnection("jdbc:duckdb:")) { connection =>
      duckQueryOn(connection, sql)
    }

  /** Runs `sql` on an existing connection, whose in-memory tables `duckRows` just built. */
  private def duckQueryOn(connection: java.sql.Connection, sql: String): Answer =
    Using.resource(connection.createStatement()) { statement =>
      Using.resource(statement.executeQuery(sql))(read)
    }

  private def ddl(generated: CorrectnessGen.Generated): Vector[String] =
    Vector(createTable("t", generated.columns)) ++
      (if generated.secondColumns.nonEmpty then Vector(createTable("u", generated.secondColumns))
       else Vector.empty[String])

  private def createTable(name: String, columns: Vector[CorrectnessGen.ColumnData]): String =
    val defs = columns
      .map { column =>
        val sqlType = column.kind match
          case CorrectnessGen.GenKind.Int32 => "INTEGER"
          case CorrectnessGen.GenKind.Int64 => "BIGINT"
          case CorrectnessGen.GenKind.Utf8 => "VARCHAR"
          case CorrectnessGen.GenKind.Decimal => s"DECIMAL(${column.precision}, ${column.scale})"
          case CorrectnessGen.GenKind.Date => "DATE"
          case CorrectnessGen.GenKind.Float64 => "DOUBLE"
        s"${q(column.name)} $sqlType"
      }
      .mkString(", ")
    s"create table ${q(name)} ($defs)"

  private def insert(connection: java.sql.Connection, generated: CorrectnessGen.Generated): Unit =
    insertTable(connection, "t", generated.columns, generated.rows)
    if generated.secondColumns.nonEmpty then
      insertTable(connection, "u", generated.secondColumns, generated.secondRows)

  private def insertTable(
      connection: java.sql.Connection,
      name: String,
      columns: Vector[CorrectnessGen.ColumnData],
      rows: Int,
  ): Unit =
    if columns.nonEmpty && rows > 0 then
      val marks = columns.map(_ => "?").mkString(", ")
      Using.resource(
        connection.prepareStatement(s"insert into ${q(name)} values ($marks)"),
      ) { insert =>
        var row = 0
        while row < rows do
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
        case CorrectnessGen.GenKind.Utf8 => Types.VARCHAR
        case CorrectnessGen.GenKind.Decimal => Types.DECIMAL
        case CorrectnessGen.GenKind.Date => Types.DATE
        case CorrectnessGen.GenKind.Float64 => Types.DOUBLE
      insert.setNull(index, sqlType)
    else
      column.kind match
        case CorrectnessGen.GenKind.Int32 => insert.setInt(index, column.values(row).toInt)
        case CorrectnessGen.GenKind.Int64 => insert.setLong(index, column.values(row))
        case CorrectnessGen.GenKind.Utf8 => insert.setString(index, column.texts(row))
        case CorrectnessGen.GenKind.Decimal =>
          insert.setBigDecimal(
            index,
            new JBigDecimal(BigInteger.valueOf(column.values(row)), column.scale),
          )
        case CorrectnessGen.GenKind.Date =>
          insert.setDate(
            index,
            java.sql.Date.valueOf(java.time.LocalDate.ofEpochDay(column.values(row))),
          )
        case CorrectnessGen.GenKind.Float64 =>
          insert.setDouble(index, java.lang.Double.longBitsToDouble(column.values(row)))

  private def read(results: ResultSet): Answer =
    val meta = results.getMetaData
    val width = meta.getColumnCount
    val names = Vector.tabulate(width)(ordinal => meta.getColumnLabel(ordinal + 1))
    var rows = List.empty[Vector[CompareCell]]
    while results.next() do
      var cells = List.empty[CompareCell]
      var ordinal = width
      while ordinal >= 1 do
        cells = cellOf(results, meta, ordinal) :: cells
        ordinal -= 1
      rows = cells.toVector :: rows
    Answer(names, rows.reverse.toVector)

  private def cellOf(results: ResultSet, meta: ResultSetMetaData, ordinal: Int): CompareCell =
    val raw = results.getObject(ordinal)
    if results.wasNull then CompareCell.Scarlet(Cell.Null)
    else
      meta.getColumnType(ordinal) match
        case Types.INTEGER | Types.SMALLINT | Types.TINYINT =>
          CompareCell.Scarlet(Cell.Int32(results.getInt(ordinal)))
        case Types.BIGINT =>
          CompareCell.Scarlet(Cell.Int64(results.getLong(ordinal)))
        case Types.FLOAT | Types.REAL =>
          CompareCell.Scarlet(Cell.Float32(results.getFloat(ordinal)))
        case Types.DOUBLE =>
          CompareCell.Scarlet(Cell.Float64(results.getDouble(ordinal)))
        case Types.DECIMAL | Types.NUMERIC => decimalCell(results, meta, ordinal)
        case Types.VARCHAR | Types.CHAR =>
          CompareCell.Scarlet(Cell.Utf8(results.getString(ordinal)))
        case Types.DATE =>
          CompareCell.Scarlet(Cell.Date(results.getDate(ordinal).toLocalDate.toEpochDay.toInt))
        case Types.OTHER => otherCell(raw)
        case other =>
          throw new IllegalArgumentException(
            s"duckdb jdbc type $other class ${raw.getClass.getName}",
          )

  /** DuckDB `sum` of a bigint comes back as a huge integer under JDBC type `OTHER`. */
  private def otherCell(raw: AnyRef): CompareCell = raw match
    case number: BigInteger =>
      if number.bitLength <= 63 then CompareCell.Scarlet(Cell.Int64(number.longValue))
      else CompareCell.HugeInt(number)
    case number: JBigDecimal => decimalCell(number, 0)
    case _ =>
      throw new IllegalArgumentException(
        s"duckdb jdbc type ${Types.OTHER} class ${raw.getClass.getName}",
      )

  private def decimalCell(results: ResultSet, meta: ResultSetMetaData, ordinal: Int): CompareCell =
    decimalCell(results.getBigDecimal(ordinal), declaredPrecision(meta, ordinal))

  private def decimalCell(value: JBigDecimal, declared: Int): CompareCell =
    val fixed = if value.scale < 0 then value.setScale(0) else value
    val scale = fixed.scale
    val unscaled = fixed.unscaledValue
    if unscaled.bitLength <= 63 then
      val raw = unscaled.longValue
      val derived = math.max(1, math.max(scale + 1, decimalDigits(raw)))
      val precision = if declared > 0 then math.max(declared, derived) else derived
      if precision <= 18 then CompareCell.Scarlet(Cell.Decimal(precision, scale, raw))
      else CompareCell.BigDec(precision, scale, fixed)
    else
      val precision = math.max(scale + 1, fixed.precision)
      CompareCell.BigDec(precision, scale, fixed)

  private def declaredPrecision(meta: ResultSetMetaData, ordinal: Int): Int =
    try meta.getPrecision(ordinal)
    catch case _: Exception => 0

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

  private def compare(
      left: Answer,
      right: Answer,
      floatTolerance: Boolean,
      sql: String,
      tolerantOrdinals: Set[Int] = Set.empty[Int],
  ): (Status, String) =
    val width =
      left.rows.headOption
        .map(_.length)
        .orElse(right.rows.headOption.map(_.length))
        .getOrElse(0)
    val tolerant = if floatTolerance then (0 until width).toSet else tolerantOrdinals
    orderSpec(sql) match
      case Some((names, hasLimit)) =>
        val leftKeys = names.map(name => left.names.indexOf(name))
        val rightKeys = names.map(name => right.names.indexOf(name))
        if leftKeys.forall(_ >= 0) && rightKeys.forall(_ >= 0) then
          compareOrdered(left, right, leftKeys, rightKeys, hasLimit, tolerant)
        else compareUnordered(left, right, tolerant)
      case None => compareUnordered(left, right, tolerant)

  /** Float tolerance applies only to the given output ordinals. */
  private def compareUnordered(
      left: Answer,
      right: Answer,
      tolerant: Set[Int],
  ): (Status, String) =
    val scarlet = sorted(left.rows)
    val duck = sorted(right.rows)
    if scarlet.length != duck.length then
      (
        Status.Wrong,
        s"row count ${scarlet.length} vs ${duck.length}; ${sample(scarlet, duck)}",
      )
    else
      firstValueDiff(scarlet, duck, tolerant) match
        case Some(detail) => (Status.Wrong, detail)
        case None if left.names != right.names =>
          (Status.Name, s"names ${left.names.mkString(",")} vs ${right.names.mkString(",")}")
        case None =>
          firstKindDiff(scarlet, duck) match
            case Some(detail) => (Status.Kind, detail)
            case None => (Status.Agreed, s"rows ${scarlet.length}")

  /** ORDER BY key names and whether the query has a LIMIT. */
  private def orderSpec(sql: String): Option[(Vector[String], Boolean)] =
    val lower = sql.toLowerCase(java.util.Locale.ROOT)
    val at = lower.lastIndexOf(" order by ")
    if at < 0 then None
    else
      val after = lower.substring(at + " order by ".length)
      val limitAt = after.indexOf(" limit ")
      val offsetAt = after.indexOf(" offset ")
      val stops = Vector(limitAt, offsetAt).filter(_ >= 0)
      val end = stops.foldLeft(after.length)((low, at) => if at < low then at else low)
      val clause = after.substring(0, end)
      val names = clause.split(",").toVector.map { part =>
        val token = part.trim.split("\\s+")(0)
        val dot = token.lastIndexOf('.')
        if dot >= 0 then token.substring(dot + 1) else token
      }
      Some((names, limitAt >= 0))

  private def sameKeys(
      left: Vector[CompareCell],
      right: Vector[CompareCell],
      leftKeys: Vector[Int],
      rightKeys: Vector[Int],
      tolerant: Set[Int],
  ): Boolean =
    var at = 0
    var same = true
    while at < leftKeys.length && same do
      val column = leftKeys(at)
      if !sameValue(left(column), right(rightKeys(at)), tolerant.contains(column)) then
        same = false
      at += 1
    same

  private def hasTies(rows: Vector[Vector[CompareCell]], keys: Vector[Int]): Boolean =
    var at = 1
    var tied = false
    while at < rows.length && !tied do
      if sameKeys(rows(at - 1), rows(at), keys, keys, Set.empty[Int]) then tied = true
      at += 1
    tied

  private def compareOrdered(
      left: Answer,
      right: Answer,
      leftKeys: Vector[Int],
      rightKeys: Vector[Int],
      hasLimit: Boolean,
      tolerant: Set[Int],
  ): (Status, String) =
    val ls = left.rows
    val rs = right.rows
    if ls.length != rs.length then
      (
        Status.Wrong,
        s"row count ${ls.length} vs ${rs.length}; ${sample(ls, rs)}",
      )
    else
      var at = 0
      var keyDiff = Option.empty[String]
      while at < ls.length && keyDiff.isEmpty do
        if !sameKeys(ls(at), rs(at), leftKeys, rightKeys, tolerant) then
          val lk = leftKeys.map(i => showCell(ls(at)(i))).mkString("[", ",", "]")
          val rk = rightKeys.map(i => showCell(rs(at)(i))).mkString("[", ",", "]")
          keyDiff = Some(s"order row $at key scarlet $lk duck $rk")
        at += 1
      keyDiff match
        case Some(detail) => (Status.Wrong, detail)
        case None =>
          val tied = hasTies(ls, leftKeys)
          if !tied then
            var diff = Option.empty[String]
            at = 0
            while at < ls.length && diff.isEmpty do
              if !sameRow(ls(at), rs(at), tolerant) then
                diff = Some(s"row $at scarlet ${show(ls(at))} duck ${show(rs(at))}")
              at += 1
            diff match
              case Some(detail) => (Status.Wrong, detail)
              case None if left.names != right.names =>
                (
                  Status.Name,
                  s"names ${left.names.mkString(",")} vs ${right.names.mkString(",")}",
                )
              case None =>
                firstKindDiff(ls, rs) match
                  case Some(detail) => (Status.Kind, detail)
                  case None => (Status.Agreed, s"rows ${ls.length}")
          else if hasLimit then
            if left.names != right.names then
              (
                Status.Name,
                s"names ${left.names.mkString(",")} vs ${right.names.mkString(",")}",
              )
            else
              firstKeyKindDiff(ls, rs, leftKeys, rightKeys) match
                case Some(detail) => (Status.Kind, detail)
                case None => (Status.Agreed, s"rows ${ls.length}")
          else compareTieGroups(left, right, leftKeys, tolerant)

  private def firstKeyKindDiff(
      left: Vector[Vector[CompareCell]],
      right: Vector[Vector[CompareCell]],
      leftKeys: Vector[Int],
      rightKeys: Vector[Int],
  ): Option[String] =
    var at = 0
    var found = Option.empty[String]
    while at < left.length && found.isEmpty do
      var k = 0
      while k < leftKeys.length && found.isEmpty do
        val lk = kindTag(left(at)(leftKeys(k)))
        val rk = kindTag(right(at)(rightKeys(k)))
        if lk != rk then found = Some(s"order row $at key $k scarlet $lk vs duck $rk")
        k += 1
      at += 1
    found

  private def compareTieGroups(
      left: Answer,
      right: Answer,
      leftKeys: Vector[Int],
      tolerant: Set[Int],
  ): (Status, String) =
    val ls = left.rows
    val rs = right.rows
    var at = 0
    var valueDiff = Option.empty[String]
    var kindDiff = Option.empty[String]
    while at < ls.length && valueDiff.isEmpty do
      var end = at + 1
      while end < ls.length &&
        sameKeys(ls(at), ls(end), leftKeys, leftKeys, tolerant)
      do end += 1
      val lgroup = sorted(ls.slice(at, end))
      val rgroup = sorted(rs.slice(at, end))
      var inner = 0
      while inner < lgroup.length && valueDiff.isEmpty do
        if !sameRow(lgroup(inner), rgroup(inner), tolerant) then
          valueDiff = Some(
            s"tie row ${at + inner} scarlet ${show(lgroup(inner))} duck ${show(rgroup(inner))}",
          )
        inner += 1
      if kindDiff.isEmpty then kindDiff = firstKindDiff(lgroup, rgroup)
      at = end
    valueDiff match
      case Some(detail) => (Status.Wrong, detail)
      case None if left.names != right.names =>
        (Status.Name, s"names ${left.names.mkString(",")} vs ${right.names.mkString(",")}")
      case None =>
        kindDiff match
          case Some(detail) => (Status.Kind, detail)
          case None => (Status.Agreed, s"rows ${ls.length}")

  private def firstValueDiff(
      scarlet: Vector[Vector[CompareCell]],
      duck: Vector[Vector[CompareCell]],
      tolerant: Set[Int],
  ): Option[String] =
    var at = 0
    var found: Option[String] = None
    while at < scarlet.length && found.isEmpty do
      if !sameRow(scarlet(at), duck(at), tolerant) then
        val note =
          if swapped(scarlet(at), duck(at), tolerant) then " columns swapped" else ""
        found = Some(s"row $at scarlet ${show(scarlet(at))} duck ${show(duck(at))}$note")
      at += 1
    found

  private def firstKindDiff(
      scarlet: Vector[Vector[CompareCell]],
      duck: Vector[Vector[CompareCell]],
  ): Option[String] =
    var at = 0
    var found: Option[String] = None
    while at < scarlet.length && found.isEmpty do
      val left = scarlet(at)
      val right = duck(at)
      var column = 0
      while column < left.length && column < right.length && found.isEmpty do
        val lk = kindTag(left(column))
        val rk = kindTag(right(column))
        if lk != rk then found = Some(s"row $at col $column scarlet $lk vs duck $rk")
        column += 1
      at += 1
    found

  private def sameRow(
      left: Vector[CompareCell],
      right: Vector[CompareCell],
      tolerant: Set[Int],
  ): Boolean =
    left.length == right.length && {
      var at = 0
      var same = true
      while at < left.length && same do
        if !sameValue(left(at), right(at), tolerant.contains(at)) then same = false
        at += 1
      same
    }

  /**
   * Floats are not drawn by [[CorrectnessGen]] yet; when they are, sums and averages compare
   * within 1e-9 relative tolerance and other floats compare exactly with NaN equal to NaN.
   */
  private val FloatRelativeTolerance = 1e-9

  private def sameValue(
      left: CompareCell,
      right: CompareCell,
      floatTolerance: Boolean,
  ): Boolean =
    (numberOf(left), numberOf(right)) match
      case (Some(a), Some(b)) => a.compareTo(b) == 0
      case _ =>
        (floatOf(left), floatOf(right)) match
          case (Some(a), Some(b)) => sameFloat(a, b, floatTolerance)
          case _ =>
            (left, right) match
              case (CompareCell.Scarlet(Cell.Null), CompareCell.Scarlet(Cell.Null)) => true
              case (CompareCell.Scarlet(a), CompareCell.Scarlet(b)) => a == b
              case _ => false

  private def sameFloat(left: Double, right: Double, relative: Boolean): Boolean =
    if left.isNaN && right.isNaN then true
    else if left.isNaN || right.isNaN then false
    else if left == right then true
    else if !relative || left.isInfinite || right.isInfinite then false
    else
      val scale = math.max(math.abs(left), math.abs(right))
      math.abs(left - right) <= FloatRelativeTolerance * scale

  private def swapped(
      left: Vector[CompareCell],
      right: Vector[CompareCell],
      tolerant: Set[Int],
  ): Boolean =
    left.length == 2 && right.length == 2 && sameValue(left(0), right(1), tolerant.contains(0)) &&
      sameValue(left(1), right(0), tolerant.contains(1)) && !sameRow(left, right, tolerant)

  private def numberOf(cell: CompareCell): Option[JBigDecimal] = cell match
    case CompareCell.Scarlet(Cell.Int32(value)) => Some(JBigDecimal.valueOf(value.toLong))
    case CompareCell.Scarlet(Cell.Int64(value)) => Some(JBigDecimal.valueOf(value))
    case CompareCell.Scarlet(Cell.Decimal(_, scale, unscaled)) =>
      Some(JBigDecimal.valueOf(unscaled, scale))
    case CompareCell.HugeInt(value) => Some(new JBigDecimal(value))
    case CompareCell.BigDec(_, _, value) => Some(value)
    case _ => None

  private def floatOf(cell: CompareCell): Option[Double] = cell match
    case CompareCell.Scarlet(Cell.Float32(value)) => Some(value.toDouble)
    case CompareCell.Scarlet(Cell.Float64(value)) => Some(value)
    case _ => None

  private def kindTag(cell: CompareCell): String = cell match
    case CompareCell.Scarlet(Cell.Null) => "null"
    case CompareCell.Scarlet(Cell.Int32(_)) => "int32"
    case CompareCell.Scarlet(Cell.Int64(_)) => "int64"
    case CompareCell.Scarlet(Cell.Decimal(precision, scale, _)) => s"decimal($precision,$scale)"
    case CompareCell.Scarlet(Cell.WideDecimal(precision, scale, _)) =>
      s"decimal($precision,$scale)"
    case CompareCell.Scarlet(Cell.Float64(_)) => "float64"
    case CompareCell.Scarlet(Cell.Float32(_)) => "float32"
    case CompareCell.Scarlet(Cell.Bool(_)) => "bool"
    case CompareCell.Scarlet(Cell.Utf8(_)) => "utf8"
    case CompareCell.Scarlet(Cell.Date(_)) => "date"
    case CompareCell.Scarlet(Cell.Timestamp(_)) => "timestamp"
    case CompareCell.Scarlet(Cell.Time(_)) => "time"
    case CompareCell.Scarlet(Cell.Binary(_)) => "binary"
    case CompareCell.Scarlet(Cell.Uuid(_, _)) => "uuid"
    case CompareCell.Scarlet(Cell.Struct(_)) => "struct"
    case CompareCell.Scarlet(Cell.List(_)) => "list"
    case CompareCell.Scarlet(Cell.Map(_)) => "map"
    case CompareCell.HugeInt(_) => "hugeint"
    case CompareCell.BigDec(precision, scale, _) => s"decimal($precision,$scale)"

  private def sorted(rows: Vector[Vector[CompareCell]]): Vector[Vector[CompareCell]] =
    rows.sortWith((left, right) => compareRows(left, right) < 0)

  private def compareRows(left: Vector[CompareCell], right: Vector[CompareCell]): Int =
    val width = math.min(left.length, right.length)
    var at = 0
    var found = 0
    while at < width && found == 0 do
      found = compareCells(left(at), right(at))
      at += 1
    if found != 0 then found else left.length.compare(right.length)

  private def compareCells(left: CompareCell, right: CompareCell): Int =
    (numberOf(left), numberOf(right)) match
      case (Some(a), Some(b)) =>
        val compared = a.compareTo(b)
        if compared != 0 then compared else kindTag(left).compare(kindTag(right))
      case (None, None) =>
        (floatOf(left), floatOf(right)) match
          case (Some(a), Some(b)) =>
            val compared = java.lang.Double.compare(a, b)
            if compared != 0 then compared else kindTag(left).compare(kindTag(right))
          case _ =>
            (left, right) match
              case (CompareCell.Scarlet(Cell.Null), CompareCell.Scarlet(Cell.Null)) => 0
              case (CompareCell.Scarlet(Cell.Null), _) => -1
              case (_, CompareCell.Scarlet(Cell.Null)) => 1
              case _ => showCell(left).compare(showCell(right))
      case (Some(_), None) => -1
      case (None, Some(_)) => 1

  private def sample(
      scarlet: Vector[Vector[CompareCell]],
      duck: Vector[Vector[CompareCell]],
  ): String =
    s"first scarlet ${scarlet.headOption.map(show).getOrElse("none")} " +
      s"duck ${duck.headOption.map(show).getOrElse("none")}"

  private def show(row: Vector[CompareCell]): String = row.map(showCell).mkString("[", ",", "]")

  private def showCell(cell: CompareCell): String = cell match
    case CompareCell.Scarlet(Cell.Null) => "null"
    case CompareCell.Scarlet(Cell.Int32(value)) => s"$value"
    case CompareCell.Scarlet(Cell.Int64(value)) => s"$value"
    case CompareCell.Scarlet(Cell.Decimal(precision, scale, unscaled)) =>
      s"d$precision,$scale,$unscaled"
    case CompareCell.Scarlet(Cell.WideDecimal(precision, scale, unscaled)) =>
      s"d$precision,$scale,$unscaled"
    case CompareCell.Scarlet(Cell.Bool(value)) => s"$value"
    case CompareCell.Scarlet(Cell.Float64(value)) => s"$value"
    case CompareCell.Scarlet(Cell.Float32(value)) => s"$value"
    case CompareCell.Scarlet(Cell.Utf8(value)) => value
    case CompareCell.Scarlet(Cell.Date(value)) => s"date $value"
    case CompareCell.Scarlet(Cell.Timestamp(value)) => s"ts $value"
    case CompareCell.Scarlet(Cell.Time(value)) => s"time $value"
    case CompareCell.Scarlet(Cell.Binary(_)) => "binary"
    case CompareCell.Scarlet(Cell.Uuid(msb, lsb)) => s"uuid $msb,$lsb"
    case CompareCell.Scarlet(cell @ (Cell.Struct(_) | Cell.List(_) | Cell.Map(_))) => s"$cell"
    case CompareCell.HugeInt(value) => s"huge $value"
    case CompareCell.BigDec(precision, scale, value) => s"d$precision,$scale($value)"

  private def printResult(result: Result): Unit =
    val tag = statusName(result)
    println(
      s"${result.seed}\t$tag\t${result.rows}\t${result.shape}\t" +
        s"${result.millis}\t${result.settings}\t${result.detail}",
    )
    if isFailure(result) || result.status == Status.Refused then println(s"sql ${result.sql}")

  private def statusName(result: Result): String = result.status match
    case Status.Agreed => "Agreed"
    case Status.Refused => if result.allowlisted then "Refused(allowlisted)" else "Refused"
    case Status.Wrong => "Wrong"
    case Status.Error => "Error"
    case Status.DuckDbError => "DuckDbError"
    case Status.Kind => "Kind"
    case Status.Name => "Name"

  private def exitCode(result: Result): Int = result.status match
    case Status.Wrong => 2
    case _ if isFailure(result) => 1
    case _ => 0

  private def shown(failure: Throwable): String =
    val message = Option(failure.getMessage).getOrElse("")
    failure.getClass.getName + " " + message

  private def oneLine(text: String): String =
    val flat = text.replace('\n', ' ').replace('\t', ' ')
    if flat.length <= 240 then flat else flat.take(240)

  private def q(name: String): String = "\"" + name + "\""
