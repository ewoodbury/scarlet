package externaluser

import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import com.ewoodbury.scarlet.api.DistCollection
import com.ewoodbury.scarlet.core.{Cell, WideInput, WideRow}
import com.ewoodbury.scarlet.sql.{Sql, SqlResult}

/** Float32 literal compares from a package outside `com.ewoodbury.scarlet`. */
class Float32SqlExternal extends AnyFunSuite with Matchers:

  test("a float32 column matches a literal, a between, and an in list") {
    val rows = DistCollection.ofColumns(
      Vector(
        WideInput.ints("id", Array(1, 2, 3, 4)),
        WideInput.floats("f", Array(0.1f, 1.5f, 2.5f, 4.0f)),
      ),
      2,
    )
    val tables = Map("t" -> rows)
    cells("select id from t where f = 0.1 order by id", tables) shouldBe List(
      Vector(Cell.Int32(1)),
    )
    cells("select id from t where f between 1 and 3 order by id", tables) shouldBe List(
      Vector(Cell.Int32(2)),
      Vector(Cell.Int32(3)),
    )
    cells("select id from t where f in (1.5, 2.5) order by id", tables) shouldBe List(
      Vector(Cell.Int32(2)),
      Vector(Cell.Int32(3)),
    )
  }

  private def cells(
      sql: String,
      tables: Map[String, DistCollection[WideRow]],
  ): List[Vector[Cell]] =
    Sql.run(sql, tables) match
      case SqlResult.Rows(found) => found.collect().toList.map(_.cells)
      case SqlResult.Value(value, _) => fail(s"expected rows, got $value")
