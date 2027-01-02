package com.ewoodbury.scarlet.sql.internal

import scala.jdk.CollectionConverters.*

import net.sf.jsqlparser.expression.operators.relational.EqualsTo
import net.sf.jsqlparser.schema.{Column, Table}
import net.sf.jsqlparser.statement.select.{FromItem, Join}

import com.ewoodbury.scarlet.core.internal.ScarletFailure
import com.ewoodbury.scarlet.sql.internal.SqlConvert.fieldsOf

/**
 * `JOIN ... USING (a, b)` as qualified equalities, without writing into the parsed join.
 *
 * The join still drops only its first right key. Every other right column named in `USING` is
 * projected away, so each listed name appears once: the left column, then the left-only columns,
 * then the right columns that were not listed. `NATURAL` stays refused. A name that is not on both
 * sides is an error. Two uses of one name are an error.
 */
private[sql] object SqlUsing:

  def names(join: Join): List[String] =
    val columns = join.getUsingColumns
    if columns == null || columns.isEmpty then Nil
    else columns.asScala.toList.flatMap(column => Option(column.getColumnName).filter(_.nonEmpty))

  /** Qualified `left.name = right.name` for each USING column. Empty when this join has none. */
  def equations(chain: SqlFrom.Chain, join: Join): List[EqualsTo] =
    val listed = names(join)
    if listed.isEmpty then Nil
    else if listed.distinctBy(_.toLowerCase(java.util.Locale.ROOT)).size != listed.size then
      throw ScarletFailure.user("USING names a column twice")
    else
      val rightName = qualifierOf(join.getRightItem)
      listed.map { name =>
        val eq = new EqualsTo()
        eq.setLeftExpression(named(leftTable(chain, name), name))
        eq.setRightExpression(named(rightName, name))
        eq
      }

  /**
   * Drop the right-hand copies of the USING names. The left column is the one the select reads. A
   * name the join already dropped is absent and stays absent.
   */
  def dropRight(chain: SqlFrom.Chain, listed: List[String]): SqlFrom.Chain =
    if listed.isEmpty then chain
    else
      val fields = fieldsOf(chain.frame.rows)
      val right = chain.sides.lastOption.fold(Vector.empty[Int])(_.ordinals)
      val drop = right.filter { ordinal =>
        fields.lift(ordinal).exists(field => listed.exists(_.equalsIgnoreCase(field.name)))
      }.toSet
      if drop.isEmpty then chain
      else
        val kept = fields.indices.filterNot(drop.contains).toVector
        val remap = kept.zipWithIndex.toMap
        val named = kept.flatMap(at => fields.lift(at).map(field => (at, field.name)))
        val projected = SqlRel.project(chain.frame.rows, named)
        val sides = chain.sides.map { side =>
          side.copy(ordinals = side.ordinals.flatMap(remap.get))
        }
        val keys = chain.frame.keptKeys.flatMap { (side, name, ordinal) =>
          remap.get(ordinal).map(next => (side, name, next))
        }
        chain.copy(
          frame = chain.frame.copy(
            rows = projected,
            scopes = sides.map(side => (side.name, side.ordinals)),
            keptKeys = keys,
          ),
          sides = sides,
        )

  private def qualifierOf(item: FromItem): String =
    val alias = Option(item).flatMap(from => Option(from.getAlias)).flatMap(a => Option(a.getName))
    alias.filter(_.nonEmpty).getOrElse {
      item match
        case table: Table => SqlConvert.relation(table).name
        case other => SqlConvert.unsupported(other)
    }

  private def leftTable(chain: SqlFrom.Chain, name: String): String =
    val fields = fieldsOf(chain.frame.rows)
    val hits = chain.sides.filter { side =>
      side.ordinals.exists { ordinal =>
        fields.lift(ordinal).exists(_.name.equalsIgnoreCase(name))
      }
    }
    hits match
      case Vector(side) => side.name
      case Vector() =>
        chain.frame.keptKeys
          .collectFirst { case (side, column, _) if column.equalsIgnoreCase(name) => side }
          .getOrElse(throw ScarletFailure.user(s"column $name is not in the table"))
      case _ => throw ScarletFailure.user(s"column $name is on both sides of the join")

  private def named(table: String, name: String): Column =
    val owner = new Table()
    owner.setName(table)
    new Column(owner, name)
