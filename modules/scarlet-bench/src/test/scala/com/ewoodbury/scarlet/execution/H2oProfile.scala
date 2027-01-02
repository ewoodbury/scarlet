package com.ewoodbury.scarlet.execution

/**
 * Cluster entry for assignment 1603's h2o part. `H2O_ROWS` defaults to 10 million.
 *
 * DuckDbProfile already has an open edit on #2206, so this main is the part until that file is
 * free to take a one-line call.
 */
object H2oProfile:

  def main(args: Array[String]): Unit =
    val rows = sys.env.get("H2O_ROWS").flatMap(_.toIntOption).getOrElse(H2oWorkload.ClusterRows)
    val report = H2oWorkload.compare(rows)
    report.rows.foreach { (name, status) =>
      println(s"$name\t$status")
    }
    println(
      s"agreed=${report.agreed.size} refused=${report.refused.size} " +
        s"differed=${report.differed.size} rows=$rows",
    )
    if report.differed.nonEmpty then sys.exit(1)
