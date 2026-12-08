package com.ewoodbury.scarlet.execution

@SuppressWarnings(Array("org.wartremover.warts.All"))
object ZzProbe:
  def main(args: Array[String]): Unit =
    val n = args.headOption.map(_.toInt).getOrElse(20)
    def time(label: String)(f: => Any): Unit =
      val t = System.nanoTime(); for _ <- 0 until n do f
      println(f"$label ${(System.nanoTime() - t) / n / 1000.0}%.1f us")
    val plan = ClickBenchSlice.widthPlus().plan
    time("build")(ClickBenchSlice.widthPlus())
    time("lower")(ColumnarPlanner.lower(plan))
    val op = ColumnarPlanner.lower(plan).get
    time("fieldsOf")(WideLowering.fieldsOf(op))
    val built = ClickBenchSlice.widthPlus()
    time("sumOnly")(built.sumLongColumn(5))
    time("sum")(ClickBenchSlice.widthPlus().sumLongColumn(5))
