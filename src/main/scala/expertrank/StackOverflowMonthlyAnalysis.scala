package expertrank

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

/** Reproducible monthly analysis of original Stack Overflow interactions. */
object StackOverflowMonthlyAnalysis {
  def main(args: Array[String]): Unit = {
    val input = args.headOption.getOrElse("file:///opt/expertrank/data/raw/stackoverflow_parquet")
    val output = args.lift(1).getOrElse("file:///opt/expertrank/data/results/stackoverflow/sql_temporal/monthly_interactions")
    val spark = SparkSession.builder().appName("StackOverflowMonthlyAnalysis").getOrCreate()
    try {
      spark.conf.set("spark.sql.session.timeZone", "UTC")
      val raw = spark.read.parquet(input)
      val monthly = raw
        .withColumn("mois", date_format(to_timestamp(from_unixtime(col("unix_ts"))), "yyyy-MM"))
        .groupBy("mois")
        .pivot("type_interaction", Seq("A2Q", "C2Q", "C2A"))
        .count().na.fill(0L)
        .withColumn("total", col("A2Q") + col("C2Q") + col("C2A"))
        .cache()
      try {
        val bilan = monthly.agg(
          count(lit(1)).as("nb_mois"),
          count("mois").as("nb_mois_non_nuls"),
          sum("A2Q").as("total_a2q"),
          sum("C2Q").as("total_c2q"),
          sum("C2A").as("total_c2a"),
          sum("total").as("total_global"),
          min("mois").as("premier_mois"),
          max("mois").as("dernier_mois")
        )
        val r = bilan.first()
        require(r.getAs[Long]("nb_mois") == 92L && r.getAs[Long]("nb_mois_non_nuls") == 92L, "Nombre de mois invalide")
        require(r.getAs[String]("premier_mois") == "2008-08" && r.getAs[String]("dernier_mois") == "2016-03", "Periode invalide")
        require(r.getAs[Long]("total_a2q") == 17823525L && r.getAs[Long]("total_c2q") == 20268151L && r.getAs[Long]("total_c2a") == 25405374L && r.getAs[Long]("total_global") == 63497050L, "Totaux invalides")
        monthly.orderBy(desc("total"), asc("mois")).show(10, false)
        bilan.show(false)
        monthly.coalesce(1).sortWithinPartitions("mois").write
          .mode("errorifexists").option("header", "true").csv(output)
        println(s"Resultats : $output")
        println("===== ANALYSE MENSUELLE VALIDEE =====")
      } finally monthly.unpersist()
    } finally spark.stop()
  }
}
