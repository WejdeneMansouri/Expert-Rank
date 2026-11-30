package expertrank

import org.apache.spark.SparkConf
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window
import org.apache.spark.storage.StorageLevel

object StackOverflowPageRankComparison {

  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .config(new SparkConf())
      .appName("ExpertRank - Comparaison PageRank et InDegree A2Q")
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.shuffle.partitions", "128")
    import spark.implicits._

    val root = "file:///opt/expertrank/data/results/stackoverflow"
    val expected = 2464606L
    val out = root + "/comparison_pagerank_indegree_a2q"
    val outPath = new org.apache.hadoop.fs.Path(out)
    val fs = outPath.getFileSystem(spark.sparkContext.hadoopConfiguration)
    require(!fs.exists(outPath), "Le dossier de comparaison existe deja : conserver ou renommer avant relance")

    // Reconnaissance prudente des noms de colonnes.
    def normalise(s: String): String =
      s.toLowerCase(java.util.Locale.ROOT).replaceAll("[^a-z0-9]", "")

    def resolve(df: DataFrame, options: Seq[String]): String = {
      val found = options.iterator.flatMap { option =>
        df.columns.filter(c => normalise(c) == normalise(option))
      }.toSeq.headOption
      found.getOrElse(throw new IllegalArgumentException(
        "Colonne introuvable. Attendues : " + options.mkString(", ") +
          "; disponibles : " + df.columns.mkString(", ")))
    }

    def readMetric(path: String, aliases: Seq[String], name: String,
                   metricType: String): DataFrame = {
      val marker = new org.apache.hadoop.fs.Path(path + "/_SUCCESS")
      require(marker.getFileSystem(spark.sparkContext.hadoopConfiguration).exists(marker),
        "Export non valide : " + path)
      val raw = spark.read.parquet(path)
      println("Schema : " + path)
      raw.printSchema()
      val id = resolve(raw, Seq("user_id", "vertex_id", "id", "userId", "ownerId", "utilisateur_id", "id_utilisateur", "vertex", "sommet"))
      val metric = resolve(raw, aliases)
      val df = raw.select(col(id).cast("long").as("user_id"),
        col(metric).cast(metricType).as(name))
      val bad = col("user_id").isNull || col(name).isNull ||
        isnan(col(name).cast("double")) ||
        (abs(col(name).cast("double")) === lit(Double.PositiveInfinity)) ||
        (col(name) < 0)
      val stats = df.agg(count(lit(1)).as("n"),
        countDistinct("user_id").as("unique_ids"),
        sum(when(bad, 1L).otherwise(0L)).as("invalides")).first()
      require(stats.getAs[Long]("n") == expected &&
        stats.getAs[Long]("unique_ids") == expected &&
        stats.getAs[Long]("invalides") == 0L,
        "Nombre de lignes, identifiants ou valeurs invalides : " + path)
      df
    }

    try {
      val degrees = readMetric(root + "/degree_profiles_a2q",
        Seq("in_degree", "indegree", "in_degree_simple", "simple_in_degree", "degre_entrant", "degre_entrant_simple", "degre_in", "in", "in_simple", "degree_in"),
        "in_degree", "long")
      val v4 = readMetric(root + "/pagerank_v4_direct_0.001/scores_convergents",
        Seq("pagerank", "page_rank", "score_pagerank", "score", "rank"), "pagerank_v4", "double")
      val v3 = readMetric(root + "/pagerank_a2q_direct_0.001",
        Seq("pagerank", "page_rank", "score_pagerank", "score", "rank"), "pagerank_v3", "double")

      val data = degrees.join(v4, Seq("user_id"), "inner")
        .join(v3, Seq("user_id"), "inner")
        .persist(StorageLevel.MEMORY_AND_DISK)
      try {
        require(data.count() == expected, "Les trois exports ne couvrent pas les memes utilisateurs")

        val stats = data.agg(
          corr(col("in_degree").cast("double"), col("pagerank_v4")).as("pearson_degree_v4"),
          corr(log1p(col("in_degree").cast("double")), log1p(col("pagerank_v4"))).as("pearson_log_degree_v4"),
          corr(col("pagerank_v3"), col("pagerank_v4")).as("pearson_v3_v4"),
          sum("pagerank_v3").as("sum_v3"), sum("pagerank_v4").as("sum_v4"),
          sum("in_degree").as("sum_degree")
        ).first()
        require(stats.getAs[Long]("sum_degree") == 16266395L, "Somme des degres entrants incorrecte")
        val s3 = stats.getAs[Double]("sum_v3")
        val s4 = stats.getAs[Double]("sum_v4")
        require(s3 > 0 && s4 > 0 && !s3.isInfinity && !s4.isInfinity, "Sommes PageRank invalides")
        val diff = data.select(abs(col("pagerank_v3") / lit(s3) - col("pagerank_v4") / lit(s4)).as("diff"))
          .agg(sum("diff").as("l1"), max("diff").as("max_diff")).first()

        // Le tri global est limite au Top 100 avant la numerotation.
        def ranked(metric: String): DataFrame = {
          val order = Seq(col(metric).desc, col("user_id").asc)
          data.orderBy(order: _*).limit(100)
            .withColumn("rang", row_number().over(Window.orderBy(order: _*)))
            .select("rang", "user_id", "in_degree", "pagerank_v4", "pagerank_v3")
        }
        val td = ranked("in_degree").persist(StorageLevel.MEMORY_AND_DISK)
        val t4 = ranked("pagerank_v4").persist(StorageLevel.MEMORY_AND_DISK)
        val t3 = ranked("pagerank_v3").persist(StorageLevel.MEMORY_AND_DISK)
        try {
          def ids(df: DataFrame, k: Int): Set[Long] =
            df.filter(col("rang") <= k).select("user_id").as[Long].collect().toSet
          def common(a: DataFrame, b: DataFrame, k: Int): Int =
            (ids(a, k) intersect ids(b, k)).size
          val d10 = common(td, t4, 10)
          val d100 = common(td, t4, 100)
          val v10 = common(t3, t4, 10)
          val v100 = common(t3, t4, 100)
          val metrics = Seq(
            ("nb_utilisateurs", expected.toDouble),
            ("somme_in_degree", stats.getAs[Long]("sum_degree").toDouble),
            ("pearson_degree_v4", stats.getAs[Double]("pearson_degree_v4")),
            ("pearson_log1p_degree_v4", stats.getAs[Double]("pearson_log_degree_v4")),
            ("degree_v4_top10_communs", d10.toDouble),
            ("degree_v4_top100_communs", d100.toDouble),
            ("degree_v4_top100_jaccard", d100.toDouble / (200 - d100)),
            ("pearson_v3_v4", stats.getAs[Double]("pearson_v3_v4")),
            ("v3_v4_top10_communs", v10.toDouble),
            ("v3_v4_top100_communs", v100.toDouble),
            ("v3_v4_top100_jaccard", v100.toDouble / (200 - v100)),
            ("somme_pagerank_v3", s3), ("somme_pagerank_v4", s4),
            ("v3_v4_distance_l1_normalisee", diff.getAs[Double]("l1")),
            ("v3_v4_ecart_max_normalise", diff.getAs[Double]("max_diff"))
          ).toDF("indicateur", "valeur")

          def saveCsv(df: DataFrame, name: String): Unit =
            df.coalesce(1).write.mode("errorifexists").option("header", "true").csv(out + "/" + name)

          println("===== TOP 10 IN-DEGREE =====")
          td.orderBy("rang").show(10, false)
          println("===== TOP 10 PAGERANK V4 =====")
          t4.orderBy("rang").show(10, false)
          println("===== TOP 10 PAGERANK V3 =====")
          t3.orderBy("rang").show(10, false)
          println("===== INDICATEURS DE COMPARAISON =====")
          metrics.show(30, false)
          saveCsv(td.orderBy("rang"), "top100_indegree")
          saveCsv(t4.orderBy("rang"), "top100_pagerank_v4")
          saveCsv(t3.orderBy("rang"), "top100_pagerank_v3")
          saveCsv(metrics, "metrics")
          println("Resultats : " + out)
          println("===== COMPARAISON A2Q REUSSIE =====")
        } finally {
          td.unpersist(); t4.unpersist(); t3.unpersist()
        }
      } finally data.unpersist()
    } finally spark.stop()
  }
}
