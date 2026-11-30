package expertrank

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window
import org.apache.spark.storage.StorageLevel
import org.apache.hadoop.fs.Path

object StackOverflowContributorRanking {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("ExpertRank - Classement contributeurs A2Q")
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.shuffle.partitions", "128")
    import spark.implicits._

    val root = "file:///opt/expertrank/data/results/stackoverflow"
    val output = root + "/contributor_ranking_a2q"
    val expected = 2464606L
    val edges = 16266395L
    val conf = spark.sparkContext.hadoopConfiguration

    def exists(p: String): Boolean = {
      val path = new Path(p)
      path.getFileSystem(conf).exists(path)
    }
    def norm(s: String): String =
      s.toLowerCase(java.util.Locale.ROOT).replaceAll("[^a-z0-9]", "")
    def resolve(df: DataFrame, aliases: Seq[String]): String =
      aliases.iterator.flatMap(a => df.columns.filter(c => norm(c) == norm(a)))
        .toSeq.headOption.getOrElse(throw new IllegalArgumentException(
          "Colonne introuvable : " + aliases.mkString(", ") +
            "; colonnes disponibles : " + df.columns.mkString(", ")))
    val ids = Seq("user_id", "vertex_id", "id", "userId", "ownerId",
      "utilisateur_id", "id_utilisateur", "vertex", "sommet")
    def load(path: String): DataFrame = {
      require(exists(path + "/_SUCCESS"), "Export non valide : " + path)
      val df = spark.read.parquet(path)
      println("Schema : " + path)
      df.printSchema()
      df
    }
    def invalid(c: String) = col(c).isNull || isnan(col(c).cast("double")) ||
      (abs(col(c).cast("double")) === lit(Double.PositiveInfinity)) || (col(c) < 0)
    def validate(df: DataFrame, columns: Seq[String]): Unit = {
      val bad = columns.map(invalid).foldLeft(col("user_id").isNull)(_ || _)
      val s = df.agg(count(lit(1)).as("n"), countDistinct("user_id").as("unique_ids"),
        sum(when(bad, 1L).otherwise(0L)).as("bad")).first()
      require(s.getAs[Long]("n") == expected && s.getAs[Long]("unique_ids") == expected &&
        s.getAs[Long]("bad") == 0L, "Export incomplet, duplique ou invalide")
    }
    def readRank(path: String, name: String): DataFrame = {
      val raw = load(path)
      val df = raw.select(col(resolve(raw, ids)).cast("long").as("user_id"),
        col(resolve(raw, Seq("pagerank", "page_rank", "score_pagerank", "score", "rank")))
          .cast("double").as(name))
      validate(df, Seq(name))
      df
    }
    try {
      require(!exists(output), "Dossier de sortie deja present : ne pas ecraser " + output)
      val raw = load(root + "/degree_profiles_a2q")
      val in = resolve(raw, Seq("in_degree", "indegree", "in_degree_simple", "simple_in_degree", "degre_entrant", "degre_entrant_simple", "degre_in", "in", "in_simple", "degree_in"))
      val out = resolve(raw, Seq("out_degree", "outdegree", "out_degree_simple", "simple_out_degree", "degre_sortant", "degre_sortant_simple", "degre_out", "out", "out_simple", "degree_out"))
      val degrees = raw.select(col(resolve(raw, ids)).cast("long").as("user_id"),
        col(in).cast("long").as("in_degree"), col(out).cast("long").as("out_degree"))
      validate(degrees, Seq("in_degree", "out_degree"))
      val direct = readRank(root + "/pagerank_v4_direct_0.001/scores_convergents", "pagerank_direct_v4")
      val inverse = readRank(root + "/pagerank_a2q_inverse_0.001", "pagerank_inverse_v3")
      val data = degrees.join(direct, Seq("user_id"), "inner")
        .join(inverse, Seq("user_id"), "inner").persist(StorageLevel.MEMORY_AND_DISK)
      try {
        require(data.count() == expected, "Les exports ne couvrent pas les memes utilisateurs")
        val s = data.agg(sum("in_degree").as("sum_in"), sum("out_degree").as("sum_out"),
          sum("pagerank_inverse_v3").as("sum_inverse"),
          corr(col("out_degree").cast("double"), col("pagerank_inverse_v3")).as("pearson"),
          corr(log1p(col("out_degree").cast("double")), log1p(col("pagerank_inverse_v3"))).as("pearson_log"),
          corr(col("pagerank_direct_v4"), col("pagerank_inverse_v3")).as("pearson_orientations")).first()
        require(s.getAs[Long]("sum_in") == edges && s.getAs[Long]("sum_out") == edges,
          "Sommes des degres incorrectes")
        require(math.abs(s.getAs[Double]("sum_inverse") / expected.toDouble - 1.0) < 1e-6,
          "Normalisation du PageRank inverse inattendue")
        def top(metric: String): DataFrame = {
          val order = Seq(col(metric).desc, col("user_id").asc)
          data.orderBy(order: _*).limit(100)
            .withColumn("rang", row_number().over(Window.orderBy(order: _*)))
            .select("rang", "user_id", "in_degree", "out_degree", "pagerank_direct_v4", "pagerank_inverse_v3")
        }
        val topOut = top("out_degree").persist(StorageLevel.MEMORY_AND_DISK)
        val topInv = top("pagerank_inverse_v3").persist(StorageLevel.MEMORY_AND_DISK)
        try {
          def members(df: DataFrame, k: Int): Set[Long] =
            df.filter(col("rang") <= k).select("user_id").as[Long].collect().toSet
          val c10 = (members(topOut, 10) intersect members(topInv, 10)).size
          val c100 = (members(topOut, 100) intersect members(topInv, 100)).size
          val metrics = Seq(
            ("nb_utilisateurs", expected.toDouble),
            ("somme_in_degree", s.getAs[Long]("sum_in").toDouble),
            ("somme_out_degree", s.getAs[Long]("sum_out").toDouble),
            ("pearson_out_degree_pagerank_inverse", s.getAs[Double]("pearson")),
            ("pearson_log1p_out_degree_pagerank_inverse", s.getAs[Double]("pearson_log")),
            ("pearson_pagerank_direct_v4_inverse_v3", s.getAs[Double]("pearson_orientations")),
            ("top10_communs", c10.toDouble), ("top100_communs", c100.toDouble),
            ("top100_jaccard", c100.toDouble / (200 - c100)),
            ("somme_pagerank_inverse", s.getAs[Double]("sum_inverse"))
          ).toDF("indicateur", "valeur")
          def save(df: DataFrame, name: String): Unit =
            df.coalesce(1).write.mode("errorifexists").option("header", "true").csv(output + "/" + name)
          println("===== TOP 10 OUT-DEGREE =====")
          topOut.orderBy("rang").show(10, false)
          println("===== TOP 10 PAGERANK INVERSE =====")
          topInv.orderBy("rang").show(10, false)
          println("===== INDICATEURS CONTRIBUTEURS =====")
          metrics.show(30, false)
          save(topOut.orderBy("rang"), "top100_out_degree")
          save(topInv.orderBy("rang"), "top100_pagerank_inverse")
          save(metrics, "metrics")
          println("Resultats : " + output)
          println("===== CLASSEMENT CONTRIBUTEURS REUSSI =====")
        } finally { topOut.unpersist(); topInv.unpersist() }
      } finally data.unpersist()
    } finally spark.stop()
  }
}
