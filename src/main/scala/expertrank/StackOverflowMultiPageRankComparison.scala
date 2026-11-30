
package expertrank

import org.apache.spark.SparkConf
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window
import org.apache.spark.storage.StorageLevel
import org.apache.hadoop.fs.Path

object StackOverflowMultiPageRankComparison {

  case class GraphConfig(
    name: String,
    vertices: Long,
    edges: Long,
    pagerankPath: String
  )

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .config(new SparkConf())
      .appName("ExpertRank - Comparaison MultiGraph PageRank InDegree")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.shuffle.partitions", "128")

    import spark.implicits._

    val root = "file:///opt/expertrank/data/results/stackoverflow"

    val configs = Seq(
      GraphConfig(
        "c2q",
        1655353L,
        11226829L,
        root + "/pagerank_c2q_direct_0.001"
      ),
      GraphConfig(
        "c2a",
        1646338L,
        11370342L,
        root + "/pagerank_c2a_direct_0.001"
      ),
      GraphConfig(
        "global",
        2601977L,
        36233450L,
        root + "/pagerank_global_v3_direct_0.001/run01/" +
          "final_724a21009acb4dccb2f1a8c918ef25d6/scores"
      )
    )

    val requested =
      args.headOption.getOrElse("all").toLowerCase

    val selected =
      if (requested == "all") configs
      else configs.filter(_.name == requested)

    val hadoopConf = spark.sparkContext.hadoopConfiguration

    def exists(path: String): Boolean = {
      val p = new Path(path)
      p.getFileSystem(hadoopConf).exists(p)
    }

    def normalise(s: String): String =
      s.toLowerCase(java.util.Locale.ROOT)
        .replaceAll("[^a-z0-9]", "")

    def resolve(
      df: DataFrame,
      options: Seq[String]
    ): String = {

      options.iterator.flatMap { option =>
        df.columns.filter(c =>
          normalise(c) == normalise(option)
        )
      }.toSeq.headOption.getOrElse(
        throw new IllegalArgumentException(
          "Colonne introuvable. Attendues : " +
          options.mkString(", ") +
          "; Disponibles : " +
          df.columns.mkString(", ")
        )
      )
    }

    def readMetric(
      path: String,
      aliases: Seq[String],
      name: String,
      metricType: String,
      expected: Long
    ): DataFrame = {

      require(
        exists(path + "/_SUCCESS"),
        "Export non valide : " + path
      )

      val raw = spark.read.parquet(path)

      println("Lecture : " + path)
      raw.printSchema()

      val id = resolve(
        raw,
        Seq(
          "user_id", "vertex_id", "id",
          "userId", "ownerId", "utilisateur_id",
          "id_utilisateur", "vertex", "sommet"
        )
      )

      val metric = resolve(raw, aliases)

      val df = raw.select(
        col(id).cast("long").as("user_id"),
        col(metric).cast(metricType).as(name)
      )

      val bad =
        col("user_id").isNull ||
        col(name).isNull ||
        isnan(col(name).cast("double")) ||
        (abs(col(name).cast("double")) ===
          lit(Double.PositiveInfinity)) ||
        (col(name) < 0)

      val stats = df.agg(
        count(lit(1)).as("n"),
        countDistinct("user_id").as("unique_ids"),
        sum(when(bad, 1L).otherwise(0L))
          .as("invalides")
      ).first()

      require(
        stats.getAs[Long]("n") == expected &&
        stats.getAs[Long]("unique_ids") == expected &&
        stats.getAs[Long]("invalides") == 0L,
        "Export incorrect : " + path
      )

      println("Export valide : " + expected + " utilisateurs")

      df
    }

    def compare(g: GraphConfig): Unit = {

      val start = System.nanoTime()

      println("\n========================================")
      println("COMPARAISON : " + g.name.toUpperCase)
      println("========================================")

      val out =
        root + "/comparison_pagerank_indegree_" + g.name

      require(
        !exists(out),
        "Le dossier existe deja : " + out
      )

      if (g.name == "global") {
        val finalRoot = g.pagerankPath.stripSuffix("/scores")

        require(
          exists(finalRoot + "/_VALIDATED"),
          "PageRank GLOBAL non valide"
        )
      }

      val degrees = readMetric(
        root + "/degree_profiles_" + g.name,
        Seq(
          "in_degree", "indegree",
          "in_degree_simple", "simple_in_degree",
          "degre_entrant", "degre_entrant_simple",
          "degre_in", "in", "in_simple", "degree_in"
        ),
        "in_degree",
        "long",
        g.vertices
      )

      val ranks = readMetric(
        g.pagerankPath,
        Seq(
          "pagerank", "page_rank",
          "score_pagerank", "score", "rank"
        ),
        "pagerank",
        "double",
        g.vertices
      )

      val data = degrees
        .join(ranks, Seq("user_id"), "inner")
        .persist(StorageLevel.MEMORY_AND_DISK)

      try {

        val stats = data.agg(
          count(lit(1)).as("n"),

          corr(
            col("in_degree").cast("double"),
            col("pagerank")
          ).as("pearson"),

          corr(
            log1p(col("in_degree").cast("double")),
            log1p(col("pagerank"))
          ).as("pearson_log"),

          sum("in_degree").as("sum_degree"),
          sum("pagerank").as("sum_pagerank")

        ).first()

        require(
          stats.getAs[Long]("n") == g.vertices,
          "Les exports ne couvrent pas les memes utilisateurs"
        )

        require(
          stats.getAs[Long]("sum_degree") == g.edges,
          "Somme InDegree incorrecte"
        )

        val rankSum =
          stats.getAs[Double]("sum_pagerank")

        require(
          math.abs(rankSum - g.vertices.toDouble) <=
            g.vertices.toDouble * 1e-6,
          "Normalisation PageRank incorrecte"
        )

        val pearson =
          stats.getAs[Double]("pearson")

        val pearsonLog =
          stats.getAs[Double]("pearson_log")

        require(
          !stats.isNullAt(stats.fieldIndex("pearson")) &&
          !stats.isNullAt(stats.fieldIndex("pearson_log")) &&
          !pearson.isNaN && !pearson.isInfinity &&
          !pearsonLog.isNaN && !pearsonLog.isInfinity,
          "Correlation invalide"
        )

        def ranked(metric: String): DataFrame = {

          val order = Seq(
            col(metric).desc,
            col("user_id").asc
          )

          data.orderBy(order: _*)
            .limit(100)
            .withColumn(
              "rang",
              row_number().over(
                Window.orderBy(order: _*)
              )
            )
            .select(
              "rang", "user_id",
              "in_degree", "pagerank"
            )
        }

        val td = ranked("in_degree")
          .persist(StorageLevel.MEMORY_AND_DISK)

        val tp = ranked("pagerank")
          .persist(StorageLevel.MEMORY_AND_DISK)

        try {

          val degreeIds = td.orderBy("rang")
            .select("user_id")
            .as[Long]
            .collect()

          val rankIds = tp.orderBy("rang")
            .select("user_id")
            .as[Long]
            .collect()

          require(
            degreeIds.length == 100 &&
            rankIds.length == 100,
            "TOP 100 incomplet"
          )

          val common10 =
            degreeIds.take(10).toSet
              .intersect(rankIds.take(10).toSet)

          val common100 =
            degreeIds.toSet.intersect(rankIds.toSet)

          val jaccard10 =
            common10.size.toDouble /
              (20 - common10.size)

          val jaccard100 =
            common100.size.toDouble /
              (200 - common100.size)

          val metrics = Seq(
            ("nb_utilisateurs", g.vertices.toDouble),
            ("nb_aretes", g.edges.toDouble),
            ("somme_in_degree",
              stats.getAs[Long]("sum_degree").toDouble),
            ("somme_pagerank", rankSum),
            ("pearson_degree_pagerank", pearson),
            ("pearson_log1p_degree_pagerank", pearsonLog),
            ("top10_communs", common10.size.toDouble),
            ("top100_communs", common100.size.toDouble),
            ("top10_jaccard", jaccard10),
            ("top100_jaccard", jaccard100)
          ).toDF("indicateur", "valeur")

          val commonUsers = td
            .select(
              col("user_id"),
              col("rang").as("rang_indegree"),
              col("in_degree"),
              col("pagerank")
            )
            .join(
              tp.select(
                col("user_id"),
                col("rang").as("rang_pagerank")
              ),
              Seq("user_id"),
              "inner"
            )
            .withColumn(
              "ecart_rang",
              abs(col("rang_indegree") -
                col("rang_pagerank"))
            )

          def saveCsv(
            df: DataFrame,
            name: String
          ): Unit = {

            df.coalesce(1)
              .write
              .mode("errorifexists")
              .option("header", "true")
              .csv(out + "/" + name)
          }

          println("===== TOP 10 IN-DEGREE =====")
          td.orderBy("rang").show(10, false)

          println("===== TOP 10 PAGERANK =====")
          tp.orderBy("rang").show(10, false)

          println("===== INDICATEURS =====")
          metrics.show(30, false)

          saveCsv(
            td.orderBy("rang"),
            "top100_indegree"
          )

          saveCsv(
            tp.orderBy("rang"),
            "top100_pagerank"
          )

          saveCsv(
            commonUsers.orderBy("rang_pagerank"),
            "utilisateurs_communs_top100"
          )

          saveCsv(metrics, "metrics")

          val duration =
            (System.nanoTime() - start) / 1e9

          val summary = Seq(
            (
              g.name,
              g.vertices,
              g.edges,
              pearson,
              pearsonLog,
              common10.size,
              common100.size,
              jaccard10,
              jaccard100,
              duration
            )
          ).toDF(
            "type_graphe",
            "nb_utilisateurs",
            "nb_aretes",
            "pearson",
            "pearson_log1p",
            "top10_communs",
            "top100_communs",
            "jaccard_top10",
            "jaccard_top100",
            "duree_s"
          )

          saveCsv(summary, "summary")

          val marker = new Path(out + "/_VALIDATED")

          marker.getFileSystem(hadoopConf)
            .create(marker, false).close()

          println("Duree totale : " + duration + " s")
          println("Resultats : " + out)
          println(
            "===== COMPARAISON " +
            g.name.toUpperCase +
            " VALIDEE ====="
          )

        } finally {
          td.unpersist()
          tp.unpersist()
        }

      } finally {
        data.unpersist()
      }
    }

    try {

      require(
        selected.nonEmpty,
        "Argument attendu : c2q, c2a, global ou all"
      )

      selected.foreach { g =>
        require(
          !exists(root + "/comparison_pagerank_indegree_" + g.name),
          "Dossier de comparaison deja existant : " + g.name
        )
        require(
          exists(root + "/degree_profiles_" + g.name + "/_SUCCESS"),
          "Degres non disponibles : " + g.name
        )
        require(
          exists(g.pagerankPath + "/_SUCCESS"),
          "PageRank non disponible : " + g.name
        )
      }

      selected.foreach(compare)

      println("===== COMPARAISONS TERMINEES =====")

    } finally {
      spark.stop()
    }
  }
}
