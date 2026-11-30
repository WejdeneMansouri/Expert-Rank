package expertrank

import java.util.Locale
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._

object StackOverflowMultiGraphPreparation {
  private val expected = Map("a2q" -> 17823525L, "c2q" -> 20268151L,
    "c2a" -> 25405374L, "global" -> 63497050L)
  private val rawBase = "file:///opt/expertrank/data/raw"
  private val resultBase = "file:///opt/expertrank/data/results/stackoverflow"

  private def aggregateEvents(events: DataFrame): DataFrame =
    events.groupBy("src", "dst").agg(count(lit(1)).as("poids"))

  private def aggregateWeighted(edges: DataFrame): DataFrame =
    edges.groupBy("src", "dst").agg(sum(col("poids")).cast("long").as("poids"))

  def main(args: Array[String]): Unit = {
    val mode = args.headOption.getOrElse("test").toLowerCase(Locale.ROOT)
    require(Set("test", "c2q", "c2a", "global").contains(mode),
      "Mode attendu : test, c2q, c2a ou global")
    val partitions = if (args.length > 1) args(1).toInt else 256
    require(partitions > 0, "Nombre de partitions invalide")
    val spark = SparkSession.builder().appName(s"ExpertRank - Preparation $mode").getOrCreate()
    val sc = spark.sparkContext
    sc.setLogLevel("WARN")
    import spark.implicits._
    spark.conf.set("spark.sql.shuffle.partitions", partitions.toString)
    spark.conf.set("spark.sql.files.maxPartitionBytes", "33554432")

    def pathFor(kind: String): String = s"$rawBase/stackoverflow_edges_$kind"
    def exists(p: String): Boolean = {
      val path = new Path(p)
      path.getFileSystem(sc.hadoopConfiguration).exists(path)
    }
    def loadWeighted(kind: String): DataFrame = {
      val p = pathFor(kind)
      require(exists(s"$p/_SUCCESS"), s"Source non validee : $p")
      val df = spark.read.parquet(p).select(col("src").cast("long").as("src"),
        col("dst").cast("long").as("dst"), col("poids").cast("long").as("poids"))
      val stats = df.agg(count(lit(1)), sum("poids"),
        sum(when(col("src").isNull || col("dst").isNull || col("poids").isNull ||
          col("poids") <= 0L, 1L).otherwise(0L))).first()
      require(stats.getLong(0) > 0L && !stats.isNullAt(1) &&
        stats.getLong(1) == expected(kind) && stats.getLong(2) == 0L,
        s"Poids ou identifiants invalides pour $kind")
      if (kind == "a2q") require(stats.getLong(0) == 16266395L, "Nombre d'aretes A2Q inattendu")
      println(s"Source $kind : ${stats.getLong(0)} aretes ; ${stats.getLong(1)} interactions")
      df
    }

    try {
      if (mode == "test") {
        val a = Seq((1L, 2L), (1L, 2L), (2L, 1L), (3L, 3L)).toDF("src", "dst")
        val b = Seq((1L, 2L), (3L, 4L)).toDF("src", "dst")
        val c = Seq((1L, 2L), (1L, 2L), (4L, 3L)).toDF("src", "dst")
        val aw = aggregateEvents(a)
        val bw = aggregateEvents(b)
        val cw = aggregateEvents(c)
        val actual = aggregateWeighted(aw.unionByName(bw).unionByName(cw))
          .as[(Long, Long, Long)].collect().map { case (s, d, w) => ((s, d), w) }.toMap
        val reference = Map((1L, 2L) -> 5L, (2L, 1L) -> 1L, (3L, 3L) -> 1L,
          (3L, 4L) -> 1L, (4L, 3L) -> 1L)
        require(actual == reference, s"Aggregation incorrecte : $actual")
        require(actual.values.sum == 9L, "Perte d'interactions")
        println("===== TEST PREPARATION MULTIGRAPHE REUSSI =====")
        println("9 interactions ; 5 aretes orientees distinctes ; sens et boucle conserves")
      } else {
        val start = System.nanoTime()
        val output = pathFor(mode)
        val summary = s"$resultBase/edge_preparation_$mode/summary"
        require(!exists(summary), s"Bilan deja present : $summary ; aucun ecrasement")
        val alreadyPrepared = exists(s"$output/_SUCCESS")
        require(alreadyPrepared || !exists(output),
          s"Dossier partiel existant : $output ; examiner avant toute reprise")
        if (!alreadyPrepared) {
          val weighted = if (mode == "global") {
            aggregateWeighted(loadWeighted("a2q").unionByName(loadWeighted("c2q"))
              .unionByName(loadWeighted("c2a")))
          } else {
            val raw = spark.read.parquet(s"$rawBase/stackoverflow_parquet")
            require(Set("src", "dst", "unix_ts", "type_interaction").subsetOf(raw.columns.toSet),
              s"Schema source inattendu : ${raw.columns.mkString(", ")}")
            val events = raw.filter(upper(col("type_interaction")) === mode.toUpperCase(Locale.ROOT))
              .select(col("src").cast("long").as("src"), col("dst").cast("long").as("dst"))
            val stats = events.agg(count(lit(1)),
              sum(when(col("src").isNull || col("dst").isNull, 1L).otherwise(0L))).first()
            require(stats.getLong(0) == expected(mode) && !stats.isNullAt(1) &&
              stats.getLong(1) == 0L, s"Interactions brutes invalides pour $mode")
            println(s"===== AGREGATION ${mode.toUpperCase(Locale.ROOT)} : ${stats.getLong(0)} interactions =====")
            aggregateEvents(events)
          }
          weighted.write.mode("errorifexists").parquet(output)
        } else println(s"Reprise d'un export complet existant : $output")

        val edges = loadWeighted(mode)
        val s = edges.agg(count(lit(1)), sum("poids"), min("poids"), max("poids"),
          sum(when(col("src") === col("dst"), 1L).otherwise(0L)),
          sum(when(col("src") === col("dst"), col("poids")).otherwise(0L))).first()
        val m = s.getLong(0)
        val total = s.getLong(1)
        val n = edges.select(col("src").as("user_id"))
          .union(edges.select(col("dst").as("user_id"))).distinct().count()
        val duplicatePairs = edges.groupBy("src", "dst").count().filter(col("count") > 1L).count()
        require(duplicatePairs == 0L && m <= total && n > 0L && total == expected(mode),
          "Invariants de preparation non respectes")
        if (mode == "global") require(n == 2601977L, s"Nombre global d'utilisateurs inattendu : $n")
        val seconds = (System.nanoTime() - start) / 1e9
        val bilan = Seq((mode.toUpperCase(Locale.ROOT), n, m, total, s.getLong(2),
          s.getLong(3), s.getLong(4), s.getLong(5), duplicatePairs, partitions, true, seconds))
          .toDF("type_graphe", "nb_utilisateurs", "nb_aretes_distinctes", "nb_interactions",
            "poids_min", "poids_max", "nb_boucles_distinctes", "nb_interactions_boucles",
            "nb_paires_dupliquees", "nb_partitions_demandees", "invariants_valides", "duree_s")
        bilan.coalesce(1).write.mode("errorifexists").option("header", "true").csv(summary)
        bilan.show(false)
        println(s"Aretes : $output")
        println(s"Bilan : $summary")
        println("===== PREPARATION MULTIGRAPHE REUSSIE : INVARIANTS VALIDES =====")
      }
    } finally spark.stop()
  }
}
