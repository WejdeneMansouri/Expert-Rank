package expertrank

import org.apache.spark.SparkConf
import org.apache.spark.graphx._
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.storage.StorageLevel
import org.apache.hadoop.fs.Path

object StackOverflowMultiPageRank {
  private val expected = Map(
    "c2q" -> (1655353L, 11226829L, 20268151L),
    "c2a" -> (1646338L, 11370342L, 25405374L),
    "global" -> (2601977L, 36233450L, 63497050L))
  private val alpha = 0.15
  private val level = StorageLevel.MEMORY_AND_DISK_SER

  def main(args: Array[String]): Unit = {
    val mode = args.headOption.getOrElse("test").toLowerCase(java.util.Locale.ROOT)
    val partitions = args.lift(1).map(_.toInt).getOrElse(256)
    val tol = args.lift(2).map(_.toDouble).getOrElse(0.001)
    require(mode == "test" || expected.contains(mode), "Mode : test, c2q, c2a, global")
    require(partitions > 0 && tol > 0.0 && tol < 1.0, "Parametres invalides")
    val conf = new SparkConf().set("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
      .set("spark.kryoserializer.buffer.max", "256m")
    GraphXUtils.registerKryoClasses(conf)
    val spark = SparkSession.builder().config(conf).appName(s"ExpertRank - PageRank direct $mode").getOrCreate()
    val sc = spark.sparkContext
    sc.setLogLevel("WARN")
    import spark.implicits._
    spark.conf.set("spark.sql.shuffle.partitions", partitions.toString)
    spark.conf.set("spark.sql.files.maxPartitionBytes", "33554432")
    val root = "file:///opt/expertrank/data/results/stackoverflow"
    def exists(p: String): Boolean = {
      val path = new Path(p)
      path.getFileSystem(sc.hadoopConfiguration).exists(path)
    }
    def csv(df: DataFrame, p: String): Unit =
      df.coalesce(1).write.mode("errorifexists").option("header", "true").csv(p)

    try {
      if (mode == "test") {
        // 1 -> 2 ; 2 -> 2 ; 3 isole. PR brut exact : (.15, 1.85, .15).
        val vs = sc.parallelize(Seq((1L,0), (2L,0), (3L,0)), 2)
        val es = sc.parallelize(Seq(Edge(1L,2L,1), Edge(2L,2L,1)), 2)
        val g = Graph(vs, es, 0, level, level)
        val pr = g.pageRank(0.000001, alpha)
        val actual = pr.vertices.collect().toMap
        val scale = 3.0 / 2.15
        val ref = Map(1L -> (0.15 * scale), 2L -> (1.85 * scale), 3L -> (0.15 * scale))
        require(actual.keySet == ref.keySet, "Sommets test incorrects")
        require(ref.forall { case (id, value) => math.abs(actual(id) - value) < 0.0001 },
          s"Scores test incorrects : $actual")
        require(math.abs(actual.values.sum - 3.0) < 1e-8, "Normalisation test incorrecte")
        actual.toSeq.sortBy(_._1).toDF("user_id", "pagerank").show(false)
        pr.unpersist(blocking = true)
        g.unpersist(blocking = true)
        println("===== TEST PAGERANK MULTIGRAPHE REUSSI =====")
      } else {
        val start = System.nanoTime()
        val (n, m, w) = expected(mode)
        val source = s"file:///opt/expertrank/data/raw/stackoverflow_edges_$mode"
        val suffix = s"${mode}_direct_${tol}"
        val scorePath = s"$root/pagerank_$suffix"
        val topPath = s"$root/top_pagerank_$suffix"
        val statsPath = s"$root/pagerank_statistics_$suffix"
        val checkpoint = s"$root/checkpoints/pagerank_multi_$suffix"
        Seq(scorePath, topPath, statsPath, checkpoint).foreach(p => require(!exists(p), s"Sortie existante : $p ; aucun ecrasement"))
        require(exists(s"$source/_SUCCESS"), "Source non validee")
        require(exists(s"$root/edge_preparation_$mode/summary/_SUCCESS"), "Bilan preparation absent")
        require(exists(s"$root/degree_profiles_$mode/_SUCCESS"), "Profils degres absents")
        sc.setCheckpointDir(checkpoint)
        val raw = spark.read.parquet(source)
        require(Set("src", "dst", "poids").subsetOf(raw.columns.toSet), s"Schema invalide : ${raw.columns.mkString(",")}")
        val edges = raw.select(col("src").cast("long").as("src"), col("dst").cast("long").as("dst"), col("poids").cast("long").as("poids"))
        val input = edges.agg(count(lit(1)), sum("poids"), sum(when(col("src").isNull || col("dst").isNull || col("poids").isNull || col("poids") <= 0L, 1L).otherwise(0L))).first()
        require(input.getLong(0) == m && input.getLong(1) == w && input.getLong(2) == 0L, "Source incoherente")
        // Chaque paire orientee distincte contribue une fois, comme A2Q V3.
        val rdd = edges.select("src", "dst").repartition(partitions, col("src")).rdd.map(r => Edge(r.getLong(0), r.getLong(1), 1))
        val graph = Graph.fromEdges(rdd, 0, level, level)
        require(graph.vertices.count() == n && graph.edges.count() == m, "Graphe incoherent")
        println(s"===== PAGERANK DIRECT ${mode.toUpperCase(java.util.Locale.ROOT)} : $n sommets ; $m arcs ; tolerance $tol =====")
        val prStart = System.nanoTime()
        val pr = graph.pageRank(tol, alpha)
        pr.vertices.toDF("user_id", "pagerank").write.mode("errorifexists").parquet(scorePath)
        val calcExport = (System.nanoTime() - prStart) / 1e9
        pr.unpersist(blocking = true)
        graph.unpersist(blocking = true)
        println("Scores sauvegardes ; verification des invariants")
        val scores = spark.read.parquet(scorePath).persist(level)
        val bad = col("user_id").isNull || col("pagerank").isNull || isnan(col("pagerank")) || abs(col("pagerank")) === lit(Double.PositiveInfinity) || col("pagerank") <= 0.0
        val stats = scores.agg(count(lit(1)), countDistinct("user_id"), sum(when(bad, 1L).otherwise(0L)), sum("pagerank"), min("pagerank"), max("pagerank")).first()
        val sumPR = stats.getDouble(3)
        require(stats.getLong(0) == n && stats.getLong(1) == n && stats.getLong(2) == 0L, "Scores invalides ou couverture incorrecte")
        require(math.abs(sumPR - n.toDouble) / n.toDouble < 1e-8, s"Normalisation incorrecte : $sumPR")
        val ids = spark.read.parquet(s"$root/degree_profiles_$mode").select(col("user_id").cast("long").as("user_id"))
        require(scores.select("user_id").join(ids, Seq("user_id"), "left_anti").limit(1).count() == 0L &&
          ids.join(scores.select("user_id"), Seq("user_id"), "left_anti").limit(1).count() == 0L, "Identifiants PageRank et degres differents")
        val top = scores.orderBy(col("pagerank").desc, col("user_id").asc).limit(100)
        csv(top, topPath)
        println("===== TOP 10 PAGERANK =====")
        top.show(10, false)
        val total = (System.nanoTime() - start) / 1e9
        val summary = Seq((mode.toUpperCase(java.util.Locale.ROOT), "direct", tol, alpha, n, m, 0L, partitions, sumPR, stats.getDouble(4), stats.getDouble(5), true, calcExport, total)).toDF(
          "type_graphe", "orientation", "tolerance", "reset_probability", "nb_utilisateurs", "nb_aretes", "nb_scores_invalides", "nb_partitions", "somme_pagerank", "pagerank_min", "pagerank_max", "invariants_valides", "duree_pagerank_export_s", "duree_totale_avant_bilan_s")
        csv(summary, statsPath)
        summary.show(false)
        scores.unpersist(blocking = true)
        println("===== PAGERANK MULTIGRAPHE REUSSI : INVARIANTS VALIDES =====")
      }
    } finally spark.stop()
  }
}
