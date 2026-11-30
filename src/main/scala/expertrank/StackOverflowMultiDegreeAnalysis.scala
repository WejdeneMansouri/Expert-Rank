package expertrank

import org.apache.spark.SparkConf
import org.apache.spark.graphx._
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window
import org.apache.spark.storage.StorageLevel
import org.apache.hadoop.fs.Path

object StackOverflowMultiDegreeAnalysis {
  private type Degrees = (Long, Long, Long, Long)
  private val zero: Degrees = (0L, 0L, 0L, 0L)
  private val level = StorageLevel.MEMORY_AND_DISK_SER
  // (sommets, arcs distincts, somme des poids)
  private val expected = Map(
    "c2q" -> (1655353L, 11226829L, 20268151L),
    "c2a" -> (1646338L, 11370342L, 25405374L),
    "global" -> (2601977L, 36233450L, 63497050L))

  private def profiles(graph: Graph[Int, Long]): RDD[(Long, Long, Long, Long, Long)] = {
    val messages = graph.aggregateMessages[Degrees](
      ctx => {
        ctx.sendToSrc((0L, 1L, 0L, ctx.attr))
        ctx.sendToDst((1L, 0L, ctx.attr, 0L))
      },
      (a, b) => (a._1 + b._1, a._2 + b._2, a._3 + b._3, a._4 + b._4),
      TripletFields.EdgeOnly)
    graph.vertices.leftJoin(messages) { (_, _, msg) => msg.getOrElse(zero) }
      .map { case (id, (in, out, win, wout)) => (id, in, out, win, wout) }
  }

  def main(args: Array[String]): Unit = {
    val mode = args.headOption.getOrElse("test").toLowerCase(java.util.Locale.ROOT)
    require(mode == "test" || expected.contains(mode), "Mode : test, c2q, c2a ou global")
    val partitions = if (args.length > 1) args(1).toInt else 256
    require(partitions > 0, "Nombre de partitions invalide")
    val conf = new SparkConf().set("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
      .set("spark.kryoserializer.buffer.max", "256m")
    GraphXUtils.registerKryoClasses(conf)
    val spark = SparkSession.builder().config(conf)
      .appName(s"ExpertRank - Degres $mode").getOrCreate()
    val sc = spark.sparkContext
    sc.setLogLevel("WARN")
    import spark.implicits._
    spark.conf.set("spark.sql.shuffle.partitions", partitions.toString)
    spark.conf.set("spark.sql.files.maxPartitionBytes", "33554432")
    val names = Seq("user_id", "in_degree", "out_degree", "weighted_in_degree", "weighted_out_degree")
    val metrics = names.tail
    val root = "file:///opt/expertrank/data/results/stackoverflow"
    val rawRoot = "file:///opt/expertrank/data/raw"
    def exists(p: String): Boolean = {
      val path = new Path(p)
      path.getFileSystem(sc.hadoopConfiguration).exists(path)
    }
    def csv(df: DataFrame, p: String): Unit =
      df.coalesce(1).write.mode("errorifexists").option("header", "true").csv(p)
    def edgeRDD(df: DataFrame): RDD[Edge[Long]] =
      df.select("src", "dst", "poids").repartition(partitions, col("src"))
        .rdd.map(r => Edge(r.getLong(0), r.getLong(1), r.getLong(2)))

    try {
      if (mode == "test") {
        val raw = Seq((1L,2L,3L),(2L,1L,2L),(2L,2L,4L),
          (3L,2L,5L),(2L,4L,1L)).toDF("src", "dst", "poids")
        val vertices = sc.parallelize((1L to 5L).map(id => (id, 0)), 2)
        val graph = Graph(vertices, edgeRDD(raw), 0, level, level)
        val actual = profiles(graph).collect().sortBy(_._1).toSeq
        val reference = Seq((1L,1L,1L,2L,3L),(2L,3L,3L,12L,7L),
          (3L,0L,1L,0L,5L),(4L,1L,0L,1L,0L),(5L,0L,0L,0L,0L))
        require(actual == reference, s"Degres de test incorrects : $actual")
        require(actual.map(_._2).sum == 5L && actual.map(_._3).sum == 5L &&
          actual.map(_._4).sum == 15L && actual.map(_._5).sum == 15L,
          "Sommes des degres du test incorrectes")
        actual.toDF(names: _*).show(false)
        graph.unpersist(blocking = true)
        println("===== TEST DEGRES MULTIGRAPHE REUSSI =====")
        println("5 sommets ; 5 arcs ; 15 interactions ; boucle et sommet isole verifies")
      } else {
        val start = System.nanoTime()
        val (n, m, w) = expected(mode)
        val source = s"$rawRoot/stackoverflow_edges_$mode"
        val profilePath = s"$root/degree_profiles_$mode"
        val distPath = s"$root/degree_distribution_$mode"
        val topPath = s"$root/top_degree_$mode"
        val partitionPath = s"$root/partition_statistics_$mode"
        val summaryPath = s"$root/degree_summary_$mode"
        Seq(profilePath, distPath, topPath, partitionPath, summaryPath).foreach { p =>
          require(!exists(p), s"Sortie existante : $p ; aucun ecrasement")
        }
        require(exists(s"$source/_SUCCESS"), s"Source non validee : $source")
        require(exists(s"$root/edge_preparation_$mode/summary/_SUCCESS"), "Bilan de preparation absent")
        val raw = spark.read.parquet(source)
        require(Set("src", "dst", "poids").subsetOf(raw.columns.toSet), "Schema source incorrect")
        val edges = raw.select(col("src").cast("long").as("src"),
          col("dst").cast("long").as("dst"), col("poids").cast("long").as("poids"))
        val input = edges.agg(count(lit(1)), sum("poids"),
          sum(when(col("src").isNull || col("dst").isNull || col("poids").isNull ||
            col("poids") <= 0L, 1L).otherwise(0L))).first()
        require(input.getLong(0) == m && input.getLong(1) == w && input.getLong(2) == 0L,
          "Comptages ou poids source invalides")
        println(s"===== DEGRES ${mode.toUpperCase(java.util.Locale.ROOT)} : $m arcs ; $w interactions =====")
        val graph = Graph.fromEdges(edgeRDD(edges), 0, level, level)
        val actualN = graph.vertices.count()
        require(actualN == n, s"Nombre de sommets inattendu : $actualN")
        val parts = graph.edges.mapPartitionsWithIndex { (i, it) =>
          var count = 0L
          var weight = 0L
          while (it.hasNext) { val e = it.next(); count += 1L; weight += e.attr }
          Iterator((i, count, weight))
        }.collect().sortBy(_._1)
        require(parts.map(_._2).sum == m && parts.map(_._3).sum == w,
          "Sommes du partitionnement incorrectes")
        println(s"Sommets : $actualN ; partitions effectives : ${parts.length}")
        println("===== CALCUL GRAPHX AGGREGATEMESSAGES =====")
        profiles(graph).toDF(names: _*).write.mode("errorifexists").parquet(profilePath)
        graph.unpersist(blocking = true)
        println("Profils sauvegardes ; validation et distributions")
        val data = spark.read.parquet(profilePath).persist(StorageLevel.MEMORY_AND_DISK)
        try {
          val bad = col("user_id").isNull || metrics.map(k => col(k).isNull || col(k) < 0L).reduce(_ || _) ||
            col("weighted_in_degree") < col("in_degree") || col("weighted_out_degree") < col("out_degree")
          val stats = data.agg(count(lit(1)), countDistinct("user_id"),
            sum("in_degree"), sum("out_degree"), sum("weighted_in_degree"), sum("weighted_out_degree"),
            sum(when(bad, 1L).otherwise(0L)), max("in_degree"), max("out_degree"),
            max("weighted_in_degree"), max("weighted_out_degree")).first()
          require(stats.getLong(0) == n && stats.getLong(1) == n &&
            stats.getLong(2) == m && stats.getLong(3) == m &&
            stats.getLong(4) == w && stats.getLong(5) == w && stats.getLong(6) == 0L,
            "Invariants des profils non respectes")
          val extended = data.withColumn("total_degree", col("in_degree") + col("out_degree"))
            .withColumn("weighted_total_degree", col("weighted_in_degree") + col("weighted_out_degree"))
          val allMetrics = metrics ++ Seq("total_degree", "weighted_total_degree")
          val dist = extended.select(explode(array(allMetrics.map(k =>
            struct(lit(k).as("metric"), col(k).as("degree"))): _*)).as("d"))
            .select("d.metric", "d.degree").groupBy("metric", "degree")
            .agg(count(lit(1)).as("nb_utilisateurs")).persist(StorageLevel.MEMORY_AND_DISK)
          try {
            val totals = dist.groupBy("metric").agg(sum("nb_utilisateurs").as("n"))
              .as[(String, Long)].collect().toMap
            require(totals == allMetrics.map(k => k -> n).toMap, "Distribution incomplete")
            csv(dist.orderBy("metric", "degree"), distPath)
          } finally dist.unpersist(blocking = true)
          val top = metrics.map { k =>
            val order = Seq(col(k).desc, col("user_id").asc)
            data.orderBy(order: _*).limit(100)
              .withColumn("rang", row_number().over(Window.orderBy(order: _*)))
              .withColumn("metric", lit(k))
              .select((Seq("metric", "rang") ++ names).map(col): _*)
          }.reduce(_.unionByName(_))
          csv(top.orderBy("metric", "rang"), topPath)
          spark.read.option("header", "true").option("inferSchema", "true").csv(topPath)
            .filter(col("metric") === "in_degree").orderBy("rang").show(10, false)
          val mean = m.toDouble / parts.length
          val maxPart = parts.map(_._2).max
          val minPart = parts.map(_._2).min
          val cv = math.sqrt(parts.map(p => math.pow(p._2.toDouble - mean, 2)).sum / parts.length) / mean
          csv(parts.toSeq.toDF("partition_id", "nb_aretes", "somme_poids"), partitionPath)
          val seconds = (System.nanoTime() - start) / 1e9
          val summary = Seq((mode.toUpperCase(java.util.Locale.ROOT), n, m, w,
            stats.getLong(2), stats.getLong(3), stats.getLong(4), stats.getLong(5),
            stats.getLong(7), stats.getLong(8), stats.getLong(9), stats.getLong(10),
            partitions, parts.length, minPart, maxPart, maxPart / mean, cv,
            stats.getLong(6), true, seconds)).toDF("type_graphe", "nb_utilisateurs", "nb_aretes", "nb_interactions",
            "somme_in_degree", "somme_out_degree", "somme_weighted_in_degree", "somme_weighted_out_degree",
            "max_in_degree", "max_out_degree", "max_weighted_in_degree", "max_weighted_out_degree",
            "nb_partitions_demandees", "nb_partitions_effectives", "min_aretes_partition", "max_aretes_partition",
            "ratio_max_moyenne", "coefficient_variation_partitions", "nb_profils_invalides", "invariants_valides", "duree_s")
          csv(summary, summaryPath)
          summary.show(false)
          println("===== DEGRES MULTIGRAPHE REUSSIS : INVARIANTS VALIDES =====")
        } finally data.unpersist(blocking = true)
      }
    } finally spark.stop()
  }
}
