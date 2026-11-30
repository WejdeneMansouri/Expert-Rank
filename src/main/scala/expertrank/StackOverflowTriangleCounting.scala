package expertrank

import org.apache.spark.SparkConf
import org.apache.spark.graphx._
import org.apache.spark.graphx.lib.TriangleCount
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.storage.StorageLevel
import org.apache.hadoop.fs.Path

object StackOverflowTriangleCounting {
  private def canonical(edges: DataFrame): DataFrame = {
    edges.filter(col("src") =!= col("dst"))
      .select(least(col("src"), col("dst")).as("src"),
        greatest(col("src"), col("dst")).as("dst"))
      .distinct()
  }

  def main(args: Array[String]): Unit = {
    val mode = args.headOption.getOrElse("test")
    require(Set("test", "full").contains(mode), "Mode attendu : test ou full")
    val partitions = if (args.length > 1) args(1).toInt else 256
    require(partitions > 0, "Nombre de partitions invalide")
    val conf = new SparkConf()
      .set("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
      .set("spark.kryoserializer.buffer.max", "256m")
    GraphXUtils.registerKryoClasses(conf)
    val spark = SparkSession.builder().config(conf)
      .appName(s"ExpertRank - Triangle Counting A2Q $mode").getOrCreate()
    val sc = spark.sparkContext
    sc.setLogLevel("WARN")
    import spark.implicits._
    val level = StorageLevel.MEMORY_AND_DISK_SER
    val start = System.nanoTime()
    val base = "file:///opt/expertrank/data/results/stackoverflow"
    val source = "file:///opt/expertrank/data/raw/stackoverflow_edges_a2q"
    val output = base + "/triangle_counting_a2q"
    def csv(df: DataFrame, name: String): Unit = {
      df.coalesce(1).write.mode("errorifexists").option("header", "true").csv(output + "/" + name)
    }
    def exists(p: String): Boolean = {
      val path = new Path(p)
      path.getFileSystem(sc.hadoopConfiguration).exists(path)
    }
    try {
      spark.conf.set("spark.sql.shuffle.partitions", partitions.toString)
      spark.conf.set("spark.sql.files.maxPartitionBytes", "33554432")
      if (mode == "test") {
        // K4: 4 triangles; pendant vertex 5; self-loop-only vertex 6.
        // Repeated and opposite arcs must disappear in the projection.
        val raw = Seq((1L,2L),(2L,1L),(1L,2L),(1L,3L),(1L,4L),
          (2L,3L),(2L,4L),(3L,4L),(4L,5L),(6L,6L)).toDF("src","dst")
        val projected = canonical(raw)
        require(projected.count() == 7L, "Projection de test incorrecte")
        val edges = projected.rdd.map(r => Edge(r.getLong(0), r.getLong(1), 1))
        val vertices = sc.parallelize((1L to 6L).map(id => (id, 0)), 2)
        val graph = Graph(vertices, edges, 0, level, level)
          .partitionBy(PartitionStrategy.EdgePartition2D, partitions)
        val counts = TriangleCount.runPreCanonicalized(graph).vertices.collect().toMap
        val expected = Map(1L -> 3, 2L -> 3, 3L -> 3, 4L -> 3, 5L -> 0, 6L -> 0)
        require(counts == expected, s"Resultat test incorrect : $counts")
        println("===== TEST TRIANGLE COUNTING REUSSI =====")
        println("6 sommets, 7 aretes non orientees, 4 triangles uniques")
        counts.toSeq.sortBy(_._1).foreach { case (id, n) => println(s"$id : $n") }
      } else {
        require(!exists(output), "Dossier de sortie existant : aucun ecrasement autorise")
        require(exists(base + "/connected_components_a2q/memberships/_SUCCESS"),
          "Liste validee des utilisateurs A2Q indisponible")
        val raw = spark.read.parquet(source).select("src", "dst")
        val inputN = 2464606L
        val inputM = 16266395L
        val rawStats = raw.agg(count(lit(1)),
          sum(when(col("src") === col("dst"), 1L).otherwise(0L)),
          sum(when(col("src").isNull || col("dst").isNull, 1L).otherwise(0L))).first()
        val directedM = rawStats.getLong(0)
        val loops = rawStats.getLong(1)
        require(directedM == inputM && rawStats.getLong(2) == 0L, "Source A2Q incorrecte")
        val vertices = spark.read.parquet(base + "/connected_components_a2q/memberships")
          .select("user_id").rdd.map(r => (r.getLong(0), 0))
        println(s"===== PROJECTION CANONIQUE A2Q : $directedM aretes ; $loops boucles =====")
        // Materialize to Parquet: no SQL lineage during GraphX triangle computation.
        canonical(raw).repartition(partitions).write.mode("errorifexists")
          .parquet(output + "/canonical_edges")
        val projected = spark.read.parquet(output + "/canonical_edges")
        val undirectedM = projected.count()
        require(undirectedM > 0L && undirectedM <= directedM - loops,
          "Nombre d'aretes canoniques invalide")
        val mergedReverse = directedM - loops - undirectedM
        println(s"Aretes non orientees distinctes : $undirectedM")
        println(s"Relations reciproques fusionnees (source deja dedupliquee) : $mergedReverse")
        val edges = projected.rdd.map(r => Edge(r.getLong(0), r.getLong(1), 1))
        val graph = Graph(vertices, edges, 0, level, level)
          .partitionBy(PartitionStrategy.EdgePartition2D, partitions).persist(level)
        val n = graph.vertices.count()
        val m = graph.edges.count()
        require(n == inputN && m == undirectedM, "Comptages GraphX incorrects")
        val degrees = graph.degrees.persist(level)
        val maxDegree = degrees.values.fold(0)((a, b) => math.max(a, b))
        // Native TriangleCount accumulates twice the local count in Int.
        require(maxDegree.toLong * (maxDegree.toLong - 1L) <= Int.MaxValue.toLong,
          "Risque de debordement Int dans TriangleCount natif")
        println(s"Sommets : $n ; aretes simples : $m ; degre maximal : $maxDegree")
        println("===== CALCUL TRIANGLE COUNTING GRAPHX =====")
        val t = System.nanoTime()
        val tri = TriangleCount.runPreCanonicalized(graph)
        val profiles = tri.vertices.leftJoin(degrees) { (_, triangles, degree) =>
          (triangles.toLong, degree.getOrElse(0).toLong)
        }.map { case (id, (triangles, degree)) => (id, degree, triangles) }
          .toDF("user_id", "degree", "triangle_count")
        val withWedges = profiles.withColumn("wedges",
          expr("(degree * (degree - 1L)) DIV 2L").cast("long"))
          .withColumn("local_clustering", when(col("wedges") > 0L,
            col("triangle_count").cast("double") / col("wedges")).otherwise(0.0))
        withWedges.write.mode("errorifexists").parquet(output + "/triangle_profiles")
        val calcSeconds = (System.nanoTime() - t) / 1e9
        println("Profils triangles sauvegardes ; verification des invariants")
        // Dedicated Spark application: after materialization, release GraphX caches.
        sc.getPersistentRDDs.values.foreach(_.unpersist(blocking = true))
        val p = spark.read.parquet(output + "/triangle_profiles")
        val stats = p.agg(count(lit(1)), countDistinct(col("user_id")),
          sum("degree"), sum("triangle_count"), sum("wedges"),
          max("triangle_count"),
          sum(when(col("triangle_count") > 0L, 1L).otherwise(0L)),
          sum(when(col("degree") === 0L, 1L).otherwise(0L)),
          avg("local_clustering"),
          sum(when(col("user_id").isNull || col("degree").isNull || col("triangle_count").isNull ||
            col("wedges").isNull || col("local_clustering").isNull ||
            col("degree") < 0L || col("triangle_count") < 0L ||
            col("triangle_count") > col("wedges") || col("local_clustering") < 0.0 ||
            col("local_clustering") > 1.0, 1L).otherwise(0L))).first()
        val degreeSum = stats.getLong(2)
        val triangleSum = stats.getLong(3)
        val wedges = stats.getLong(4)
        val maxTriangles = stats.getLong(5)
        val participating = stats.getLong(6)
        val isolates = stats.getLong(7)
        val meanClustering = stats.getDouble(8)
        val invalid = stats.getLong(9)
        require(stats.getLong(0) == n && stats.getLong(1) == n, "Couverture utilisateurs incorrecte")
        require(degreeSum == 2L * m, "Somme des degres incorrecte")
        require(triangleSum >= 0L && triangleSum % 3L == 0L, "Somme triangles non divisible par 3")
        require(invalid == 0L && triangleSum <= wedges, "Invariants triangles non respectes")
        val uniqueTriangles = triangleSum / 3L
        val transitivity = if (wedges == 0L) 0.0 else triangleSum.toDouble / wedges.toDouble
        val top = p.orderBy(col("triangle_count").desc, col("user_id").asc).limit(100)
        println("===== TOP 10 UTILISATEURS PAR TRIANGLES =====")
        top.show(10, false)
        csv(top, "top100_triangles")
        csv(p.groupBy("triangle_count").agg(count(lit(1)).as("nb_utilisateurs"))
          .orderBy("triangle_count"), "triangle_distribution")
        val seconds = (System.nanoTime() - start) / 1e9
        val summary = Seq((n, directedM, loops, mergedReverse, m, degreeSum,
          uniqueTriangles, triangleSum, participating, n - participating, isolates,
          maxDegree, maxTriangles, wedges, meanClustering, transitivity,
          partitions, invalid, true, calcSeconds, seconds)).toDF(
          "nb_utilisateurs", "nb_aretes_orientees", "nb_boucles_supprimees",
          "nb_paires_reciproques_fusionnees", "nb_aretes_non_orientees", "somme_degres",
          "nb_triangles_uniques", "somme_triangles_locaux", "nb_utilisateurs_avec_triangle",
          "nb_utilisateurs_sans_triangle", "nb_sommets_isoles", "degre_max", "triangles_max",
          "nb_triplets_centres", "clustering_local_moyen", "transitivite_globale",
          "nb_partitions_demandees", "nb_profils_invalides", "invariants_valides",
          "duree_calcul_export_s", "duree_totale_s")
        csv(summary, "summary")
        println("===== BILAN TRIANGLE COUNTING A2Q =====")
        summary.show(false)
        println(s"Resultats : $output")
        println("===== TRIANGLE COUNTING REUSSI : INVARIANTS VALIDES =====")
      }
    } finally {
      spark.stop()
    }
  }
}
