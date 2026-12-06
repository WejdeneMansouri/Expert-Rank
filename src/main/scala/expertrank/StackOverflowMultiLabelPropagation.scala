package expertrank

import org.apache.spark.SparkConf
import org.apache.spark.graphx._
import org.apache.spark.graphx.lib.LabelPropagation
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.storage.StorageLevel
import org.apache.hadoop.fs.Path

/** Multi-graph LPA on the validated simple undirected triangle projections.
  * Static synchronous GraphX LPA; a fixed iteration budget is not convergence.
  */
object StackOverflowMultiLabelPropagation {
  private case class Config(n: Long, m: Long, cc: Long, maxCC: Long, isolates: Long, partitions: Int)
  private val configs = Map(
    "c2q" -> Config(1655353L, 10101644L, 29274L, 1624455L, 27718L, 256),
    "c2a" -> Config(1646338L, 10729258L, 14151L, 1624281L, 6577L, 256),
    "global" -> Config(2601977L, 28183518L, 23580L, 2572345L, 17813L, 512))
  def main(args: Array[String]): Unit = {
    val mode = args.headOption.getOrElse("test")
    require(mode == "test" || configs.contains(mode), "Mode attendu : test, c2q, c2a ou global")
    val partitions = if (args.length > 1) args(1).toInt else configs.get(mode).map(_.partitions).getOrElse(4)
    val iterations = if (args.length > 2) args(2).toInt else 5
    require(partitions > 0 && iterations > 0, "Parametres invalides")
    val conf = new SparkConf()
      .set("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
      .set("spark.kryoserializer.buffer.max", "256m")
    GraphXUtils.registerKryoClasses(conf)
    val spark = SparkSession.builder().config(conf)
      .appName(s"ExpertRank - Label Propagation $mode iter$iterations").getOrCreate()
    val sc = spark.sparkContext
    sc.setLogLevel("WARN")
    import spark.implicits._
    val level = StorageLevel.MEMORY_AND_DISK_SER
    val start = System.nanoTime()
    val base = "file:///opt/expertrank/data/results/stackoverflow"
    val triangles = base + s"/triangle_counting_$mode"
    val ccPath = base + s"/connected_components_$mode/memberships"
    val output = base + s"/label_propagation_${mode}_iter$iterations"
    def exists(p: String): Boolean = {
      val path = new Path(p)
      path.getFileSystem(sc.hadoopConfiguration).exists(path)
    }
    def csv(df: DataFrame, name: String): Unit =
      df.coalesce(1).write.mode("errorifexists").option("header", "true").csv(output + "/" + name)
    try {
      spark.conf.set("spark.sql.shuffle.partitions", partitions.toString)
      spark.conf.set("spark.sql.files.maxPartitionBytes", "33554432")
      if (mode == "test") {
        // Two disjoint edges, two isolates. No ties. Static synchronous LPA
        // swaps labels on each edge on odd steps and returns on even steps.
        val vertices = sc.parallelize((1L to 6L).map(id => (id, 0)), 2)
        val edges = sc.parallelize(Seq(Edge(1L, 2L, 1), Edge(3L, 4L, 1)), 2)
        val graph = Graph(vertices, edges, 0, level, level)
          .partitionBy(PartitionStrategy.EdgePartition2D, partitions)
        val labels = LabelPropagation.run(graph, iterations).vertices.collect().toMap
        val expected = if (iterations % 2 == 1)
          Map(1L -> 2L, 2L -> 1L, 3L -> 4L, 4L -> 3L, 5L -> 5L, 6L -> 6L)
        else Map(1L -> 1L, 2L -> 2L, 3L -> 3L, 4L -> 4L, 5L -> 5L, 6L -> 6L)
        require(labels == expected, s"Resultat test incorrect : $labels")
        println("===== TEST LABEL PROPAGATION REUSSI =====")
        labels.toSeq.sortBy(_._1).foreach { case (id, label) => println(s"$id : $label") }
        println("Test : oscillation synchrone attendue ; sommets isoles conserves")
      } else {
        require(!exists(output), s"Dossier existant : $output ; aucun ecrasement autorise")
        Seq(triangles + "/canonical_edges", triangles + "/triangle_profiles",
          triangles + "/summary", ccPath).foreach { p =>
          require(exists(p + "/_SUCCESS"), s"Source validee indisponible : $p")
        }
        require(exists(triangles + "/_VALIDATED") &&
          exists(base + s"/connected_components_$mode/_VALIDATED"), "Sources sans marqueur de validation")
        val cfg = configs(mode)
        val nExpected = cfg.n
        val mExpected = cfg.m
        val projected = spark.read.parquet(triangles + "/canonical_edges").select("src", "dst")
        val edgeStats = projected.agg(count(lit(1)), sum(when(col("src").isNull ||
          col("dst").isNull || col("src") >= col("dst"), 1L).otherwise(0L))).first()
        require(edgeStats.getLong(0) == mExpected && edgeStats.getLong(1) == 0L,
          "Projection canonique inattendue")
        val profiles = spark.read.parquet(triangles + "/triangle_profiles").select("user_id", "degree")
        val sourceStats = profiles.agg(count(lit(1)), countDistinct("user_id"), sum("degree"),
          sum(when(col("degree") === 0L, 1L).otherwise(0L)),
          sum(when(col("degree").isNull || col("degree") < 0L, 1L).otherwise(0L))).first()
        require(sourceStats.getLong(0) == nExpected && sourceStats.getLong(1) == nExpected &&
          sourceStats.getLong(2) == 2L * mExpected && sourceStats.getLong(3) == cfg.isolates &&
          sourceStats.getLong(4) == 0L, "Profils de degres incoherents")
        val vertices = profiles.select("user_id").rdd.map(r => (r.getLong(0), 0))
        val edges = projected.rdd.map(r => Edge(r.getLong(0), r.getLong(1), 1))
        sc.setCheckpointDir(output + "/pregel_checkpoints")
        val graph = Graph(vertices, edges, 0, level, level)
          .partitionBy(PartitionStrategy.EdgePartition2D, partitions).persist(level)
        val n = graph.vertices.count()
        val m = graph.edges.count()
        require(n == nExpected && m == mExpected, "Comptages GraphX incorrects")
        println(s"===== REPRISE GRAPHE CANONIQUE : $n sommets, $m aretes =====")
        println(s"===== LABEL PROPAGATION GRAPHX : $iterations ITERATIONS =====")
        val t = System.nanoTime()
        val result = LabelPropagation.run(graph, iterations)
        result.vertices.toDF("user_id", "community_id")
          .write.mode("errorifexists").parquet(output + "/memberships")
        val calcSeconds = (System.nanoTime() - t) / 1e9
        println("Affectations LPA sauvegardees ; verification des invariants")
        sc.getPersistentRDDs.values.foreach(_.unpersist(blocking = true))
        val memberships = spark.read.parquet(output + "/memberships")
        val cc = spark.read.parquet(ccPath).select("user_id", "component_id")
        val labels = cc.select(col("user_id").as("community_id"), col("component_id").as("label_cc"))
        val checked = memberships.join(profiles, Seq("user_id"), "full_outer")
          .join(cc, Seq("user_id"), "left").join(labels, Seq("community_id"), "left")
        val invalidCondition = col("user_id").isNull || col("community_id").isNull ||
          col("degree").isNull || col("component_id").isNull || col("label_cc").isNull ||
          col("component_id") =!= col("label_cc") ||
          (col("degree") === 0L && col("user_id") =!= col("community_id"))
        val checks = checked.agg(count(lit(1)), countDistinct("user_id"),
          sum(when(invalidCondition, 1L).otherwise(0L))).first()
        require(checks.getLong(0) == n && checks.getLong(1) == n && checks.getLong(2) == 0L,
          "Couverture, labels, coherence CC ou sommets isoles invalides")
        val sizes = memberships.join(profiles, Seq("user_id"))
          .groupBy("community_id").agg(count(lit(1)).as("taille"), sum("degree").as("volume_degres"))
        sizes.write.mode("errorifexists").parquet(output + "/community_sizes")
        val savedSizes = spark.read.parquet(output + "/community_sizes")
        val sizeStats = savedSizes.agg(count(lit(1)), sum("taille"), max("taille"),
          sum(when(col("taille") === 1L, 1L).otherwise(0L)), sum("volume_degres"),
          sum(pow(col("volume_degres").cast("double") / (2.0 * m.toDouble), 2.0))).first()
        val communities = sizeStats.getLong(0)
        val maxSize = sizeStats.getLong(2)
        require(sizeStats.getLong(1) == n && sizeStats.getLong(4) == 2L * m &&
          communities >= cfg.cc && maxSize <= cfg.maxCC && sizeStats.getLong(3) >= cfg.isolates, "Tailles ou volumes de communautes invalides")
        // Each canonical edge is counted exactly once. Modularity for the
        // undirected, unweighted projection: Q = m_in/m - sum_c (D_c/(2m))^2.
        val srcLabels = memberships.select(col("user_id").as("src"), col("community_id").as("src_label"))
        val dstLabels = memberships.select(col("user_id").as("dst"), col("community_id").as("dst_label"))
        val edgeLabels = projected.join(srcLabels, Seq("src"), "left")
          .join(dstLabels, Seq("dst"), "left")
        val edgeChecks = edgeLabels.agg(count(lit(1)),
          sum(when(col("src_label").isNull || col("dst_label").isNull, 1L).otherwise(0L)),
          sum(when(col("src_label") === col("dst_label"), 1L).otherwise(0L))).first()
        val internal = edgeChecks.getLong(2)
        require(edgeChecks.getLong(0) == m && edgeChecks.getLong(1) == 0L && internal >= 0L && internal <= m,
          "Comptage des aretes intra/inter communautes invalide")
        val internalFraction = internal.toDouble / m.toDouble
        val modularity = internalFraction - sizeStats.getDouble(5)
        require(!modularity.isNaN && modularity >= -1.00000001 && modularity <= 1.00000001,
          "Modularite invalide")
        val top = savedSizes.orderBy(col("taille").desc, col("community_id").asc).limit(100)
        println("===== TOP 10 COMMUNAUTES LPA =====")
        top.show(10, false)
        csv(top, "top100_communities")
        csv(savedSizes.groupBy("taille").agg(count(lit(1)).as("nb_communautes"))
          .orderBy("taille"), "size_distribution")
        val totalSeconds = (System.nanoTime() - start) / 1e9
        val summary = Seq((mode, n, m, iterations, partitions, communities, maxSize,
          100.0 * maxSize.toDouble / n.toDouble, sizeStats.getLong(3), internal, m - internal,
          internalFraction, modularity, checks.getLong(2), true, calcSeconds, totalSeconds))
          .toDF("type_graphe", "nb_utilisateurs", "nb_aretes_non_orientees", "nb_iterations_demandees", "nb_partitions_demandees",
            "nb_communautes", "taille_max", "part_plus_grande_pct", "nb_communautes_singletons",
            "nb_aretes_intra", "nb_aretes_inter", "fraction_aretes_intra", "modularite",
            "nb_profils_invalides", "invariants_valides", "duree_lpa_export_s", "duree_totale_avant_bilan_s")
        csv(summary, "summary")
        println(s"===== BILAN LABEL PROPAGATION $mode =====")
        summary.show(false)
        println(s"Resultats : $output")
        Seq("memberships", "community_sizes", "top100_communities", "size_distribution", "summary")
          .foreach(name => require(exists(output + "/" + name + "/_SUCCESS"), s"Export incomplet : $name"))
        val marker = new Path(output + "/_VALIDATED")
        marker.getFileSystem(sc.hadoopConfiguration).create(marker, false).close()
        println(s"===== LABEL PROPAGATION VALIDE : $mode =====")
      }
    } finally {
      spark.stop()
    }
  }
}
