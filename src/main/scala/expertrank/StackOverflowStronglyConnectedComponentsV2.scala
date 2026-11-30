package expertrank

import org.apache.spark.SparkConf
import org.apache.spark.graphx._
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.storage.StorageLevel
import org.apache.hadoop.fs.Path

object StackOverflowStronglyConnectedComponentsV2 {
  // Independent exact check (iterative Kosaraju). Primitive arrays only;
  // Spark streams partitions to the driver, rather than collecting Row objects.
  // This is validation, not a replacement for the distributed GraphX result.
  private def verifier(membres: DataFrame, aretes: DataFrame,
                       n: Int, m: Int): (Long, Long, Long) = {
    val ids = new Array[Long](n)
    val labels = new Array[Long](n)
    val it = membres.select("user_id", "component_id")
      .orderBy(col("user_id").asc).toLocalIterator()
    var i = 0
    while (it.hasNext) {
      val r = it.next()
      require(i < n, "Trop de sommets")
      ids(i) = r.getLong(0)
      labels(i) = r.getLong(1)
      require(i == 0 || ids(i) > ids(i - 1), "Identifiants non uniques")
      i += 1
    }
    require(i == n, "Sommets manquants")
    val head = Array.fill(n)(-1)
    val revHead = Array.fill(n)(-1)
    val to = new Array[Int](m)
    val next = new Array[Int](m)
    val revTo = new Array[Int](m)
    val revNext = new Array[Int](m)
    val ei = aretes.select("src", "dst").toLocalIterator()
    var e = 0
    while (ei.hasNext) {
      val r = ei.next()
      val u = java.util.Arrays.binarySearch(ids, r.getLong(0))
      val v = java.util.Arrays.binarySearch(ids, r.getLong(1))
      require(u >= 0 && v >= 0 && e < m, "Arete ou sommet incoherent")
      to(e) = v; next(e) = head(u); head(u) = e
      revTo(e) = u; revNext(e) = revHead(v); revHead(v) = e
      e += 1
      if (e % 4000000 == 0) println(s"Verification : $e / $m aretes chargees")
    }
    require(e == m, "Aretes manquantes")
    println(s"Verification : $e aretes chargees, parcours exact")
    val seen = new Array[Boolean](n)
    val stack = new Array[Int](n)
    val cursor = new Array[Int](n)
    val order = new Array[Int](n)
    var finished = 0
    var root = 0
    // DFS forward: order by finishing time (no JVM recursion).
    while (root < n) {
      if (!seen(root)) {
        var sp = 0
        stack(0) = root; cursor(0) = head(root); seen(root) = true
        while (sp >= 0) {
          val edge = cursor(sp)
          if (edge == -1) {
            order(finished) = stack(sp); finished += 1; sp -= 1
          } else {
            cursor(sp) = next(edge)
            val v = to(edge)
            if (!seen(v)) {
              seen(v) = true; sp += 1
              stack(sp) = v; cursor(sp) = head(v)
            }
          }
        }
      }
      root += 1
    }
    require(finished == n, "Parcours direct incomplet")
    java.util.Arrays.fill(seen, false)
    var exactCount = 0L
    var exactMax = 0L
    var badComponents = 0L
    var k = n - 1
    // Reverse DFS in descending finish order gives exact SCCs.
    while (k >= 0) {
      val start = order(k)
      if (!seen(start)) {
        exactCount += 1
        var sp = 0
        stack(0) = start; seen(start) = true
        var minimum = ids(start)
        val label = labels(start)
        var conflict = false
        var size = 0L
        while (sp >= 0) {
          val u = stack(sp); sp -= 1
          size += 1
          minimum = math.min(minimum, ids(u))
          if (labels(u) != label) conflict = true
          var edge = revHead(u)
          while (edge != -1) {
            val v = revTo(edge)
            if (!seen(v)) {
              seen(v) = true; sp += 1; stack(sp) = v
            }
            edge = revNext(edge)
          }
        }
        exactMax = math.max(exactMax, size)
        if (conflict || label != minimum) badComponents += 1
      }
      k -= 1
    }
    (exactCount, exactMax, badComponents)
  }

  def main(args: Array[String]): Unit = {
    val maxIter = args.headOption.map(_.toInt).getOrElse(100)
    val trimMax = args.lift(1).map(_.toInt).getOrElse(4)
    require(trimMax >= 1 && trimMax <= 30, "trimMax hors limites")
    require(maxIter > 0, "maxIter doit etre positif")
    val conf = new SparkConf()
      .set("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
      .set("spark.kryoserializer.buffer.max", "256m")
      .set("spark.graphx.pregel.checkpointInterval", "5")
    GraphXUtils.registerKryoClasses(conf)
    val spark = SparkSession.builder().config(conf)
      .appName(s"ExpertRank - SCC V2 A2Q iter=$maxIter trim=$trimMax")
      .getOrCreate()
    val sc = spark.sparkContext
    sc.setLogLevel("WARN")
    import spark.implicits._
    val debut = System.nanoTime()
    val base = "file:///opt/expertrank/data/results/stackoverflow"
    val source = "file:///opt/expertrank/data/raw/stackoverflow_edges_a2q"
    val sortie = base + s"/strongly_connected_components_a2q_v2_iter${maxIter}_trim$trimMax"
    val partitions = 512
    val n = 2464606
    val m = 16266395
    try {
      spark.conf.set("spark.sql.shuffle.partitions", partitions.toString)
      spark.conf.set("spark.sql.files.maxPartitionBytes", "16777216")
      spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
      spark.conf.set("spark.sql.adaptive.autoBroadcastJoinThreshold", "-1")
      val path = new Path(sortie)
      require(!path.getFileSystem(sc.hadoopConfiguration).exists(path),
        "Dossier existant : aucun ecrasement autorise")
      sc.setCheckpointDir(sortie + "/pregel_checkpoints")
      val donnees = spark.read.parquet(source).select("src", "dst")
      val allVertices = spark.read.parquet(base + "/connected_components_a2q/memberships")
        .select(col("user_id").cast("long").as("user_id"))
      val nbUsers = allVertices.count()
      val nbAretes = donnees.count()
      require(nbAretes == m.toLong && nbUsers == n.toLong, "Graphe inattendu")
      println(s"Utilisateurs : $nbUsers ; aretes : $nbAretes")
      // Self loops do not change SCC membership. All original vertices remain in allVertices.
      // A vertex with no incoming or no outgoing non-loop edge cannot be in a nontrivial SCC.
      // Repeating this operation is exact even if stopped before reaching a fixed point.
      val t = System.nanoTime()
      var core = donnees.filter(col("src") =!= col("dst"))
      var remaining = core.count()
      val trimHistory = scala.collection.mutable.ArrayBuffer.empty[(Int, Long, Long)]
      var round = 1
      var stable = false
      println("===== REDUCTION EXACTE DU GRAPHE SCC =====")
      while (round <= trimMax && !stable && remaining > 0L) {
        val cached = core.persist(StorageLevel.DISK_ONLY)
        val eligible = cached.select(col("src").as("id"), lit(1).as("out"), lit(0).as("in"))
          .unionByName(cached.select(col("dst").as("id"), lit(0).as("out"), lit(1).as("in")))
          .groupBy("id").agg(max("out").as("has_out"), max("in").as("has_in"))
          .filter(col("has_out") === 1 && col("has_in") === 1).select("id")
          .persist(StorageLevel.DISK_ONLY)
        val nextPath = sortie + f"/trim/round_$round%02d"
        val next = cached.join(eligible.withColumnRenamed("id", "src"), Seq("src"), "left_semi")
          .join(eligible.withColumnRenamed("id", "dst"), Seq("dst"), "left_semi")
          .select("src", "dst")
        next.write.mode("errorifexists").parquet(nextPath)
        eligible.unpersist(blocking = true)
        cached.unpersist(blocking = true)
        core = spark.read.parquet(nextPath).select("src", "dst")
        val after = core.count()
        require(after <= remaining, "Reduction incoherente")
        trimHistory += ((round, remaining, after))
        println(s"Trim $round : $remaining -> $after aretes")
        stable = after == remaining
        remaining = after
        round += 1
      }
      trimHistory.toSeq.toDF("round", "edges_before", "edges_after")
        .coalesce(1).write.mode("errorifexists").option("header", "true").csv(sortie + "/trim_history")
      val coreVertices = core.select(col("src").as("user_id"))
        .union(core.select(col("dst").as("user_id"))).distinct()
      val coreN = coreVertices.count()
      val removed = allVertices.join(coreVertices, Seq("user_id"), "left_anti")
        .select(col("user_id"), col("user_id").as("component_id"))
      val singletonPath = sortie + "/trimmed_memberships"
      removed.write.mode("errorifexists").parquet(singletonPath)
      val singletonN = spark.read.parquet(singletonPath).count()
      require(singletonN + coreN == nbUsers, "Reduction : sommets incoherents")
      println(s"Graphe restant : $coreN sommets, $remaining aretes")
      println(s"SCC singletons certaines : $singletonN")
      println(s"===== CALCUL SCC GRAPHX V2 (MAX ITER = $maxIter) =====")
      // Balanced edge hashing avoids concentrating all arcs of a hub in one partition.
      // DISK_ONLY is a conservative target for GraphX graph caches.
      val corePath = sortie + "/core_memberships"
      if (remaining > 0L) {
        val edges = core.repartition(partitions, col("src"), col("dst"))
          .rdd.map(r => Edge(r.getLong(0), r.getLong(1), 1))
        val g = Graph.fromEdges(edges, 0,
          edgeStorageLevel = StorageLevel.DISK_ONLY,
          vertexStorageLevel = StorageLevel.DISK_ONLY)
        require(g.edges.count() == remaining && g.vertices.count() == coreN,
          "Graphe reduit GraphX incoherent")
        val scc = g.stronglyConnectedComponents(maxIter)
        scc.vertices.toDF("user_id", "component_id").write.mode("errorifexists").parquet(corePath)
        scc.unpersist(blocking = true)
        g.unpersist(blocking = true)
        sc.getPersistentRDDs.values.foreach(_.unpersist(blocking = true))
      } else {
        Seq.empty[(Long, Long)].toDF("user_id", "component_id")
          .write.mode("errorifexists").parquet(corePath)
      }
      spark.read.parquet(corePath).unionByName(spark.read.parquet(singletonPath))
        .write.mode("errorifexists").parquet(sortie + "/memberships")
      val dureeScc = (System.nanoTime() - t) / 1e9
      println(s"Affectations completes sauvegardees (provisoires) ; duree : $dureeScc s")
      val membres = spark.read.parquet(sortie + "/memberships")
      val controle = membres.agg(count(lit(1)), countDistinct("user_id"), count("component_id")).first()
      require((0 to 2).forall(j => controle.getLong(j) == nbUsers), "Affectations incompletes")
      val tailles = membres.groupBy("component_id")
        .agg(count(lit(1)).as("taille"), min("user_id").as("id_min"))
        .persist(StorageLevel.MEMORY_AND_DISK)
      val labelsMin = tailles.filter(col("component_id") =!= col("id_min")).count() == 0L
      val stats = tailles.agg(count(lit(1)), sum("taille"), max("taille"),
        sum(when(col("taille") === 1L, 1L).otherwise(0L))).first()
      val nbSCC = stats.getLong(0)
      val total = stats.getLong(1)
      val tailleMax = stats.getLong(2)
      val singletons = stats.getLong(3)
      require(total == nbUsers, "Somme des tailles incorrecte")
      val top = tailles.select("component_id", "taille")
        .orderBy(col("taille").desc, col("component_id").asc).limit(100)
      println("===== TOP 10 SCC GRAPHX (AVANT VALIDATION) =====")
      top.show(10, false)
      tailles.select("component_id", "taille").write.mode("errorifexists")
        .parquet(sortie + "/component_sizes")
      top.coalesce(1).write.mode("errorifexists").option("header", "true")
        .csv(sortie + "/top100_components")
      tailles.groupBy("taille").agg(count(lit(1)).as("nb_composantes"))
        .coalesce(1).sortWithinPartitions("taille").write.mode("errorifexists")
        .option("header", "true").csv(sortie + "/size_distribution")
      tailles.unpersist(blocking = true)
      Seq((coreN, remaining, singletonN, round - 1, stable, trimMax))
        .toDF("core_vertices", "core_edges", "trimmed_singletons", "trim_rounds", "trim_stable", "trim_limit")
        .coalesce(1).write.mode("errorifexists").option("header", "true").csv(sortie + "/reduction_summary")
      val cc = spark.read.option("header", "true").csv(base + "/connected_components_a2q/summary").first()
      val nbCC = cc.getAs[String]("nb_composantes").toLong
      val maxCC = cc.getAs[String]("taille_max").toLong
      val singlesCC = cc.getAs[String]("nb_composantes_singletons").toLong
      val cohCC = nbSCC >= nbCC && tailleMax <= maxCC && singletons >= singlesCC
      println("===== VALIDATION EXACTE INDEPENDANTE (KOSARAJU) =====")
      // Free leftover executor-side cached RDDs from this application only.
      // No files or checkpoints are deleted by this instruction.
      sc.getPersistentRDDs.values.foreach(_.unpersist(blocking = true))
      val tv = System.nanoTime()
      val (exactCount, exactMax, invalid) = verifier(membres, donnees, n, m)
      val dureeValidation = (System.nanoTime() - tv) / 1e9
      val valide = labelsMin && cohCC && invalid == 0L && nbSCC == exactCount && tailleMax == exactMax
      val part = 100.0 * tailleMax / nbUsers
      val dureeTotale = (System.nanoTime() - debut) / 1e9
      val bilan = Seq((nbUsers, nbAretes, nbSCC, tailleMax, part, nbUsers - tailleMax,
        singletons, partitions, maxIter, nbCC, maxCC, cohCC, labelsMin, exactCount,
        exactMax, invalid, valide, dureeScc, dureeValidation, dureeTotale))
        .toDF("nb_utilisateurs", "nb_aretes", "nb_composantes", "taille_max",
          "part_plus_grande_pct", "nb_hors_plus_grande", "nb_composantes_singletons",
          "nb_partitions_demandees", "max_iter", "nb_cc", "taille_max_cc",
          "coherence_cc", "labels_minimaux", "nb_scc_verification_exacte",
          "taille_max_verification_exacte", "nb_composantes_exactes_en_desaccord",
          "validation_exacte", "duree_scc_export_s", "duree_validation_s", "duree_totale_s")
      bilan.coalesce(1).write.mode("errorifexists").option("header", "true").csv(sortie + "/summary")
      println("===== BILAN STRONGLY CONNECTED COMPONENTS A2Q V2 =====")
      bilan.show(false)
      println(s"Resultats : $sortie")
      if (valide) println("===== SCC REUSSIES ET VALIDEES EXACTEMENT =====")
      else {
        println("===== SCC NON VALIDEES : AFFECTATIONS PROVISOIRES CONSERVEES =====")
        throw new IllegalStateException("Desaccord avec la verification exacte. Examiner avant nouvelle execution.")
      }
    } finally spark.stop()
  }
}
