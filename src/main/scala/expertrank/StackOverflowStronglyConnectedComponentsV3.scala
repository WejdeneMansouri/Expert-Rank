package expertrank

import org.apache.spark.SparkConf
import org.apache.spark.graphx._
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.storage.StorageLevel
import org.apache.hadoop.fs.Path

object StackOverflowStronglyConnectedComponentsV3 {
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
    val run = args.lift(1).getOrElse("run01")
    require(maxIter > 0 && run.matches("[A-Za-z0-9_-]+"), "Arguments invalides")
    val conf = new SparkConf()
      .set("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
      .set("spark.kryoserializer.buffer.max", "256m")
    GraphXUtils.registerKryoClasses(conf)
    val spark = SparkSession.builder().config(conf)
      .appName(s"ExpertRank - SCC V3 A2Q $run").getOrCreate()
    val sc = spark.sparkContext
    sc.setLogLevel("WARN")
    import spark.implicits._
    val debut = System.nanoTime()
    val base = "file:///opt/expertrank/data/results/stackoverflow"
    val old = base + "/strongly_connected_components_a2q_v2_iter100_trim4"
    val sortie = base + s"/strongly_connected_components_a2q_v3_$run"
    val source = "file:///opt/expertrank/data/raw/stackoverflow_edges_a2q"
    val partitions = 256
    val n = 2464606
    val m = 16266395
    val level = StorageLevel.MEMORY_AND_DISK_SER
    try {
      spark.conf.set("spark.sql.shuffle.partitions", partitions.toString)
      spark.conf.set("spark.sql.files.maxPartitionBytes", "16777216")
      spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
      spark.conf.set("spark.sql.adaptive.autoBroadcastJoinThreshold", "-1")
      def exists(p: String): Boolean = {
        val path = new Path(p)
        path.getFileSystem(sc.hadoopConfiguration).exists(path)
      }
      require(!exists(sortie), "Dossier V3 existant : utiliser un autre identifiant de run")
      require(exists(old + "/trim/round_04/_SUCCESS") && exists(old + "/trimmed_memberships/_SUCCESS"),
        "Fichiers de reprise incomplets")
      sc.setCheckpointDir(sortie + "/pregel_checkpoints")
      val t = System.nanoTime()
      val donnees = spark.read.parquet(source).select("src", "dst")
      val allVertices = spark.read.parquet(base + "/connected_components_a2q/memberships").select("user_id")
      val core = spark.read.parquet(old + "/trim/round_04").select("src", "dst")
      val removed = spark.read.parquet(old + "/trimmed_memberships").select("user_id", "component_id")
      val coreVertices = core.select(col("src").as("user_id"))
        .union(core.select(col("dst").as("user_id"))).distinct()
      val nbUsers = allVertices.count()
      val nbAretes = donnees.count()
      val coreN = coreVertices.count()
      val coreM = core.count()
      val singletonN = removed.count()
      require(nbUsers == n && nbAretes == m && coreN == 412601L && coreM == 7043202L && singletonN == 2052005L,
        "Comptages de reprise inattendus")
      require(removed.filter(col("user_id") =!= col("component_id") || col("user_id").isNull || col("component_id").isNull).count() == 0L,
        "Singletons invalides")
      require(removed.select("user_id").intersect(coreVertices).count() == 0L,
        "Chevauchement core / singletons")
      require(removed.select("user_id").union(coreVertices).exceptAll(allVertices).count() == 0L &&
        allVertices.exceptAll(removed.select("user_id").union(coreVertices)).count() == 0L,
        "Couverture des sommets incorrecte")
      // Recover the reduction metadata from the completed V2 run.
      require(exists(old + "/trim_history/_SUCCESS"), "Historique Trim V2 incomplet")
      val trimHistory = spark.read.option("header", "true").csv(old + "/trim_history")
        .select(col("round").cast("int").as("trim_round"),
          col("edges_before").cast("long").as("edges_before"),
          col("edges_after").cast("long").as("edges_after"))
        .orderBy(col("trim_round").asc).collect()
      val trimLimit = 4 // V2 source directory: iter100_trim4
      require(trimHistory.length == trimLimit &&
        trimHistory.zipWithIndex.forall { case (r, i) =>
          (0 until 3).forall(j => !r.isNullAt(j)) && r.getInt(0) == i + 1 &&
            r.getLong(2) <= r.getLong(1) &&
            (i == 0 || r.getLong(1) == trimHistory(i - 1).getLong(2))
        }, "Historique Trim V2 incoherent")
      val lastTrim = trimHistory.last
      require(lastTrim.getLong(2) == coreM, "Historique Trim et graphe reduit incoherents")
      val trimStable = lastTrim.getLong(1) == lastTrim.getLong(2)
      println(s"===== REPRISE V2 : $coreN sommets, $coreM aretes, $singletonN singletons =====")
      val pivot = core.groupBy("src").count().orderBy(col("count").desc, col("src").asc).first().getLong(0)
      println(s"===== PROPAGATION GRAPHX AVANT / ARRIERE : PIVOT $pivot =====")
      val edges = core.repartition(partitions, col("src"), col("dst"))
        .rdd.map(r => Edge(r.getLong(0), r.getLong(1), 1))
      val g = Graph.fromEdges(edges, 0, edgeStorageLevel = level, vertexStorageLevel = level)
        .mapVertices((id, _) => if (id == pivot) 3 else 0)
      g.cache()
      g.checkpoint()
      require(g.vertices.count() == coreN && g.edges.count() == coreM, "Graphe pivot incoherent")
      // 1 = reachable from pivot, 2 = can reach pivot, 3 = both.
      // Each bit is monotone; messages are sent only if a new bit is learned.
      // No finite arbitrary cap: Pregel stops when no messages remain.
      val reached = g.pregel(0, Int.MaxValue, EdgeDirection.Either)(
        (_, state, msg) => state | msg,
        triplet => {
          val forward = (triplet.srcAttr & 1) != 0 && (triplet.dstAttr & 1) == 0
          val backward = (triplet.dstAttr & 2) != 0 && (triplet.srcAttr & 2) == 0
          (if (forward) Iterator((triplet.dstId, 1)) else Iterator.empty) ++
            (if (backward) Iterator((triplet.srcId, 2)) else Iterator.empty)
        },
        (a, b) => a | b)
      val statePath = sortie + "/pivot_states"
      reached.vertices.toDF("user_id", "state").write.mode("errorifexists").parquet(statePath)
      sc.getPersistentRDDs.values.foreach(_.unpersist(blocking = true))
      val states = spark.read.parquet(statePath)
      require(states.count() == coreN && states.select("user_id").distinct().count() == coreN,
        "Propagation : couverture incorrecte")
      val pivotGroup = states.filter(col("state") === 3).select("user_id")
      val pivotStats = pivotGroup.agg(count(lit(1)), min("user_id")).first()
      val pivotN = pivotStats.getLong(0)
      val pivotMin = pivotStats.getLong(1)
      require(pivotN > 0L && pivotGroup.filter(col("user_id") === pivot).count() == 1L,
        "Pivot absent de sa SCC")
      pivotGroup.withColumn("component_id", lit(pivotMin)).write.mode("errorifexists")
        .parquet(sortie + "/pivot_memberships")
      println(s"SCC exacte du pivot : $pivotN sommets ; label : $pivotMin")
      states.groupBy("state").count().orderBy("state").show(false)
      // The two reachability predicates are constant within every SCC.
      // Cross-class edges cannot be part of an SCC, and class 3 is one exact SCC.
      val residualVertices = states.filter(col("state") =!= 3).select("user_id")
      val residualPath = sortie + "/residual_edges"
      core.join(states.select(col("user_id").as("src"), col("state").as("s")), Seq("src"))
        .join(states.select(col("user_id").as("dst"), col("state").as("d")), Seq("dst"))
        .filter(col("s") === col("d") && col("s") =!= 3)
        .select("src", "dst").write.mode("errorifexists").parquet(residualPath)
      val residual = spark.read.parquet(residualPath)
      val residualM = residual.count()
      val incident = residual.select(col("src").as("user_id"))
        .union(residual.select(col("dst").as("user_id"))).distinct()
      val incidentN = incident.count()
      val isolates = residualVertices.join(incident, Seq("user_id"), "left_anti")
        .withColumn("component_id", col("user_id"))
      isolates.write.mode("errorifexists").parquet(sortie + "/residual_singletons")
      val residualN = coreN - pivotN
      require(spark.read.parquet(sortie + "/residual_singletons").count() + incidentN == residualN,
        "Graphe residuel : couverture incorrecte")
      Seq((pivot, pivotN, pivotMin, residualN, incidentN, residualM))
        .toDF("pivot", "pivot_scc_vertices", "pivot_component_id", "residual_vertices", "residual_incident_vertices", "residual_edges")
        .coalesce(1).write.mode("errorifexists").option("header", "true").csv(sortie + "/pivot_summary")
      println(s"===== SCC GRAPHX RESIDUEL : $incidentN sommets, $residualM aretes =====")
      val residualMembers = sortie + "/residual_memberships"
      if (residualM > 0L) {
        val re = residual.repartition(partitions, col("src"), col("dst")).rdd
          .map(r => Edge(r.getLong(0), r.getLong(1), 1))
        val rg = Graph.fromEdges(re, 0, edgeStorageLevel = level, vertexStorageLevel = level)
        rg.cache()
        rg.checkpoint()
        require(rg.edges.count() == residualM && rg.vertices.count() == incidentN, "GraphX residuel incoherent")
        val scc = rg.stronglyConnectedComponents(maxIter)
        scc.vertices.toDF("user_id", "component_id").write.mode("errorifexists").parquet(residualMembers)
        sc.getPersistentRDDs.values.foreach(_.unpersist(blocking = true))
      } else {
        Seq.empty[(Long, Long)].toDF("user_id", "component_id").write.mode("errorifexists").parquet(residualMembers)
      }
      spark.read.parquet(residualMembers)
        .unionByName(spark.read.parquet(sortie + "/residual_singletons"))
        .unionByName(spark.read.parquet(sortie + "/pivot_memberships"))
        .unionByName(removed).write.mode("errorifexists").parquet(sortie + "/memberships")
      val dureeScc = (System.nanoTime() - t) / 1e9
      println(s"Affectations completes sauvegardees (provisoires) ; duree : $dureeScc s")
      val membres = spark.read.parquet(sortie + "/memberships")
      require(membres.select("user_id").exceptAll(allVertices).count() == 0L &&
        allVertices.exceptAll(membres.select("user_id")).count() == 0L, "Identifiants finaux incoherents")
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
      Seq((coreN, coreM, singletonN, lastTrim.getInt(0), trimStable, trimLimit))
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
      println("===== BILAN STRONGLY CONNECTED COMPONENTS A2Q V3 =====")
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
