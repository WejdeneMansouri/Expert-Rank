package expertrank

import org.apache.spark.SparkConf
import org.apache.spark.graphx._
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.storage.StorageLevel
import org.apache.hadoop.fs.Path

object StackOverflowStronglyConnectedComponents {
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
    require(maxIter > 0, "maxIter doit etre positif")
    val conf = new SparkConf()
      .set("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
      .set("spark.kryoserializer.buffer.max", "256m")
      .set("spark.graphx.pregel.checkpointInterval", "10")
    GraphXUtils.registerKryoClasses(conf)
    val spark = SparkSession.builder().config(conf)
      .appName(s"ExpertRank - Strongly Connected Components A2Q iter=$maxIter")
      .getOrCreate()
    val sc = spark.sparkContext
    sc.setLogLevel("WARN")
    import spark.implicits._
    val debut = System.nanoTime()
    val base = "file:///opt/expertrank/data/results/stackoverflow"
    val source = "file:///opt/expertrank/data/raw/stackoverflow_edges_a2q"
    val sortie = base + s"/strongly_connected_components_a2q_iter$maxIter"
    val partitions = 256
    val n = 2464606
    val m = 16266395
    try {
      spark.conf.set("spark.sql.shuffle.partitions", partitions.toString)
      spark.conf.set("spark.sql.files.maxPartitionBytes", "33554432")
      val path = new Path(sortie)
      require(!path.getFileSystem(sc.hadoopConfiguration).exists(path),
        "Dossier existant : aucun ecrasement autorise")
      sc.setCheckpointDir(base + s"/checkpoints/strongly_connected_components_a2q_iter$maxIter")
      val donnees = spark.read.parquet(source).select("src", "dst")
      println("===== CHARGEMENT GRAPHE ORIENTE A2Q =====")
      val edges = donnees.repartition(partitions, col("src"))
        .rdd.map(r => Edge(r.getLong(0), r.getLong(1), 1))
      val g = Graph.fromEdges(edges, 0,
        edgeStorageLevel = StorageLevel.MEMORY_AND_DISK_SER,
        vertexStorageLevel = StorageLevel.MEMORY_AND_DISK_SER)
      val nbAretes = g.edges.count()
      val nbUsers = g.vertices.count()
      require(nbAretes == m.toLong && nbUsers == n.toLong, "Graphe inattendu")
      println(s"Utilisateurs : $nbUsers ; aretes : $nbAretes ; partitions : ${g.edges.getNumPartitions}")
      println(s"===== CALCUL SCC GRAPHX (MAX ITER = $maxIter) =====")
      val t = System.nanoTime()
      val scc = g.stronglyConnectedComponents(maxIter)
      scc.vertices.toDF("user_id", "component_id").write.mode("errorifexists")
        .parquet(sortie + "/memberships")
      val dureeScc = (System.nanoTime() - t) / 1e9
      println(s"Affectations GraphX sauvegardees (provisoires) ; duree : $dureeScc s")
      scc.unpersist(blocking = true)
      g.unpersist(blocking = true)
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
      println("===== BILAN STRONGLY CONNECTED COMPONENTS A2Q =====")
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
