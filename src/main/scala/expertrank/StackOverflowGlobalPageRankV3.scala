package expertrank

import org.apache.spark.SparkConf
import org.apache.spark.graphx._
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.storage.StorageLevel
import org.apache.hadoop.fs.Path
import java.util.UUID

/** PageRank direct non pondere, avec sauvegarde durable a chaque iteration.
  * Usage : test|global partitions iterations_supplementaires run_id
  * 0 iterations supplementaires = jusqu'a convergence.
  * Initialisation GLOBAL : scores bruts recuperes du rdd-858, sans normalisation.
  * Test : scores bruts analytiques apres 3 iterations synchrones.
  * Les iterations V3 sont comptees a partir de cette initialisation.
  * Un seul processus par run_id. Ne jamais modifier les sources pendant une reprise.
  */
object StackOverflowGlobalPageRankV3 {
  private val Alpha = 0.15
  private val Beta = 0.85
  private val Level = StorageLevel.DISK_ONLY
  private val SnapshotName = "iter_([0-9]+)_[a-f0-9]+".r
  private def token(): String = UUID.randomUUID().toString.replace("-", "")
  private def finite(x: Double): Boolean = !x.isNaN && !x.isInfinity
  private case class Stats(deltaMax: Double, deltaMean: Double, rawSum: Double)

  def main(args: Array[String]): Unit = {
    require(args.length == 4, "Usage : test|global partitions iterations_supplementaires run_id")
    val mode = args(0)
    val partitions = args(1).toInt
    val extra = args(2).toInt
    val runId = args(3)
    require(Set("test", "global").contains(mode) && partitions > 0 && extra >= 0 &&
      runId.matches("[a-zA-Z0-9_-]+"), "Parametres invalides")
    val test = mode == "test"
    val n = if (test) 4L else 2601977L
    val m = if (test) 3L else 36233450L
    val tol = if (test) 1e-5 else 0.001
    val root = "file:///opt/expertrank/data/results/stackoverflow"
    val recoveredPath = s"$root/pagerank_global_recovered_rdd858"
    val seedLabel = if (test) "test_3_iterations" else "rdd858_brut"
    val run = s"$root/pagerank_global_v3_${if (test) "test" else "direct_0.001"}/$runId"
    val conf = new SparkConf().set("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
      .set("spark.kryoserializer.buffer.max", "256m")
    GraphXUtils.registerKryoClasses(conf)
    val spark = SparkSession.builder().config(conf)
      .appName(s"ExpertRank - PageRank GLOBAL V3 $mode $runId").getOrCreate()
    val sc = spark.sparkContext
    sc.setLogLevel("WARN")
    spark.conf.set("spark.sql.shuffle.partitions", partitions.toString)
    spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "false")
    spark.conf.set("spark.sql.files.maxPartitionBytes", "8388608")
    import spark.implicits._
    val fs = new Path(run).getFileSystem(sc.hadoopConfiguration)
    val snapshots = new Path(s"$run/snapshots")
    def exists(p: String): Boolean = fs.exists(new Path(p))
    def mark(p: String): Unit = { val out = fs.create(new Path(p), false); out.close() }
    def csv(df: DataFrame, p: String): Unit =
      df.coalesce(1).write.mode("errorifexists").option("header", "true").csv(p)
    def cleanExcept(keep: Set[Int]): Unit = sc.getPersistentRDDs.foreach { case (id, rdd) =>
      if (!keep.contains(id)) rdd.unpersist(blocking = true)
    }
    def badDouble(c: String) = col(c).isNull || isnan(col(c)) ||
      abs(col(c)) === lit(Double.PositiveInfinity)
    def validateSnapshot(p: String, iter: Int, unique: Boolean): Stats = {
      require(exists(s"$p/_SUCCESS"), s"Snapshot incomplet : $p")
      val df = spark.read.parquet(p)
      val bad = col("user_id").isNull || badDouble("score_brut") || badDouble("delta") ||
        col("score_brut") < Alpha - 1e-12 || col("delta") < 0.0 ||
        col("iteration").isNull || col("iteration") =!= iter
      val row = df.agg(count(lit(1)), sum(when(bad, 1L).otherwise(0L)),
        max("delta"), avg("delta"), sum("score_brut")).first()
      require(row.getLong(0) == n && row.getLong(1) == 0L, "Snapshot incomplet ou valeurs invalides")
      if (unique) require(df.select("user_id").distinct().count() == n, "IDs dupliques dans snapshot")
      val s = Stats(row.getDouble(2), row.getDouble(3), row.getDouble(4))
      require(finite(s.deltaMax) && finite(s.deltaMean) && finite(s.rawSum) && s.rawSum > 0.0,
        "Statistiques invalides")
      // Pour ce seed valide de masse <= N, la recurrence preserve cette borne.
      require(s.rawSum <= n.toDouble * (1.0 + 1e-8), "Masse PageRank brute incoherente")
      s
    }

    val start = System.nanoTime()
    try {
      fs.mkdirs(snapshots)
      val existingFinal = fs.listStatus(new Path(run)).filter(s => s.isDirectory &&
        s.getPath.getName.startsWith("final_") && fs.exists(new Path(s.getPath, "_VALIDATED")))
      require(existingFinal.isEmpty, s"Calcul deja valide : ${existingFinal.map(_.getPath).mkString(",")}")
      // Un seul groupe capturant dans SnapshotName : le numero d'iteration.
      // Ne jamais ignorer silencieusement un snapshot qui porte _VALIDATED.
      val marked = fs.listStatus(snapshots).filter(s => s.isDirectory &&
        fs.exists(new Path(s.getPath, "_VALIDATED")))
      val valid = marked.map { s =>
        require(fs.exists(new Path(s.getPath, "_SUCCESS")),
          s"Snapshot marque valide mais incomplet : ${s.getPath}")
        s.getPath.getName match {
          case SnapshotName(i) => (i.toInt, s.getPath.toString)
          case _ => throw new IllegalStateException(s"Nom de snapshot valide inattendu : ${s.getPath}")
        }
      }.sortBy(_._1)
      require(valid.map(_._1).distinct.length == valid.length, "Snapshots valides concurrents : verifier run_id")
      require(valid.zipWithIndex.forall { case ((i, _), index) => i == index + 1 },
        "Historique de snapshots non consecutif : verifier run_id")
      println(s"Snapshots valides detectes : ${valid.length}")
      var iteration = valid.lastOption.map(_._1).getOrElse(0)
      var last = valid.lastOption.map(_._2)
      var stats = last.map(p => validateSnapshot(p, iteration, unique = true))
      val initialIteration = iteration
      if (last.isDefined) println(s"===== REPRISE VALIDEE : ITERATION $iteration ; delta_max=${stats.get.deltaMax} =====")
      else println(s"===== INITIALISATION : $seedLabel ; pas de normalisation =====")

      val vertices: RDD[(VertexId, Int)] = if (test) {
        sc.parallelize(Seq((1L, 1), (2L, 2), (3L, 0), (4L, 0)), math.min(partitions, 4))
      } else {
        val path = s"$root/degree_profiles_global"
        require(exists(s"$path/_SUCCESS"), "Profils de degres GLOBAL absents")
        val df = spark.read.parquet(path).select(col("user_id").cast("long").as("user_id"),
          col("out_degree").cast("long").as("out_degree"))
        val bad = col("user_id").isNull || col("out_degree").isNull ||
          col("out_degree") < 0L || col("out_degree") > Int.MaxValue.toLong
        val r = df.agg(count(lit(1)), countDistinct("user_id"), sum("out_degree"),
          sum(when(bad, 1L).otherwise(0L))).first()
        require(r.getLong(0) == n && r.getLong(1) == n && r.getLong(2) == m && r.getLong(3) == 0L,
          "Profils de degres incoherents")
        df.rdd.map(r => (r.getLong(0), r.getLong(1).toInt))
      }
      val edges: RDD[Edge[Int]] = if (test) {
        sc.parallelize(Seq(Edge(1L, 2L, 1), Edge(2L, 2L, 1), Edge(2L, 3L, 1)), math.min(partitions, 3))
      } else {
        val path = "file:///opt/expertrank/data/raw/stackoverflow_edges_global"
        require(exists(s"$path/_SUCCESS"), "Source GLOBAL incomplete")
        require(exists(s"$root/edge_preparation_global/summary/_SUCCESS"), "Preparation GLOBAL non validee")
        val df = spark.read.parquet(path).select(col("src").cast("long").as("src"),
          col("dst").cast("long").as("dst"), col("poids").cast("long").as("poids"))
        val r = df.agg(count(lit(1)), sum("poids"), sum(when(col("src").isNull ||
          col("dst").isNull || col("poids").isNull || col("poids") <= 0L, 1L).otherwise(0L))).first()
        require(r.getLong(0) == m && r.getLong(1) == 63497050L && r.getLong(2) == 0L,
          "Source GLOBAL incoherente")
        // Le poids est volontairement ignore, comme le PageRank direct precedent.
        df.select("src", "dst").rdd
          .map(r => Edge(r.getLong(0), r.getLong(1), 1))
      }
      // Graphe de reference fixe : attribut sommet = degre sortant exact.
      // Les caches GraphX internes peuvent encore utiliser la heap ; aucune garantie anti-OOM.
      val inputGraph: Graph[Int, Int] = Graph(vertices, edges, -1, Level, Level)
      val base = inputGraph.partitionBy(PartitionStrategy.EdgePartition2D, partitions)
      require(base.vertices.count() == n && base.edges.count() == m, "Couverture graphe invalide")
      // Le nouveau graphe est materialise : liberer les caches du graphe d'entree.
      inputGraph.unpersist(blocking = true)
      println(s"Partitionnement EdgePartition2D ; partitions=${base.edges.getNumPartitions} ; stockage aretes=${base.edges.getStorageLevel} ; stockage sommets=${base.vertices.getStorageLevel}")
      require(base.vertices.filter(_._2 < 0).take(1).isEmpty, "Sommet absent des profils de degres")
      val keep = sc.getPersistentRDDs.keySet.toSet
      try {
        val wrong = base.vertices.leftJoin(base.outDegrees) { (_, d, actual) => d != actual.getOrElse(0) }
        require(wrong.filter(_._2).take(1).isEmpty, "Degres sortants GraphX differents des profils")
      } finally cleanExcept(keep)
      val ids = base.vertices.map { case (id, _) => id }.toDF("user_id")
      def checkIds(df: DataFrame): Unit = {
        val s = df.select("user_id")
        require(s.join(ids, Seq("user_id"), "left_anti").limit(1).count() == 0L &&
          ids.join(s, Seq("user_id"), "left_anti").limit(1).count() == 0L, "IDs snapshot et graphe differents")
      }
      last.foreach(p => checkIds(spark.read.parquet(p)))
      // Le seed est distinct d'un snapshot V3 : son delta Pregel n'est jamais
      // utilise comme critere d'arret. Au moins une vraie iteration V3 est requise.
      val seed: Option[DataFrame] = if (last.isDefined) None else {
        val df = if (test) {
          Seq((1L, Alpha), (2L, 0.42253125), (3L, 0.29503125), (4L, Alpha))
            .toDF("user_id", "score_brut")
        } else {
          require(exists(s"$recoveredPath/_SUCCESS"), "Parquet de recuperation incomplet")
          spark.read.parquet(recoveredPath).select("user_id", "score_brut")
        }
        val bad = col("user_id").isNull || badDouble("score_brut") || col("score_brut") < Alpha - 1e-12
        val r = df.agg(count(lit(1)), countDistinct("user_id"),
          sum(when(bad, 1L).otherwise(0L)), sum("score_brut")).first()
        require(r.getLong(0) == n && r.getLong(1) == n && r.getLong(2) == 0L &&
          finite(r.getDouble(3)) && r.getDouble(3) > 0.0 && r.getDouble(3) <= n.toDouble * (1.0 + 1e-8),
          "Seed invalide")
        checkIds(df)
        println(s"===== SEED VALIDE : $seedLabel ; N=$n ; somme_brute=${r.getDouble(3)} =====")
        Some(df)
      }
      println(s"===== GRAPHE VALIDE : $n sommets ; $m arcs ; tolerance $tol =====")
      val target = if (extra == 0) Long.MaxValue else initialIteration.toLong + extra.toLong
      while (iteration.toLong < target && !stats.exists(_.deltaMax <= tol)) {
        val next = iteration + 1
        val t = System.nanoTime()
        println(s"===== ITERATION $next =====")
        val previous: RDD[(VertexId, Double)] = last match {
          case Some(p) => spark.read.parquet(p).select("user_id", "score_brut").rdd
            .map(r => (r.getLong(0), r.getDouble(1)))
          case None => seed.get.select("user_id", "score_brut").rdd.map(r => (r.getLong(0), r.getDouble(1)))
        }
        // Point crucial : chaque tour part de base + fichier Parquet, jamais du graphe precedent.
        val p = s"$run/snapshots/iter_${f"$next%06d"}_${token()}"
        try {
          val g = base.outerJoinVertices(previous) { (id, d, r) =>
            require(r.isDefined, s"Score absent : $id")
            (d, r.get)
          }
          val contributions = g.aggregateMessages[Double](
            ctx => {
              val (d, r) = ctx.srcAttr
              if (d > 0) ctx.sendToDst(r / d.toDouble)
            }, (a, b) => a + b, TripletFields.Src)
          val updated = g.vertices.leftJoin(contributions) { (_, old, sum) =>
            val score = Alpha + Beta * sum.getOrElse(0.0)
            (score, math.abs(score - old._2))
          }.map { case (id, (score, delta)) => (id, score, delta, next) }
          updated.toDF("user_id", "score_brut", "delta", "iteration")
            .coalesce(math.min(partitions, 64)).write.mode("errorifexists").parquet(p)
        } finally cleanExcept(keep)
        val s = validateSnapshot(p, next, unique = false)
        mark(s"$p/_VALIDATED")
        iteration = next
        last = Some(p)
        stats = Some(s)
        val seconds = (System.nanoTime() - t) / 1e9
        println(s"SAUVEGARDE VALIDEE iteration=$iteration delta_max=${s.deltaMax} delta_moyen=${s.deltaMean} duree_s=$seconds")
      }
      require(last.isDefined && stats.isDefined, "Aucun snapshot valide")
      if (stats.get.deltaMax > tol) {
        println(s"===== PAUSE VOLONTAIRE : ITERATION $iteration ; delta_max=${stats.get.deltaMax} =====")
        println("Relancer avec le meme run_id pour reprendre le dernier snapshot valide.")
      } else {
        val s = stats.get
        val saved = spark.read.parquet(last.get)
        validateSnapshot(last.get, iteration, unique = true)
        checkIds(saved)
        val result = saved.select(col("user_id"),
          (col("score_brut") * lit(n.toDouble / s.rawSum)).as("pagerank"))
        val output = s"$run/final_${token()}"
        if (test) {
          val actual = result.as[(Long, Double)].collect().toMap
          val raw2 = (Alpha + Beta * Alpha) / (1.0 - Beta / 2.0)
          val rawRef = Map(1L -> Alpha, 2L -> raw2, 3L -> (Alpha + Beta * raw2 / 2.0), 4L -> Alpha)
          val factor = n.toDouble / rawRef.values.sum
          val ref = rawRef.map { case (id, r) => (id, r * factor) }
          require(actual.keySet == ref.keySet && ref.forall { case (id, v) => math.abs(actual(id) - v) < 1e-4 },
            s"Test analytique incorrect : $actual")
          val native = base.pageRank(1e-8, Alpha).vertices.collect().toMap
          require(native.keySet == actual.keySet && actual.forall { case (id, v) => math.abs(v - native(id)) < 1e-4 },
            "Test comparaison PageRank natif incorrect")
          println("===== TEST ANALYTIQUE ET COMPARAISON GRAPHX NATIF REUSSIS =====")
        }
        base.unpersist(blocking = true)
        cleanExcept(Set.empty[Int])
        result.write.mode("errorifexists").parquet(s"$output/scores")
        val scores = spark.read.parquet(s"$output/scores")
        val bad = col("user_id").isNull || badDouble("pagerank") || col("pagerank") <= 0.0
        val r = scores.agg(count(lit(1)), countDistinct("user_id"), sum(when(bad, 1L).otherwise(0L)),
          sum("pagerank"), min("pagerank"), max("pagerank")).first()
        require(r.getLong(0) == n && r.getLong(1) == n && r.getLong(2) == 0L &&
          math.abs(r.getDouble(3) - n.toDouble) / n.toDouble < 1e-8, "Scores normalises invalides")
        val top = scores.orderBy(col("pagerank").desc, col("user_id").asc).limit(100)
        csv(top, s"$output/top100")
        val summary = Seq((mode, "direct", tol, Alpha, n, m, partitions, initialIteration, iteration,
          s.deltaMax, s.deltaMean, r.getDouble(3), r.getDouble(4), r.getDouble(5), 0L, true,
          (System.nanoTime() - start) / 1e9, seedLabel, "EdgePartition2D")).toDF("type_graphe", "orientation", "tolerance", "reset_probability",
          "nb_utilisateurs", "nb_aretes", "nb_partitions_demandees", "iteration_reprise", "iteration_finale",
          "delta_max_brut", "delta_moyen_brut", "somme_pagerank", "pagerank_min", "pagerank_max",
          "nb_scores_invalides", "convergence", "duree_session_s", "initialisation", "partitionnement")
        csv(summary, s"$output/summary")
        top.show(10, false)
        summary.show(false)
        mark(s"$output/_VALIDATED")
        println(s"Resultats : $output")
        println("===== PAGERANK GLOBAL V2 CONVERGE ET VALIDE =====")
      }
    } finally spark.stop()
  }
}
