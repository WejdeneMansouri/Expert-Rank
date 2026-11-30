package expertrank

import org.apache.spark.SparkConf
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.storage.StorageLevel
import org.apache.hadoop.fs.Path

/** SCC V4 phase C: independent exact validation on the original directed graph.
  * GraphX phase B remains untouched. Only validated results receive _VALIDATED.
  */
object StackOverflowMultiSCCValidation {
  case class Config(name: String, n: Int, m: Int, partitions: Int)

  // Iterative Kosaraju: primitive arrays, partition-wise input, no recursive DFS.
  // Vertex IDs are sorted; binary search maps original IDs to dense indices.
  // This is an independent local check, not a distributed SCC calculation.
  private def verifier(membres: DataFrame, aretes: DataFrame,
                       n: Int, m: Int): (Long, Long, Long, Long, Long) = {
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
    var badUsers = 0L
    var exactSingles = 0L
    var k = n - 1
    // Reverse DFS in descending finish order gives exact SCCs.
    while (k >= 0) {
      val start = order(k)
      if (!seen(start)) {
        exactCount += 1
        var sp = 0
        stack(0) = start; seen(start) = true
        var minimum = ids(start)
        var size = 0L
        while (sp >= 0) {
          val u = stack(sp); sp -= 1
          cursor(size.toInt) = u // reuse DFS cursor array for component members
          size += 1
          minimum = math.min(minimum, ids(u))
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
        if (size == 1L) exactSingles += 1L
        var j = 0
        var conflict = false
        while (j < size.toInt) {
          if (labels(cursor(j)) != minimum) {
            badUsers += 1L
            conflict = true
          }
          j += 1
        }
        if (conflict) badComponents += 1L
      }
      k -= 1
    }
    (exactCount, exactMax, exactSingles, badComponents, badUsers)
  }

  def main(args: Array[String]): Unit = {
    val configs = Seq(Config("test", 8, 8, 4),
      Config("c2q", 1655353, 11226829, 256),
      Config("c2a", 1646338, 11370342, 256),
      Config("global", 2601977, 36233450, 512))
    val name = args.headOption.getOrElse("c2q").toLowerCase(java.util.Locale.ROOT)
    val g = configs.find(_.name == name).getOrElse(
      throw new IllegalArgumentException("Argument attendu : test, c2q, c2a ou global"))
    val trimMax = args.lift(1).map(_.toInt).getOrElse(4)
    val run = args.lift(2).getOrElse("run01")
    val maxIter = args.lift(3).map(_.toInt).getOrElse(100)
    require(trimMax >= 1 && trimMax <= 30 && run.matches("[A-Za-z0-9_-]+") && maxIter > 0,
      "Arguments invalides")
    val spark = SparkSession.builder().config(new SparkConf())
      .appName(s"ExpertRank - SCC V4 Validation $name $run").getOrCreate()
    val sc = spark.sparkContext
    sc.setLogLevel("WARN")
    import spark.implicits._
    val start = System.nanoTime()
    val base = "file:///opt/expertrank/data/results/stackoverflow"
    val root = base + s"/strongly_connected_components_${name}_v4_${run}"
    val phaseA = root + s"/phase_a_trim$trimMax"
    val phaseB = root + s"/phase_b_trim${trimMax}_iter$maxIter"
    val out = root + s"/phase_c_trim${trimMax}_iter$maxIter"
    val source = "file:///opt/expertrank/data/raw/stackoverflow_edges_" + name
    val ccPath = base + "/connected_components_" + name
    val hc = sc.hadoopConfiguration
    def exists(p: String): Boolean = { val path = new Path(p); path.getFileSystem(hc).exists(path) }
    def success(p: String): Boolean = exists(p + "/_SUCCESS")
    def read(p: String): DataFrame = {
      require(success(p), "Export incomplet : " + p)
      spark.read.parquet(p)
    }
    def readSummary(p: String): org.apache.spark.sql.Row = {
      require(success(p), "Bilan incomplet : " + p)
      val rows = spark.read.option("header", "true").csv(p).take(2)
      require(rows.length == 1, "Bilan non unique : " + p)
      rows(0)
    }
    def csv(df: DataFrame, suffix: String): Unit =
      df.coalesce(1).write.mode("errorifexists").option("header", "true").csv(out + "/" + suffix)

    try {
      spark.conf.set("spark.sql.shuffle.partitions", g.partitions.toString)
      spark.conf.set("spark.sql.files.maxPartitionBytes", "16777216")
      spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
      spark.conf.set("spark.sql.adaptive.autoBroadcastJoinThreshold", "-1")
      require(!exists(out), "Dossier phase C existant : conserver ou renommer avant relance : " + out)
      require(exists(phaseA + "/_VALIDATED"), "Phase A non validee")
      require(exists(phaseB + "/_PHASE_B_COMPLETE"), "Phase B incomplete")
      val a = readSummary(phaseA + "/reduction_summary")
      val b = readSummary(phaseB + "/phase_b_summary")
      def av(k: String): String = a.getAs[String](k)
      def bv(k: String): String = b.getAs[String](k)
      require(av("type_graphe") == name && bv("type_graphe") == name &&
        av("nb_utilisateurs").toLong == g.n && bv("nb_utilisateurs").toLong == g.n &&
        av("nb_aretes").toLong == g.m && bv("nb_aretes").toLong == g.m &&
        av("trim_limit").toInt == trimMax && bv("max_iter_residuel").toInt == maxIter &&
        av("core_vertices") == bv("core_vertices") && av("core_edges") == bv("core_edges") &&
        av("trimmed_singletons") == bv("trimmed_singletons"), "Metadonnees A/B incoherentes")

      val original = if (name == "test")
        Seq((1L,2L),(2L,1L),(2L,3L),(3L,4L),(4L,5L),(5L,4L),(5L,6L),(7L,7L)).toDF("src", "dst")
      else read(source).select("src", "dst")
      val cc = if (name == "test")
        (1L to 8L).map(id => (id, if (id <= 6L) 1L else id)).toDF("user_id", "cc_id")
      else {
        require(exists(ccPath + "/_VALIDATED"), "CC non validees")
        read(ccPath + "/memberships").select(col("user_id"), col("component_id").as("cc_id"))
      }
      val members = read(phaseB + "/memberships").select("user_id", "component_id")
      val ms = members.agg(count(lit(1)), countDistinct("user_id"), count("user_id"), count("component_id")).first()
      require((0 until 4).forall(i => ms.getLong(i) == g.n.toLong), "Affectations B invalides")
      val cs = cc.agg(count(lit(1)), countDistinct("user_id"), count("user_id"), count("cc_id")).first()
      require((0 until 4).forall(i => cs.getLong(i) == g.n.toLong), "Affectations CC invalides")
      val os = original.agg(count(lit(1)), count("src"), count("dst"),
        sum(when(col("src") === col("dst"), 1L).otherwise(0L))).first()
      require((0 until 3).forall(i => os.getLong(i) == g.m.toLong) &&
        os.getLong(3) == av("nb_boucles_supprimees").toLong, "Arcs originaux incoherents")
      println(s"===== SCC V4 PHASE C $name : ${g.n} sommets, ${g.m} arcs =====")
      println("===== VALIDATION EXACTE INDEPENDANTE (KOSARAJU) =====")
      val tv = System.nanoTime()
      val (exactCount, exactMax, exactSingles, badComponents, badUsers) =
        verifier(members, original, g.n, g.m)
      val validationSeconds = (System.nanoTime() - tv) / 1e9
      println(s"Kosaraju : SCC=$exactCount ; max=$exactMax ; singletons=$exactSingles")
      println(s"Desaccords : composantes=$badComponents ; utilisateurs=$badUsers")
      require(badComponents == 0L && badUsers == 0L, "Desaccord Kosaraju : phase B reste provisoire")
      if (name == "test") {
        require(exactCount == 6L && exactMax == 2L && exactSingles == 4L, "Test Kosaraju incorrect")
        // Negative control: deliberately split the SCC {1,2}; detect exactly user 2.
        val wrong = members.withColumn("component_id", when(col("user_id") === 2L, 2L).otherwise(col("component_id")))
        val negative = verifier(wrong, original, g.n, g.m)
        require(negative._4 == 1L && negative._5 == 1L, "Test negatif non detecte")
        println("===== TEST NEGATIF KOSARAJU REUSSI =====")
      }
      // Each SCC must be contained in a single weakly connected component.
      // Unique IDs on both sides + exact join count ensure equal vertex sets.
      val sizes = members.join(cc, Seq("user_id"), "inner")
        .groupBy("component_id").agg(count(lit(1)).as("taille"), min("user_id").as("id_min"),
          min("cc_id").as("cc_min"), max("cc_id").as("cc_max"))
        .persist(StorageLevel.MEMORY_AND_DISK)
      try {
        val stats = sizes.agg(count(lit(1)), sum("taille"), max("taille"),
          sum(when(col("taille") === 1L, 1L).otherwise(0L)),
          sum(when(col("component_id") =!= col("id_min"), 1L).otherwise(0L)),
          sum(when(col("cc_min") =!= col("cc_max"), 1L).otherwise(0L))).first()
        val nbSCC = stats.getLong(0)
        val maxSize = stats.getLong(2)
        val singles = stats.getLong(3)
        val badLabels = stats.getLong(4)
        val crossCC = stats.getLong(5)
        require(stats.getLong(1) == g.n.toLong, "Ensembles de sommets SCC et CC differents")
        require(badLabels == 0L && crossCC == 0L, "Labels ou coherence CC incorrects")
        require(nbSCC == exactCount && maxSize == exactMax && singles == exactSingles,
          "Statistiques SCC/Kosaraju incoherentes")
        require(nbSCC == bv("nb_scc_provisoire").toLong && maxSize == bv("taille_max_provisoire").toLong &&
          singles == bv("singletons_provisoires").toLong, "Bilan B incoherent")
        val ccStats = if (name == "test") (3L, 6L, 2L) else {
          val c = readSummary(ccPath + "/summary")
          (c.getAs[String]("nb_composantes").toLong, c.getAs[String]("taille_max").toLong,
            c.getAs[String]("nb_composantes_singletons").toLong)
        }
        require(nbSCC >= ccStats._1 && maxSize <= ccStats._2 && singles >= ccStats._3,
          "Statistiques CC incompatibles")
        val part = 100.0 * maxSize / g.n
        val top = sizes.select("component_id", "taille").orderBy(col("taille").desc, col("component_id").asc).limit(100)
        println("===== TOP 10 SCC VALIDEES =====")
        top.show(10, false)
        // Only after every check passes: export independent final outputs.
        members.write.mode("errorifexists").parquet(out + "/memberships")
        sizes.select("component_id", "taille").write.mode("errorifexists").parquet(out + "/component_sizes")
        csv(top, "top100_components")
        csv(sizes.groupBy("taille").agg(count(lit(1)).as("nb_composantes"))
          .coalesce(1).sortWithinPartitions("taille"), "size_distribution")
        val phaseCSeconds = (System.nanoTime() - start) / 1e9
        val summary = Seq((name, g.n.toLong, g.m.toLong, nbSCC, maxSize, part, g.n.toLong - maxSize,
          singles, ccStats._1, ccStats._2, exactCount, exactMax, exactSingles, badComponents, badUsers,
          crossCC, true, true, validationSeconds, phaseCSeconds))
          .toDF("type_graphe", "nb_utilisateurs", "nb_aretes", "nb_composantes", "taille_max",
            "part_plus_grande_pct", "nb_hors_plus_grande", "nb_composantes_singletons", "nb_cc", "taille_max_cc",
            "nb_scc_verification_exacte", "taille_max_verification_exacte", "singletons_verification_exacte",
            "nb_composantes_exactes_en_desaccord", "nb_utilisateurs_en_desaccord", "nb_scc_multicc",
            "labels_minimaux", "validation_exacte", "duree_kosaraju_s", "duree_phase_c_avant_bilan_s")
        csv(summary, "summary")
        val timings = Seq((av("duree_session_s").toDouble, bv("duree_session_s").toDouble, phaseCSeconds))
          .toDF("duree_session_a_s", "duree_session_b_s", "duree_phase_c_avant_bilan_s")
        csv(timings, "phase_timings")
        Seq("memberships", "component_sizes", "top100_components", "size_distribution", "summary", "phase_timings")
          .foreach(s => require(success(out + "/" + s), "Export final incomplet : " + s))
        val marker = new Path(out + "/_VALIDATED")
        marker.getFileSystem(hc).create(marker, false).close()
        println("===== BILAN SCC DEFINITIF =====")
        summary.show(false)
        if (name == "test") println("===== TEST SCC PHASE C REUSSI =====")
        println(s"===== SCC V4 PHASE C VALIDEE : $name =====")
        println("Resultats definitifs : " + out)
      } finally sizes.unpersist(blocking = true)
    } finally spark.stop()
  }
}
