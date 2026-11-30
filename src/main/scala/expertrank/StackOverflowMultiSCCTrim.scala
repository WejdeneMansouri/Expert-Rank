package expertrank

import org.apache.spark.SparkConf
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.storage.StorageLevel
import org.apache.hadoop.fs.Path

object StackOverflowMultiSCCTrim {
  case class Config(name: String, n: Long, m: Long, loops: Long, partitions: Int)

  def main(args: Array[String]): Unit = {
    val configs = Seq(
      Config("test", 8L, 8L, 1L, 4),
      Config("c2q", 1655353L, 11226829L, 1120008L, 256),
      Config("c2a", 1646338L, 11370342L, 418218L, 256),
      Config("global", 2601977L, 36233450L, 1357766L, 512)
    )
    val name = args.headOption.getOrElse("c2q").toLowerCase(java.util.Locale.ROOT)
    val g = configs.find(_.name == name).getOrElse(
      throw new IllegalArgumentException("Argument attendu : test, c2q, c2a ou global"))
    val trimMax = args.lift(1).map(_.toInt).getOrElse(4)
    val run = args.lift(2).getOrElse("run01")
    require(trimMax >= 1 && trimMax <= 30 && run.matches("[A-Za-z0-9_-]+"), "Arguments invalides")
    val spark = SparkSession.builder().config(new SparkConf())
      .appName(s"ExpertRank - SCC V4 Trim $name $run").getOrCreate()
    val sc = spark.sparkContext
    sc.setLogLevel("WARN")
    import spark.implicits._
    val start = System.nanoTime()
    val base = "file:///opt/expertrank/data/results/stackoverflow"
    val out = base + s"/strongly_connected_components_${name}_v4_${run}/phase_a_trim$trimMax"
    val hc = sc.hadoopConfiguration
    def exists(p: String): Boolean = {
      val path = new Path(p)
      path.getFileSystem(hc).exists(path)
    }
    def success(p: String): Boolean = exists(p + "/_SUCCESS")
    // Resume only complete exports; never silently overwrite an incomplete directory.
    def saveParquet(df: => DataFrame, path: String): DataFrame = {
      if (success(path)) println("REPRISE : " + path)
      else {
        require(!exists(path), "Export incomplet : conserver/renommer avant reprise : " + path)
        df.write.mode("errorifexists").parquet(path)
      }
      require(success(path), "Marqueur _SUCCESS absent : " + path)
      spark.read.parquet(path)
    }
    def saveCsv(df: => DataFrame, path: String): Unit = {
      if (!success(path)) {
        require(!exists(path), "Export incomplet : " + path)
        df.coalesce(1).write.mode("errorifexists").option("header", "true").csv(path)
      }
      require(success(path), "Export CSV incomplet : " + path)
    }
    try {
      spark.conf.set("spark.sql.shuffle.partitions", g.partitions.toString)
      spark.conf.set("spark.sql.files.maxPartitionBytes", "33554432")
      spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
      spark.conf.set("spark.sql.adaptive.autoBroadcastJoinThreshold", "-1")
      require(!exists(out + "/_VALIDATED"), "Phase A deja validee : " + out)
      val source = "file:///opt/expertrank/data/raw/stackoverflow_edges_" + name
      val cc = base + "/connected_components_" + name
      if (name != "test") {
        require(success(source), "Source des arcs non validee")
        require(exists(cc + "/_VALIDATED") && success(cc + "/memberships"), "CC non validees")
      }
      val original = if (name == "test") {
        Seq((1L,2L),(2L,1L),(2L,3L),(3L,4L),(4L,5L),(5L,4L),(5L,6L),(7L,7L)).toDF("src", "dst")
      } else spark.read.parquet(source).select("src", "dst")
      val users = if (name == "test") (1L to 8L).toDF("user_id")
      else spark.read.parquet(cc + "/memberships").select("user_id")
      val os = original.agg(count(lit(1)),
        sum(when(col("src") === col("dst"), 1L).otherwise(0L)),
        count("src"), count("dst")).first()
      require(os.getLong(0) == g.m && os.getLong(1) == g.loops &&
        os.getLong(2) == g.m && os.getLong(3) == g.m, "Arcs inattendus")
      val us = users.agg(count(lit(1)), countDistinct("user_id"), count("user_id")).first()
      require((0 to 2).forall(i => us.getLong(i) == g.n), "Sommets inattendus")
      println(s"===== SCC V4 TRIM $name : ${g.n} sommets, ${g.m} arcs =====")
      var core = original.filter(col("src") =!= col("dst"))
      var remaining = g.m - g.loops
      var round = 1
      var stable = false
      val history = scala.collection.mutable.ArrayBuffer.empty[(Int, Long, Long)]
      while (round <= trimMax && !stable && remaining > 0L) {
        val path = out + f"/trim/round_$round%02d"
        val before = remaining
        if (success(path)) {
          println("REPRISE : " + path)
          core = spark.read.parquet(path).select("src", "dst")
        } else {
          require(!exists(path), "Tour incomplet : conserver/renommer avant reprise : " + path)
          val cached = core.persist(StorageLevel.DISK_ONLY)
          val eligible = cached.select(col("src").as("id"), lit(1).as("has_out"), lit(0).as("has_in"))
            .unionByName(cached.select(col("dst").as("id"), lit(0).as("has_out"), lit(1).as("has_in")))
            .groupBy("id").agg(max("has_out").as("o"), max("has_in").as("i"))
            .filter(col("o") === 1 && col("i") === 1).select("id")
            .persist(StorageLevel.DISK_ONLY)
          try {
            val next = cached.join(eligible.withColumnRenamed("id", "src"), Seq("src"), "left_semi")
              .join(eligible.withColumnRenamed("id", "dst"), Seq("dst"), "left_semi")
              .select("src", "dst")
            core = saveParquet(next, path)
          } finally {
            eligible.unpersist(blocking = true)
            cached.unpersist(blocking = true)
          }
        }
        remaining = core.count()
        require(remaining <= before, "Reduction incoherente")
        history += ((round, before, remaining))
        stable = remaining == before
        println(s"TRIM VALIDE round=$round : $before -> $remaining arcs")
        round += 1
      }
      // Even at a finite trim limit, removed vertices are certain singleton SCCs.
      // The remaining graph may still contain singleton SCCs (e.g. bridges).
      val coreVertices = saveParquet(core.select(col("src").as("user_id"))
        .union(core.select(col("dst").as("user_id"))).distinct(), out + "/core_vertices")
      val coreN = coreVertices.count()
      require(coreVertices.join(users, Seq("user_id"), "left_anti").count() == 0L, "Sommet inconnu")
      val removed = saveParquet(users.join(coreVertices, Seq("user_id"), "left_anti")
        .select(col("user_id"), col("user_id").as("component_id")), out + "/trimmed_memberships")
      val singletonN = removed.count()
      require(singletonN + coreN == g.n && removed.select("user_id").distinct().count() == singletonN,
        "Couverture incorrecte")
      require(removed.filter(col("user_id").isNull || col("component_id").isNull ||
        col("user_id") =!= col("component_id")).count() == 0L, "Singletons invalides")
      require(removed.join(coreVertices, Seq("user_id"), "inner").count() == 0L &&
        users.join(removed.select("user_id").union(coreVertices), Seq("user_id"), "left_anti").count() == 0L,
        "Partition des sommets incorrecte")
      if (name == "test") {
        require(coreN == 5L && remaining == 6L && singletonN == 3L, "Test Trim : comptages incorrects")
        require(removed.select("user_id").as[Long].collect().toSet == Set(6L,7L,8L), "Test Trim : labels incorrects")
        println("===== TEST TRIM REUSSI =====")
      }
      val corePath = if (history.nonEmpty) out + f"/trim/round_${round - 1}%02d" else out + "/core_empty"
      if (history.isEmpty) saveParquet(core, corePath)
      saveCsv(history.toSeq.toDF("round", "edges_before", "edges_after"), out + "/trim_history")
      val summary = Seq((name, g.n, g.m, g.loops, coreN, remaining, singletonN,
        round - 1, trimMax, stable || remaining == 0L, corePath, (System.nanoTime() - start) / 1e9))
        .toDF("type_graphe", "nb_utilisateurs", "nb_aretes", "nb_boucles_supprimees", "core_vertices",
          "core_edges", "trimmed_singletons", "trim_rounds", "trim_limit", "trim_stable", "core_path", "duree_session_s")
      saveCsv(summary, out + "/reduction_summary")
      val marker = new Path(out + "/_VALIDATED")
      marker.getFileSystem(hc).create(marker, false).close()
      println("===== BILAN TRIM =====")
      spark.read.option("header", "true").csv(out + "/reduction_summary").show(false)
      println("===== SCC V4 PHASE A VALIDEE : " + name + " =====")
      println("Resultats : " + out)
    } finally spark.stop()
  }
}
