package expertrank

import org.apache.spark.SparkConf
import org.apache.spark.graphx._
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.storage.StorageLevel
import org.apache.hadoop.fs.Path

/** SCC V4, phase B. Phase A must have completed. Phase C independently
  * verifies the full original graph before the result is called exact.
  */
object StackOverflowMultiSCCPivot {
  case class Config(name: String, n: Long, m: Long, partitions: Int)

  def main(args: Array[String]): Unit = {
    val configs = Seq(Config("test", 8L, 8L, 4),
      Config("c2q", 1655353L, 11226829L, 256),
      Config("c2a", 1646338L, 11370342L, 256),
      Config("global", 2601977L, 36233450L, 512))
    val name = args.headOption.getOrElse("c2q").toLowerCase(java.util.Locale.ROOT)
    val g = configs.find(_.name == name).getOrElse(
      throw new IllegalArgumentException("Argument attendu : test, c2q, c2a ou global"))
    val trimMax = args.lift(1).map(_.toInt).getOrElse(4)
    val run = args.lift(2).getOrElse("run01")
    val maxIter = args.lift(3).map(_.toInt).getOrElse(100)
    require(trimMax >= 1 && trimMax <= 30 && run.matches("[A-Za-z0-9_-]+") && maxIter > 0,
      "Arguments invalides")
    val conf = new SparkConf()
      .set("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
      .set("spark.kryoserializer.buffer.max", "256m")
      .set("spark.graphx.pregel.checkpointInterval", "10")
    GraphXUtils.registerKryoClasses(conf)
    val spark = SparkSession.builder().config(conf)
      .appName(s"ExpertRank - SCC V4 Pivot $name $run").getOrCreate()
    val sc = spark.sparkContext
    sc.setLogLevel("WARN")
    import spark.implicits._
    val start = System.nanoTime()
    val base = "file:///opt/expertrank/data/results/stackoverflow"
    val root = base + s"/strongly_connected_components_${name}_v4_${run}"
    val phaseA = root + s"/phase_a_trim$trimMax"
    // Separate result by residual SCC iteration cap. Do not mix runs.
    val out = root + s"/phase_b_trim${trimMax}_iter$maxIter"
    val hc = sc.hadoopConfiguration
    def exists(p: String): Boolean = { val path = new Path(p); path.getFileSystem(hc).exists(path) }
    def success(p: String): Boolean = exists(p + "/_SUCCESS")
    def read(p: String): DataFrame = {
      require(success(p), "Export incomplet : " + p)
      spark.read.parquet(p)
    }
    def saveParquet(df: => DataFrame, p: String): DataFrame = {
      if (success(p)) println("REPRISE : " + p)
      else {
        require(!exists(p), "Export incomplet : conserver/renommer avant reprise : " + p)
        df.write.mode("errorifexists").parquet(p)
      }
      read(p)
    }
    def saveCsv(df: => DataFrame, p: String): Unit = {
      if (success(p)) println("REPRISE : " + p)
      else {
        require(!exists(p), "Export incomplet : conserver/renommer avant reprise : " + p)
        df.coalesce(1).write.mode("errorifexists").option("header", "true").csv(p)
      }
      require(success(p), "Export CSV incomplet : " + p)
    }
    def freeRDDs(): Unit = sc.getPersistentRDDs.values.foreach(_.unpersist(blocking = true))
    def checkIds(df: DataFrame, expected: DataFrame, n: Long): Unit = {
      val ids = df.select("user_id")
      val s = ids.agg(count(lit(1)), countDistinct("user_id"), count("user_id")).first()
      require((0 until 3).forall(i => s.getLong(i) == n), "Comptage/identifiants incoherents")
      require(ids.join(expected.select("user_id"), Seq("user_id"), "left_anti").count() == 0L &&
        expected.select("user_id").join(ids, Seq("user_id"), "left_anti").count() == 0L,
        "Couverture des identifiants incorrecte")
    }
    def emptyMembers: DataFrame = Seq.empty[(Long, Long)].toDF("user_id", "component_id")
    val level = StorageLevel.MEMORY_AND_DISK_SER

    // Retain directed arcs; never canonicalize src/dst for SCC.
    def makeGraph(df: DataFrame, n: Long, m: Long): Graph[Int, Int] = {
      val edges = df.select("src", "dst").rdd.map(r => Edge(r.getLong(0), r.getLong(1), 1))
      val initial = Graph.fromEdges(edges, 0, edgeStorageLevel = level, vertexStorageLevel = level)
      val graph = initial.partitionBy(PartitionStrategy.EdgePartition2D, g.partitions)
      require(graph.edges.count() == m && graph.vertices.count() == n, "Graphe GraphX incoherent")
      initial.edges.unpersist(blocking = true)
      graph
    }

    try {
      spark.conf.set("spark.sql.shuffle.partitions", g.partitions.toString)
      spark.conf.set("spark.sql.files.maxPartitionBytes", "33554432")
      spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
      spark.conf.set("spark.sql.adaptive.autoBroadcastJoinThreshold", "-1")
      require(exists(phaseA + "/_VALIDATED") && success(phaseA + "/reduction_summary"),
        "Phase A non validee : " + phaseA)
      require(!exists(out + "/_PHASE_B_COMPLETE"), "Phase B deja terminee : " + out)
      sc.setCheckpointDir(out + "/pregel_checkpoints")
      val meta = spark.read.option("header", "true").csv(phaseA + "/reduction_summary").first()
      def s(k: String): String = meta.getAs[String](k)
      require(s("type_graphe") == name && s("nb_utilisateurs").toLong == g.n &&
        s("nb_aretes").toLong == g.m && s("trim_limit").toInt == trimMax, "Metadonnees Trim incoherentes")
      val coreN = s("core_vertices").toLong
      val coreM = s("core_edges").toLong
      val singletonN = s("trimmed_singletons").toLong
      val corePath = s("core_path")
      require(corePath.startsWith(phaseA + "/") && coreN + singletonN == g.n &&
        coreN >= 0L && coreM >= 0L && (coreN == 0L) == (coreM == 0L), "Noyau Trim incoherent")
      val core = read(corePath).select("src", "dst")
      val coreVertices = read(phaseA + "/core_vertices").select("user_id")
      val removed = read(phaseA + "/trimmed_memberships").select("user_id", "component_id")
      require(core.count() == coreM && coreVertices.count() == coreN && removed.count() == singletonN,
        "Comptages Phase A incorrects")
      require(removed.filter(col("user_id").isNull || col("component_id").isNull ||
        col("user_id") =!= col("component_id")).count() == 0L, "Singletons Trim invalides")
      val allUsers = if (name == "test") (1L to 8L).toDF("user_id")
        else read(base + "/connected_components_" + name + "/memberships").select("user_id")
      checkIds(coreVertices.unionByName(removed.select("user_id")), allUsers, g.n)
      println(s"===== SCC V4 PHASE B $name : $coreN sommets, $coreM arcs =====")

      // Deterministic maximum out-degree pivot, tie broken by smallest ID.
      val pivot = if (coreM == 0L) -1L else core.groupBy("src").count()
        .orderBy(col("count").desc, col("src").asc).first().getLong(0)
      println(s"===== PIVOT : $pivot =====")
      val statePath = out + "/pivot_states"
      val states = saveParquet({
        if (coreM == 0L) Seq.empty[(Long, Int)].toDF("user_id", "state")
        else {
          println("===== PROPAGATION PREGEL AVANT / ARRIERE =====")
          val graph = makeGraph(core, coreN, coreM)
          val seeded = graph.mapVertices((id, _) => if (id == pivot) 3 else 0)
          val reached = seeded.pregel(0, Int.MaxValue, EdgeDirection.Either)(
            (_, state, msg) => state | msg,
            triplet => {
              val f = (triplet.srcAttr & 1) != 0 && (triplet.dstAttr & 1) == 0
              val b = (triplet.dstAttr & 2) != 0 && (triplet.srcAttr & 2) == 0
              (if (f) Iterator((triplet.dstId, 1)) else Iterator.empty) ++
                (if (b) Iterator((triplet.srcId, 2)) else Iterator.empty)
            }, (a, b) => a | b)
          reached.vertices.toDF("user_id", "state")
        }
      }, statePath)
      freeRDDs()
      checkIds(states, coreVertices, coreN)
      require(states.filter(col("state").isNull || !col("state").isin(0, 1, 2, 3)).count() == 0L,
        "Etats du pivot invalides")
      val pivotGroup = states.filter(col("state") === 3).select("user_id")
      val ps = pivotGroup.agg(count(lit(1)), min("user_id")).first()
      val pivotN = ps.getLong(0)
      val pivotMin = if (pivotN == 0L) -1L else ps.getLong(1)
      require(if (coreM == 0L) pivotN == 0L else pivotN > 0L &&
        pivotGroup.filter(col("user_id") === pivot).count() == 1L, "Pivot absent de sa SCC")
      val pivotMembers = saveParquet(pivotGroup.withColumn("component_id", lit(pivotMin)), out + "/pivot_memberships")
      checkIds(pivotMembers, pivotGroup, pivotN)
      require(pivotMembers.filter(col("component_id").isNull || col("component_id") =!= pivotMin).count() == 0L,
        "Labels du pivot invalides")
      println(s"SCC exacte du pivot : $pivotN sommets ; label : $pivotMin")
      states.groupBy("state").count().orderBy("state").show(false)

      // Every SCC has constant forward/backward reachability bits.
      // Cross-state edges cannot be part of any SCC. State 3 is resolved.
      val residualVertices = states.filter(col("state") =!= 3).select("user_id")
      val residual = saveParquet(core
        .join(states.select(col("user_id").as("src"), col("state").as("s")), Seq("src"))
        .join(states.select(col("user_id").as("dst"), col("state").as("d")), Seq("dst"))
        .filter(col("s") === col("d") && col("s") =!= 3).select("src", "dst"), out + "/residual_edges")
      val residualM = residual.count()
      val incident = saveParquet(residual.select(col("src").as("user_id"))
        .union(residual.select(col("dst").as("user_id"))).distinct(), out + "/residual_vertices")
      val incidentN = incident.count()
      val isolates = saveParquet(residualVertices.join(incident, Seq("user_id"), "left_anti")
        .withColumn("component_id", col("user_id")), out + "/residual_singletons")
      val isolatesN = isolates.count()
      require(incidentN + isolatesN == coreN - pivotN && residualM <= coreM, "Residu incoherent")
      checkIds(incident.unionByName(isolates.select("user_id")), residualVertices, coreN - pivotN)
      require(isolates.filter(col("component_id").isNull || col("component_id") =!= col("user_id")).count() == 0L,
        "Singletons residuels invalides")
      saveCsv(Seq((pivot, pivotN, pivotMin, coreN - pivotN, incidentN, residualM, isolatesN))
        .toDF("pivot", "pivot_scc_vertices", "pivot_component_id", "residual_vertices",
          "residual_incident_vertices", "residual_edges", "residual_singletons"), out + "/pivot_summary")
      println(s"===== RESIDU GRAPHX : $incidentN sommets, $residualM arcs =====")

      val residualMembers = saveParquet({
        if (residualM == 0L) emptyMembers
        else {
          val graph = makeGraph(residual, incidentN, residualM)
          graph.stronglyConnectedComponents(maxIter).vertices.toDF("user_id", "component_id")
        }
      }, out + "/residual_memberships")
      freeRDDs()
      checkIds(residualMembers, incident, incidentN)
      val members = saveParquet(removed.unionByName(pivotMembers).unionByName(isolates)
        .unionByName(residualMembers), out + "/memberships")
      checkIds(members, allUsers, g.n)
      require(members.filter(col("component_id").isNull).count() == 0L, "Labels nuls")
      val sizes = members.groupBy("component_id").agg(count(lit(1)).as("taille"), min("user_id").as("id_min"))
      val stats = sizes.agg(count(lit(1)), sum("taille"), max("taille"),
        sum(when(col("taille") === 1L, 1L).otherwise(0L)),
        sum(when(col("component_id") =!= col("id_min"), 1L).otherwise(0L))).first()
      val nbSCC = stats.getLong(0)
      val maxSize = stats.getLong(2)
      val singles = stats.getLong(3)
      require(stats.getLong(1) == g.n && stats.getLong(4) == 0L && singles >= singletonN,
        "Affectations/labels provisoires incoherents")
      if (name == "test") {
        val expected = Map(1L->1L, 2L->1L, 3L->3L, 4L->4L, 5L->4L, 6L->6L, 7L->7L, 8L->8L)
        val actual = members.select("user_id", "component_id").as[(Long, Long)].collect().toMap
        require(actual == expected && nbSCC == 6L && maxSize == 2L && singles == 4L,
          "Test SCC : affectations incorrectes")
        println("===== TEST SCC PHASE B REUSSI =====")
      }
      val summary = Seq((name, g.n, g.m, coreN, coreM, singletonN, pivot, pivotN, incidentN,
        residualM, isolatesN, maxIter, nbSCC, maxSize, singles, g.partitions, (System.nanoTime()-start)/1e9))
        .toDF("type_graphe", "nb_utilisateurs", "nb_aretes", "core_vertices", "core_edges", "trimmed_singletons",
          "pivot", "pivot_scc_vertices", "residual_incident_vertices", "residual_edges", "residual_singletons",
          "max_iter_residuel", "nb_scc_provisoire", "taille_max_provisoire", "singletons_provisoires",
          "nb_partitions_demandees", "duree_session_s")
      saveCsv(summary, out + "/phase_b_summary")
      val marker = new Path(out + "/_PHASE_B_COMPLETE")
      marker.getFileSystem(hc).create(marker, false).close()
      println("===== BILAN PHASE B (AVANT VALIDATION EXACTE) =====")
      spark.read.option("header", "true").csv(out + "/phase_b_summary").show(false)
      println(s"===== SCC V4 PHASE B TERMINEE : $name =====")
      println("Resultats provisoires : " + out)
      println("Phase C requise : validation independante sur le graphe original")
    } finally spark.stop()
  }
}
