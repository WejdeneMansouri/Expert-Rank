package expertrank

import org.apache.spark.SparkConf
import org.apache.spark.graphx._
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.storage.StorageLevel
import org.apache.hadoop.fs.Path

object StackOverflowConnectedComponents {
  def main(args: Array[String]): Unit = {
    val conf = new SparkConf()
      .set("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
      .set("spark.kryoserializer.buffer.max", "256m")
      .set("spark.graphx.pregel.checkpointInterval", "10")
    GraphXUtils.registerKryoClasses(conf)

    val spark = SparkSession.builder().config(conf)
      .appName("ExpertRank - Connected Components A2Q").getOrCreate()
    val sc = spark.sparkContext
    sc.setLogLevel("WARN")
    import spark.implicits._

    val debut = System.nanoTime()
    val base = "file:///opt/expertrank/data/results/stackoverflow"
    val source = "file:///opt/expertrank/data/raw/stackoverflow_edges_a2q"
    val sortie = base + "/connected_components_a2q"
    val partitions = 256
    val nbAttendu = 2464606L
    val aretesAttendues = 16266395L

    try {
      spark.conf.set("spark.sql.shuffle.partitions", partitions.toString)
      spark.conf.set("spark.sql.files.maxPartitionBytes", "33554432")
      val chemin = new Path(sortie)
      val fs = chemin.getFileSystem(sc.hadoopConfiguration)
      require(!fs.exists(chemin), "Dossier de sortie existant : aucun ecrasement autorise")
      sc.setCheckpointDir(base + "/checkpoints/connected_components_a2q")

      println("===== CHARGEMENT DU GRAPHE A2Q =====")
      val aretes = spark.read.parquet(source)
        .select(col("src"), col("dst"))
        .repartition(partitions, col("src"))
        .rdd.map(r => Edge(r.getLong(0), r.getLong(1), 1))

      val graphe = Graph.fromEdges(aretes, 0,
        edgeStorageLevel = StorageLevel.MEMORY_AND_DISK_SER,
        vertexStorageLevel = StorageLevel.MEMORY_AND_DISK_SER)
      val nbAretes = graphe.edges.count()
      val nbUtilisateurs = graphe.vertices.count()
      require(nbAretes == aretesAttendues, "Nombre d'aretes incorrect")
      require(nbUtilisateurs == nbAttendu, "Nombre d'utilisateurs incorrect")
      println(s"Utilisateurs : $nbUtilisateurs")
      println(s"Aretes distinctes : $nbAretes")
      println(s"Partitions aretes : ${graphe.edges.getNumPartitions}")

      // GraphX propage le plus petit identifiant, sans tenir compte du sens.
      // Pas de plafond experimental : arret natif de Pregel.
      println("===== CALCUL CONNECTED COMPONENTS =====")
      val debutCC = System.nanoTime()
      val cc = graphe.connectedComponents()
      val affectations = cc.vertices.toDF("user_id", "component_id")
      affectations.write.mode("errorifexists").parquet(sortie + "/memberships")
      val dureeCCExport = (System.nanoTime() - debutCC) / 1e9
      println("Affectations sauvegardees")
      cc.unpersist(blocking = true)
      graphe.unpersist(blocking = true)

      // Relecture : tous les calculs suivants utilisent le Parquet, pas GraphX.
      val membres = spark.read.parquet(sortie + "/memberships")
      val controle = membres.agg(count(lit(1)).as("n"),
        countDistinct(col("user_id")).as("distincts"),
        count(col("component_id")).as("labels_non_nuls")).first()
      require(controle.getLong(0) == nbAttendu && controle.getLong(1) == nbAttendu &&
        controle.getLong(2) == nbAttendu, "Affectations incompletes ou dupliquees")

      val tailles = membres.groupBy("component_id")
        .agg(count(lit(1)).as("taille"), min("user_id").as("id_min"))
        .persist(StorageLevel.MEMORY_AND_DISK)
      require(tailles.filter(col("component_id") =!= col("id_min")).count() == 0L,
        "Identifiant de composante incoherent")
      val stats = tailles.agg(count(lit(1)).as("nb_composantes"),
        sum("taille").as("nb_membres"), max("taille").as("taille_max"),
        sum(when(col("taille") === 1L, 1L).otherwise(0L)).as("nb_singletons")).first()
      val nbCC = stats.getLong(0)
      val total = stats.getLong(1)
      val tailleMax = stats.getLong(2)
      val nbSingletons = stats.getLong(3)
      require(total == nbUtilisateurs, "Somme des tailles incorrecte")
      val partMax = 100.0 * tailleMax / nbUtilisateurs
      val top = tailles.select("component_id", "taille")
        .orderBy(col("taille").desc, col("component_id").asc).limit(100)
      println("===== TOP 10 COMPOSANTES CONNEXES =====")
      top.show(10, false)
      tailles.select("component_id", "taille").write.mode("errorifexists")
        .parquet(sortie + "/component_sizes")
      top.coalesce(1).write.mode("errorifexists").option("header", "true")
        .csv(sortie + "/top100_components")
      tailles.groupBy("taille").agg(count(lit(1)).as("nb_composantes"))
        .coalesce(1).sortWithinPartitions("taille")
        .write.mode("errorifexists").option("header", "true")
        .csv(sortie + "/size_distribution")
      tailles.unpersist(blocking = true)
      val dureeTotale = (System.nanoTime() - debut) / 1e9
      val bilan = Seq((nbUtilisateurs, nbAretes, nbCC, tailleMax, partMax,
        nbUtilisateurs - tailleMax, nbSingletons, partitions, dureeCCExport, dureeTotale))
        .toDF("nb_utilisateurs", "nb_aretes", "nb_composantes", "taille_max",
          "part_plus_grande_pct", "nb_hors_plus_grande", "nb_composantes_singletons",
          "nb_partitions_demandees", "duree_cc_export_s", "duree_totale_s")
      bilan.coalesce(1).write.mode("errorifexists").option("header", "true")
        .csv(sortie + "/summary")
      println("===== BILAN CONNECTED COMPONENTS A2Q =====")
      bilan.show(false)
      println(s"Nombre de composantes : $nbCC")
      println(s"Taille de la plus grande : $tailleMax")
      println(f"Part de la plus grande (%%) : $partMax%.6f")
      println(s"Composantes a un sommet : $nbSingletons")
      println(s"Resultats : $sortie")
      println("===== COMPOSANTES CONNEXES REUSSIES =====")
    } finally {
      spark.stop()
    }
  }
}
