
package expertrank

import org.apache.spark.SparkConf
import org.apache.spark.graphx._
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.storage.StorageLevel
import org.apache.hadoop.fs.Path

object StackOverflowMultiConnectedComponents {

  case class GraphConfig(
    name: String,
    vertices: Long,
    edges: Long,
    loops: Long,
    partitions: Int
  )

  def main(args: Array[String]): Unit = {

    val configs = Seq(
      GraphConfig(
        "c2q", 1655353L, 11226829L, 1120008L, 256
      ),
      GraphConfig(
        "c2a", 1646338L, 11370342L, 418218L, 256
      ),
      GraphConfig(
        "global", 2601977L, 36233450L, 1357766L, 512
      )
    )

    val requested =
      args.headOption.getOrElse("c2q").toLowerCase

    val g = configs.find(_.name == requested)
      .getOrElse(
        throw new IllegalArgumentException(
          "Argument attendu : c2q, c2a ou global"
        )
      )

    val conf = new SparkConf()
      .set(
        "spark.serializer",
        "org.apache.spark.serializer.KryoSerializer"
      )
      .set("spark.kryoserializer.buffer.max", "256m")
      .set("spark.graphx.pregel.checkpointInterval", "10")

    GraphXUtils.registerKryoClasses(conf)

    val spark = SparkSession.builder()
      .config(conf)
      .appName(
        "ExpertRank - Connected Components " + g.name
      )
      .getOrCreate()

    val sc = spark.sparkContext
    sc.setLogLevel("WARN")

    import spark.implicits._

    val debut = System.nanoTime()

    val base =
      "file:///opt/expertrank/data/results/stackoverflow"

    val source =
      "file:///opt/expertrank/data/raw/" +
        "stackoverflow_edges_" + g.name

    val degreesPath =
      base + "/degree_profiles_" + g.name

    val sortie =
      base + "/connected_components_" + g.name

    val hadoopConf = sc.hadoopConfiguration

    def exists(path: String): Boolean = {
      val p = new Path(path)
      p.getFileSystem(hadoopConf).exists(p)
    }

    try {

      spark.conf.set(
        "spark.sql.shuffle.partitions",
        g.partitions.toString
      )

      spark.conf.set(
        "spark.sql.files.maxPartitionBytes",
        "33554432"
      )

      require(
        !exists(sortie),
        "Dossier de sortie existant : " + sortie
      )

      require(
        exists(source + "/_SUCCESS"),
        "Source des aretes non valide"
      )

      require(
        exists(degreesPath + "/_SUCCESS"),
        "Profils de degres non valides"
      )

      sc.setCheckpointDir(
        base + "/checkpoints/connected_components_" +
          g.name
      )

      println("========================================")
      println("CONNECTED COMPONENTS " + g.name.toUpperCase)
      println("========================================")

      // 1. Lecture des arcs originaux.

      val original = spark.read.parquet(source)
        .select("src", "dst")

      val originalStats = original.agg(
        count(lit(1)).as("nb_aretes"),
        sum(
          when(col("src") === col("dst"), 1L)
            .otherwise(0L)
        ).as("nb_boucles"),
        sum(
          when(
            col("src").isNull || col("dst").isNull,
            1L
          ).otherwise(0L)
        ).as("invalides")
      ).first()

      val nbAretes = originalStats.getAs[Long]("nb_aretes")
      val nbBoucles = originalStats.getAs[Long]("nb_boucles")

      require(nbAretes == g.edges, "Nombre d'arcs incorrect")

      require(nbBoucles == g.loops, "Nombre de boucles incorrect")

      require(
        originalStats.getAs[Long]("invalides") == 0L,
        "Identifiants invalides dans les arcs"
      )

      // 2. Conservation explicite de tous les sommets.

      val users = spark.read.parquet(degreesPath)
        .select(col("user_id").cast("long").as("user_id"))

      val userStats = users.agg(
        count(lit(1)).as("n"),
        countDistinct("user_id").as("distincts"),
        count("user_id").as("non_nuls")
      ).first()

      require(
        userStats.getLong(0) == g.vertices &&
        userStats.getLong(1) == g.vertices &&
        userStats.getLong(2) == g.vertices,
        "Liste des sommets incorrecte"
      )

      val vertices = users.rdd.map(
        r => (r.getLong(0), 0)
      )

      // 3. Suppression des boucles.
      // Canonicalisation et fusion des arcs reciproques.

      println("===== REDUCTION EXACTE DES ARCS =====")

      val canonical = original
        .filter(col("src") =!= col("dst"))
        .select(
          least(col("src"), col("dst")).as("src"),
          greatest(col("src"), col("dst")).as("dst")
        )
        .dropDuplicates("src", "dst")
        .persist(StorageLevel.DISK_ONLY)

      val nbCanoniques = canonical.count()

      val nbReciproques =
        nbAretes - nbBoucles - nbCanoniques

      require(
        nbReciproques >= 0L,
        "Reduction des arcs incoherente"
      )

      val reduction =
        100.0 * (nbAretes - nbCanoniques) / nbAretes

      println(s"Arcs originaux : $nbAretes")
      println(s"Boucles supprimees : $nbBoucles")
      println(s"Arcs reciproques fusionnes : $nbReciproques")
      println(s"Connexions finales : $nbCanoniques")
      println(f"Reduction : $reduction%.4f %%")

      // 4. Construction du graphe GraphX.

      val edges = canonical.rdd.map(
        r => Edge(r.getLong(0), r.getLong(1), 1)
      )

      val initial = Graph(
        vertices,
        edges,
        0,
        edgeStorageLevel = StorageLevel.MEMORY_AND_DISK_SER,
        vertexStorageLevel = StorageLevel.MEMORY_AND_DISK_SER
      )

      val graph = initial.partitionBy(
        PartitionStrategy.EdgePartition2D,
        g.partitions
      )

      val nbUtilisateurs = graph.vertices.count()
      val nbConnexions = graph.edges.count()

      require(
        nbUtilisateurs == g.vertices,
        "Nombre de sommets GraphX incorrect"
      )

      require(
        nbConnexions == nbCanoniques,
        "Nombre de connexions GraphX incorrect"
      )

      // Ne pas supprimer les sommets partages.
      initial.edges.unpersist(blocking = true)
      canonical.unpersist(blocking = true)

      println(s"Sommets GraphX : $nbUtilisateurs")
      println(s"Connexions GraphX : $nbConnexions")
      println(s"Partitions : ${graph.edges.getNumPartitions}")

      // 5. Calcul natif jusqu'a convergence.

      println("===== CALCUL CONNECTED COMPONENTS =====")

      val debutCC = System.nanoTime()

      val cc = graph.connectedComponents()

      cc.vertices.toDF("user_id", "component_id")
        .write.mode("errorifexists")
        .parquet(sortie + "/memberships")

      val dureeCCExport =
        (System.nanoTime() - debutCC) / 1e9

      println("Affectations sauvegardees")

      // 6. Verification des labels aux deux extremites.
      // Toute connexion doit relier deux sommets
      // appartenant a la meme composante.

      val connexionsIncoherentes = cc.triplets
        .filter(t => t.srcAttr != t.dstAttr)
        .count()

      require(
        connexionsIncoherentes == 0L,
        "Connexions entre composantes distinctes detectees"
      )

      cc.unpersist(blocking = true)
      graph.unpersist(blocking = true)
      initial.unpersist(blocking = true)

      // 7. Relecture des affectations sauvegardees.

      val membres = spark.read.parquet(
        sortie + "/memberships"
      )

      val controle = membres.agg(
        count(lit(1)).as("n"),
        countDistinct("user_id").as("distincts"),
        count("component_id").as("labels_non_nuls")
      ).first()

      require(
        controle.getLong(0) == g.vertices &&
        controle.getLong(1) == g.vertices &&
        controle.getLong(2) == g.vertices,
        "Affectations incompletes ou dupliquees"
      )

      val manquants = users.join(
        membres.select("user_id"),
        Seq("user_id"),
        "left_anti"
      ).count()

      require(
        manquants == 0L,
        "Des utilisateurs sont absents des affectations"
      )

      // 8. Statistiques des composantes.

      val tailles = membres.groupBy("component_id")
        .agg(
          count(lit(1)).as("taille"),
          min("user_id").as("id_min")
        )
        .persist(StorageLevel.MEMORY_AND_DISK)

      try {

        require(
          tailles.filter(
            col("component_id") =!= col("id_min")
          ).count() == 0L,
          "Identifiant minimal de composante incorrect"
        )

        val stats = tailles.agg(
          count(lit(1)).as("nb_composantes"),
          sum("taille").as("nb_membres"),
          max("taille").as("taille_max"),
          sum(
            when(col("taille") === 1L, 1L)
              .otherwise(0L)
          ).as("nb_singletons")
        ).first()

        val nbCC = stats.getLong(0)
        val total = stats.getLong(1)
        val tailleMax = stats.getLong(2)
        val nbSingletons = stats.getLong(3)

        require(
          total == nbUtilisateurs,
          "Somme des tailles incorrecte"
        )

        val partMax =
          100.0 * tailleMax / nbUtilisateurs

        val top = tailles
          .select("component_id", "taille")
          .orderBy(
            col("taille").desc,
            col("component_id").asc
          )
          .limit(100)

        println("===== TOP 10 COMPOSANTES =====")
        top.show(10, false)

        // 9. Export des resultats.

        tailles.select("component_id", "taille")
          .write.mode("errorifexists")
          .parquet(sortie + "/component_sizes")

        top.coalesce(1)
          .write.mode("errorifexists")
          .option("header", "true")
          .csv(sortie + "/top100_components")

        tailles.groupBy("taille")
          .agg(count(lit(1)).as("nb_composantes"))
          .coalesce(1)
          .sortWithinPartitions("taille")
          .write.mode("errorifexists")
          .option("header", "true")
          .csv(sortie + "/size_distribution")

        val dureeTotale =
          (System.nanoTime() - debut) / 1e9

        val bilan = Seq(
          (
            g.name,
            nbUtilisateurs,
            nbAretes,
            nbBoucles,
            nbReciproques,
            nbCanoniques,
            reduction,
            nbCC,
            tailleMax,
            partMax,
            nbUtilisateurs - tailleMax,
            nbSingletons,
            g.partitions,
            connexionsIncoherentes,
            manquants,
            dureeCCExport,
            dureeTotale,
            "EdgePartition2D"
          )
        ).toDF(
          "type_graphe",
          "nb_utilisateurs",
          "nb_aretes",
          "nb_boucles_supprimees",
          "nb_arcs_reciproques_fusionnes",
          "nb_connexions_canoniques",
          "reduction_aretes_pct",
          "nb_composantes",
          "taille_max",
          "part_plus_grande_pct",
          "nb_hors_plus_grande",
          "nb_composantes_singletons",
          "nb_partitions_demandees",
          "nb_connexions_incoherentes",
          "nb_utilisateurs_manquants",
          "duree_cc_export_s",
          "duree_totale_s",
          "partitionnement"
        )

        bilan.coalesce(1)
          .write.mode("errorifexists")
          .option("header", "true")
          .csv(sortie + "/summary")

        val marker = new Path(sortie + "/_VALIDATED")

        marker.getFileSystem(hadoopConf)
          .create(marker, false).close()

        println("===== BILAN CONNECTED COMPONENTS =====")

        bilan.show(false)

        println(s"Nombre de composantes : $nbCC")
        println(s"Plus grande composante : $tailleMax")
        println(f"Part de la plus grande : $partMax%.6f %%")
        println(s"Composantes singletons : $nbSingletons")
        println(s"Connexions incoherentes : $connexionsIncoherentes")
        println(s"Utilisateurs manquants : $manquants")
        println(s"Resultats : $sortie")

        println(
          "===== CONNECTED COMPONENTS " +
            g.name.toUpperCase + " VALIDE ====="
        )

      } finally {
        tailles.unpersist(blocking = true)
      }

    } finally {
      spark.stop()
    }
  }
}
