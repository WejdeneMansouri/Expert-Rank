package expertrank

import java.sql.Date
import java.time.ZoneOffset

import org.apache.hadoop.fs.Path
import org.apache.spark.graphx._
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.storage.StorageLevel

/**
 * Variables de graphe HISTORIQUES pour le modele de retention (Stack Overflow).
 *
 * Pour chaque date de reference, on construit le graphe des interactions des
 * 180 jours PRECEDENTS uniquement (meme fenetre que les variables de profil),
 * puis on calcule : degre entrant, degre sortant, PageRank, composante connexe
 * et sa taille. Rien apres la date de reference n'est utilise : pas de fuite.
 *
 * Adaptations par rapport a HistoricalGraphFeatures (prototype Math Overflow) :
 *   - lecture du Parquet Stack Overflow, filtre par horodatage avant agregation ;
 *   - multigraphe agrege par couple oriente (poids = nombre d'interactions) ;
 *   - PageRank a nombre d'iterations fixe (staticPageRank) pour borner le temps
 *     de calcul de chaque date ; partitionnement EdgePartition2D ;
 *   - une sortie par date avec reprise : une date deja calculee est sautee,
 *     ce qui permet d'interrompre et de relancer le programme.
 *
 * Arguments (tous facultatifs) :
 *   0 : iterations PageRank (defaut 20)
 *   1 : iterations maximales des composantes connexes (defaut 30)
 *   2 : dossier ML (defaut data/results/stackoverflow/ml/)
 *   3 : dossier d'entree Parquet (defaut data/raw/stackoverflow_parquet)
 */
object StackOverflowHistoricalGraphFeatures {

  def main(args: Array[String]): Unit = {

    val iterPR = args.lift(0).map(_.toInt).getOrElse(20)
    val iterCC = args.lift(1).map(_.toInt).getOrElse(30)
    val dossier = args.lift(2)
      .getOrElse("file:///opt/expertrank/data/results/stackoverflow/ml")
      .stripSuffix("/") + "/"
    val entree = args.lift(3)
      .getOrElse("file:///opt/expertrank/data/raw/stackoverflow_parquet")

    val spark = SparkSession.builder()
      .appName("ExpertRank - StackOverflow Historical Graph Features")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.conf.set("spark.sql.shuffle.partitions", "48")

    import spark.implicits._

    val sc = spark.sparkContext
    val fs = new Path(dossier).getFileSystem(sc.hadoopConfiguration)
    val partitions = 48

    // 1. Dates de reference produites par StackOverflowRetentionDataset
    val dataset = spark.read.parquet(dossier + "retention_chrono_parquet")

    val dates = dataset.select("cutoff_date").distinct()
      .orderBy("cutoff_date").collect()
      .map(_.getAs[Date]("cutoff_date"))

    println("Nombre de dates de reference : " + dates.length)
    require(dates.nonEmpty, "Aucune date de reference")

    // 2. Interactions (seules les colonnes utiles)
    val interactions = spark.read.parquet(entree).select("src", "dst", "unix_ts")

    val baseSortie = dossier + "graph_features_history/"

    // 3. Un graphe historique par date de reference
    dates.foreach { cutoff =>

      val sortie = baseSortie + "c_" + cutoff.toString
      val dejaFait = fs.exists(new Path(sortie + "/_SUCCESS"))

      if (dejaFait) {
        println("===== " + cutoff + " : deja calcule, saute =====")
      } else {

        val t0 = System.nanoTime()
        println("===== CUTOFF : " + cutoff + " =====")

        val fin = cutoff.toLocalDate.atStartOfDay(ZoneOffset.UTC).toEpochSecond
        val debut = cutoff.toLocalDate.minusDays(180)
          .atStartOfDay(ZoneOffset.UTC).toEpochSecond

        // Fenetre [cutoff - 180 j, cutoff[ puis agregation du multigraphe
        val aretes = interactions
          .filter(col("unix_ts") >= debut && col("unix_ts") < fin)
          .groupBy("src", "dst")
          .agg(count(lit(1)).as("poids"))
          .rdd
          .map(r => Edge(r.getLong(0), r.getLong(1), r.getLong(2)))

        val graphe = Graph.fromEdges(
            aretes, 0L,
            edgeStorageLevel = StorageLevel.MEMORY_AND_DISK,
            vertexStorageLevel = StorageLevel.MEMORY_AND_DISK)
          .partitionBy(PartitionStrategy.EdgePartition2D, partitions)
          .cache()

        val nbSommets = graphe.numVertices
        val nbArcs = graphe.numEdges
        println("Utilisateurs : " + nbSommets + " ; arcs agreges : " + nbArcs)

        // PageRank (sens des fleches : SRC -> DST)
        val pr = graphe.staticPageRank(iterPR).vertices
          .toDF("user_id", "pagerank_past")

        val inDeg = graphe.inDegrees.toDF("user_id", "in_degree_past")
        val outDeg = graphe.outDegrees.toDF("user_id", "out_degree_past")

        // Composantes connexes (orientation ignoree) et leur taille
        val cc = graphe.connectedComponents(iterCC).vertices
          .toDF("user_id", "cc_id_past")
        val tailles = cc.groupBy("cc_id_past").agg(count(lit(1)).as("taille_cc_past"))
        val tailleMax = tailles.agg(max("taille_cc_past")).first().getLong(0)

        val mesures = pr
          .join(inDeg, Seq("user_id"), "left")
          .join(outDeg, Seq("user_id"), "left")
          .join(cc, Seq("user_id"), "left")
          .join(tailles, Seq("cc_id_past"), "left")
          .na.fill(Map("in_degree_past" -> 0, "out_degree_past" -> 0))
          .withColumn("in_giant_cc_past",
            when(col("taille_cc_past") === tailleMax, 1.0).otherwise(0.0))
          .withColumn("cutoff_date", lit(cutoff))
          .select("cutoff_date", "user_id", "pagerank_past", "in_degree_past",
            "out_degree_past", "cc_id_past", "taille_cc_past", "in_giant_cc_past")

        mesures.write.mode("overwrite").parquet(sortie)

        graphe.unpersist(blocking = false)

        val duree = (System.nanoTime() - t0) / 1e9
        println(f"Cutoff $cutoff sauvegarde en $duree%.0f s (plus grande CC : $tailleMax)")
      }
    }

    // 4. Fusion avec le jeu de retention
    //    Un utilisateur actif dans la fenetre est forcement un sommet du graphe
    //    (il a emis au moins une interaction), mais on garde des valeurs par
    //    defaut neutres par securite.
    val graphFeatures = spark.read.parquet(baseSortie + "c_*")

    val complet = dataset
      .join(graphFeatures, Seq("cutoff_date", "user_id"), "left")
      .na.fill(Map(
        "pagerank_past" -> 0.0,
        "in_degree_past" -> 0,
        "out_degree_past" -> 0,
        "taille_cc_past" -> 1L,
        "in_giant_cc_past" -> 0.0
      ))

    complet.write
      .mode("overwrite")
      .partitionBy("split")
      .parquet(dossier + "retention_with_graph_parquet")

    // 5. Controles
    val relu = spark.read.parquet(dossier + "retention_with_graph_parquet")
    val nbAvant = dataset.count()
    val nbApres = relu.count()
    val sansGraphe = relu.filter(col("cc_id_past").isNull).count()

    println("Exemples avant fusion : " + nbAvant)
    println("Exemples apres fusion : " + nbApres)
    println("Exemples sans sommet dans le graphe : " + sansGraphe)
    require(nbAvant == nbApres, "La fusion a change le nombre d'exemples")

    println("===== MOYENNES PAR SPLIT ET ETIQUETTE =====")
    relu.groupBy("split", "label_retention")
      .agg(
        count(lit(1)).as("nb"),
        avg("in_degree_past").as("in_deg_moy"),
        avg("out_degree_past").as("out_deg_moy"),
        avg("pagerank_past").as("pagerank_moy"),
        avg("in_giant_cc_past").as("part_cc_geante")
      )
      .orderBy("split", "label_retention")
      .show(false)

    println("===== FUSION GRAPHX + ML STACK OVERFLOW TERMINEE =====")
    spark.stop()
  }
}
