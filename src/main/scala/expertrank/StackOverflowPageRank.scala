
package expertrank

import org.apache.spark.SparkConf
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.graphx._
import org.apache.spark.storage.StorageLevel

object StackOverflowPageRank {

  def main(args: Array[String]): Unit = {

    val conf = new SparkConf()
      .set(
        "spark.serializer",
        "org.apache.spark.serializer.KryoSerializer"
      )
      .set("spark.kryoserializer.buffer.max", "256m")

    GraphXUtils.registerKryoClasses(conf)

    val spark = SparkSession.builder()
      .config(conf)
      .appName("ExpertRank - PageRank Prepared Graph")
      .getOrCreate()

    val sc = spark.sparkContext
    sc.setLogLevel("WARN")

    import spark.implicits._

    val nbPartitions = 256

    spark.conf.set(
      "spark.sql.shuffle.partitions",
      nbPartitions.toString
    )

    spark.conf.set(
      "spark.sql.files.maxPartitionBytes",
      "33554432"
    )

    sc.setCheckpointDir(
      "file:///opt/expertrank/data/results/stackoverflow/checkpoints/pagerank_v3"
    )

    val orientation = args.headOption
      .getOrElse("direct")

    val tolerance = args.lift(1)
      .map(_.toDouble)
      .getOrElse(0.001)

    require(
      Set("direct", "inverse").contains(orientation),
      "Orientation incorrecte"
    )

    require(
      tolerance > 0.0 &&
      !tolerance.isInfinity,
      "Tolerance incorrecte"
    )

    val source =
      "file:///opt/expertrank/data/raw/stackoverflow_edges_a2q"

    val sortie =
      "file:///opt/expertrank/data/results/stackoverflow"

    val suffixe =
      s"a2q_${orientation}_${tolerance}"

    val debut = System.nanoTime()

    // 1. Charger les aretes deja agregees
    println("===== CHARGEMENT DU GRAPHE PREPARE =====")

    val donnees = spark.read
      .parquet(source)

    val oriente =
      if (orientation == "inverse") {

        donnees.select(
          col("dst").as("source"),
          col("src").as("destination")
        )

      } else {

        donnees.select(
          col("src").as("source"),
          col("dst").as("destination")
        )
      }

    // 2. Partitionner avant la construction GraphX
    println("===== PARTITIONNEMENT DES ARETES =====")

    val aretes = oriente
      .repartition(
        nbPartitions,
        col("source")
      )
      .rdd
      .map { ligne =>
        Edge(
          ligne.getLong(0),
          ligne.getLong(1),
          1
        )
      }

    // 3. Construire directement le graphe
    println("===== CONSTRUCTION GRAPHX =====")

    val graphe = Graph.fromEdges(
      aretes,
      0,
      edgeStorageLevel =
        StorageLevel.MEMORY_AND_DISK_SER,
      vertexStorageLevel =
        StorageLevel.MEMORY_AND_DISK_SER
    )

    val nbAretes = graphe.edges.count()
    val nbUtilisateurs = graphe.vertices.count()

    require(
      nbAretes == 16266395L,
      "Nombre d'aretes incorrect"
    )

    require(
      nbUtilisateurs == 2464606L,
      "Nombre d'utilisateurs incorrect"
    )

    println("Utilisateurs : " + nbUtilisateurs)
    println("Aretes : " + nbAretes)
    println("Partitions : " +
      graphe.edges.getNumPartitions)

    println("Orientation : " + orientation)
    println("Tolerance : " + tolerance)

    // 4. Calculer PageRank
    println("===== CALCUL PAGERANK V3 =====")

    val debutPR = System.nanoTime()

    val ranks = graphe.pageRank(
      tolerance,
      0.15
    )

    // 5. Exporter les scores
    println("===== EXPORT DES SCORES =====")

    ranks.vertices
      .map { case (id, score) =>
        (id, score)
      }
      .toDF("user_id", "pagerank")
      .write
      .mode("overwrite")
      .parquet(sortie + "/pagerank_" + suffixe)

    val dureePR =
      (System.nanoTime() - debutPR) / 1e9

    ranks.unpersist(blocking = true)
    graphe.unpersist(blocking = true)

    // 6. Valider les resultats sauvegardes
    println("===== VALIDATION DES SCORES =====")

    val scores = spark.read.parquet(
      sortie + "/pagerank_" + suffixe
    )

    val nombre = scores.count()

    val invalides = scores.filter(
      col("pagerank").isNull ||
      isnan(col("pagerank")) ||
      (col("pagerank") < 0.0) ||
      (abs(col("pagerank")) ===
        lit(Double.PositiveInfinity))
    ).count()

    require(
      nombre == 2464606L,
      "Nombre de scores incorrect"
    )

    require(
      invalides == 0L,
      "Scores invalides"
    )

    // 7. Classement Top 100
    val top100 = scores.orderBy(
      col("pagerank").desc,
      col("user_id").asc
    ).limit(100)

    println("===== TOP 10 PAGERANK =====")

    top100.show(10, false)

    top100.coalesce(1)
      .write
      .mode("overwrite")
      .option("header", "true")
      .csv(sortie + "/top_pagerank_" + suffixe)

    // 8. Enregistrer les performances
    val duree =
      (System.nanoTime() - debut) / 1e9

    Seq((
      orientation,
      tolerance,
      0.15,
      nombre,
      invalides,
      nbPartitions,
      dureePR,
      duree
    )).toDF(
      "orientation",
      "tolerance",
      "reset_probability",
      "nb_utilisateurs",
      "nb_scores_invalides",
      "nb_partitions",
      "duree_pagerank_export_s",
      "duree_totale_s"
    )
      .coalesce(1)
      .write
      .mode("overwrite")
      .option("header", "true")
      .csv(sortie + "/pagerank_statistics_" + suffixe)

    println("Nombre de scores : " + nombre)
    println("Scores invalides : " + invalides)
    println("Duree PageRank et export (s) : " + dureePR)
    println("Duree totale (s) : " + duree)

    println("===== PAGERANK REUSSI =====")

    spark.stop()
  }
}
