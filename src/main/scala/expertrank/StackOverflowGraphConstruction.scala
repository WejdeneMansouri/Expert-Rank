
package expertrank

import org.apache.spark.sql.SparkSession
import org.apache.spark.graphx._
import org.apache.spark.storage.StorageLevel

object StackOverflowGraphConstruction {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("ExpertRank - StackOverflow Graph Construction")
      .getOrCreate()

    val sc = spark.sparkContext
    sc.setLogLevel("WARN")

    spark.conf.set(
      "spark.sql.files.maxPartitionBytes",
      "33554432"
    )

    import spark.implicits._

    val debut = System.nanoTime()

    val nbPartitions = 128

    val sortie =
      "file:///opt/expertrank/data/results/stackoverflow"

    // 1. Charger les interactions A2Q
    println("===== CHARGEMENT A2Q =====")

    val interactions = SnapGraphLoader.charger(
      spark,
      "stackoverflow",
      "a2q"
    )

    // 2. Agreger les interactions par couple oriente
    println("===== AGREGATION DES INTERACTIONS =====")

    val relations = interactions
      .map { case (src, dst, timestamp) =>
        ((src, dst), 1L)
      }
      .reduceByKey(_ + _, nbPartitions)

    // 3. Creer les aretes ponderees
    val aretes = relations.map {
      case ((src, dst), poids) =>
        Edge(src, dst, poids)
    }

    // 4. Construire le graphe GraphX
    println("===== CONSTRUCTION GRAPHX =====")

    val graphe = Graph.fromEdges(
      aretes,
      0L,
      edgeStorageLevel = StorageLevel.MEMORY_AND_DISK_SER,
      vertexStorageLevel = StorageLevel.MEMORY_AND_DISK_SER
    )

    val nbUtilisateurs = graphe.numVertices

    // 5. Mesurer la repartition des aretes
    val statistiques = graphe.edges
      .mapPartitionsWithIndex { (id, iterator) =>

        var nombre = 0L
        var poidsTotal = 0L

        iterator.foreach { e =>
          nombre += 1L
          poidsTotal += e.attr
        }

        Iterator((id, nombre, poidsTotal))
      }
      .collect()

    val nbAretes = statistiques.map(_._2).sum
    val poidsTotal = statistiques.map(_._3).sum

    val minimum = statistiques.map(_._2).min
    val maximum = statistiques.map(_._2).max

    val moyenne =
      nbAretes.toDouble / statistiques.length

    val ratioSkew = maximum.toDouble / moyenne

    val tauxReduction =
      100.0 * (1.0 - nbAretes.toDouble / poidsTotal)

    val duree =
      (System.nanoTime() - debut) / 1e9

    // 6. Verifier la conservation des interactions
    require(
      poidsTotal == 17823525L,
      "Perte d'interactions pendant l'agregation"
    )

    // 7. Afficher les resultats
    println("===== RESULTATS GRAPHX A2Q =====")

    println("Utilisateurs : " + nbUtilisateurs)
    println("Interactions originales : " + poidsTotal)
    println("Aretes distinctes : " + nbAretes)
    println("Reduction des aretes (%) : " + tauxReduction)
    println("Partitions : " + statistiques.length)
    println("Minimum par partition : " + minimum)
    println("Maximum par partition : " + maximum)
    println("Moyenne par partition : " + moyenne)
    println("Ratio skew : " + ratioSkew)
    println("Duree du traitement (s) : " + duree)

    // 8. Enregistrer les statistiques globales
    Seq((
      "A2Q",
      nbUtilisateurs,
      poidsTotal,
      nbAretes,
      tauxReduction,
      statistiques.length,
      ratioSkew,
      duree
    )).toDF(
      "reseau",
      "nb_utilisateurs",
      "nb_interactions",
      "nb_aretes",
      "reduction_pct",
      "nb_partitions",
      "ratio_skew",
      "duree_secondes"
    )
      .coalesce(1)
      .write
      .mode("overwrite")
      .option("header", "true")
      .csv(sortie + "/graph_construction_a2q")

    // 9. Enregistrer les statistiques des partitions
    statistiques.toSeq
      .toDF(
        "partition_id",
        "nb_aretes",
        "poids_total"
      )
      .coalesce(1)
      .write
      .mode("overwrite")
      .option("header", "true")
      .csv(sortie + "/partition_statistics_a2q")

    graphe.unpersist(blocking = true)

    println("===== CONSTRUCTION GRAPHX REUSSIE =====")

    spark.stop()
  }
}
