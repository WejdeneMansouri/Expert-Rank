
package expertrank

import org.apache.spark.sql.SparkSession
import org.apache.spark.graphx._

object GraphXAnalysis {

  def main(args: Array[String]): Unit = {

    // 1. Démarrer Spark
    val spark = SparkSession.builder()
      .appName("ExpertRank - GraphX Analysis")
      .getOrCreate()

    val sc = spark.sparkContext

    // 2. Charger le dataset A2Q
    val interactions = SnapGraphLoader.charger(sc, "a2q")

    // 3. Construire le graphe agrégé
    val graphe = SnapGraphLoader.construireGraphe(interactions)

    println("===== EXPERTRANK GRAPHX =====")

    println("Utilisateurs : " + graphe.numVertices)
    println("Relations distinctes : " + graphe.numEdges)

    // 4. Calculer les degrés
    val inDegrees = graphe.inDegrees
    val outDegrees = graphe.outDegrees

    // 5. Calculer PageRank
    val pageRank = graphe.pageRank(0.001)

    // 6. Rassembler les métriques par utilisateur
    val comparaison = pageRank.vertices
      .leftOuterJoin(inDegrees)
      .mapValues {
        case (score, inDegre) =>
          (score, inDegre.getOrElse(0))
      }
      .leftOuterJoin(outDegrees)
      .map {
        case (id, ((score, inDegre), outDegre)) =>
          (id, score, inDegre, outDegre.getOrElse(0))
      }

    // 7. Top 10 PageRank
    println("===== TOP 10 PAGERANK =====")

    comparaison.sortBy(_._2, false)
      .take(10)
      .foreach(println)

    // 8. Top 10 In-Degree
    println("===== TOP 10 IN-DEGREE =====")

    comparaison.sortBy(_._3, false)
      .take(10)
      .foreach(println)

    // 9. Top 10 Out-Degree
    println("===== TOP 10 OUT-DEGREE =====")

    comparaison.sortBy(_._4, false)
      .take(10)
      .foreach(println)
   
    // 10. Connected Components
    println("===== CONNECTED COMPONENTS =====")

    val cc = graphe.connectedComponents()

    val taillesCC = cc.vertices
      .map { case (id, composante) => (composante, 1L) }
      .reduceByKey(_ + _)

    println("Nombre de CC : " + taillesCC.count())

    println("Top 10 des plus grandes CC :")
    taillesCC.sortBy(_._2, false)
      .take(10)
      .foreach(println)


    // 11. Strongly Connected Components
    println("===== STRONGLY CONNECTED COMPONENTS =====")

    val scc = graphe.stronglyConnectedComponents(20)

    val taillesSCC = scc.vertices
      .map { case (id, composante) => (composante, 1L) }
      .reduceByKey(_ + _)

    println("Nombre de SCC : " + taillesSCC.count())

    println("Top 10 des plus grandes SCC :")
    taillesSCC.sortBy(_._2, false)
      .take(10)
      .foreach(println)

    // 12. Triangle Count
    println("===== TRIANGLE COUNT =====")

    val triangles = graphe.triangleCount()

    val totalTriangles = triangles.vertices
      .map { case (_, nombre) => nombre.toLong }
      .fold(0L)(_ + _) / 3L

    println("Nombre total de triangles : " + totalTriangles)

    println("Top 10 des utilisateurs par triangles :")

    triangles.vertices
      .sortBy(_._2, false)
      .take(10)
      .foreach(println)

    // 13. Label Propagation
    println("===== LABEL PROPAGATION =====")

    val communautes = 
      org.apache.spark.graphx.lib.LabelPropagation.run(graphe, 5)

    val taillesCommunautes = communautes.vertices
      .map { case (_, communaute) =>
        (communaute, 1L)
      }
      .reduceByKey(_ + _)

    println("Nombre de communautes : " + taillesCommunautes.count())

    println("Top 10 des plus grandes communautes :")

    taillesCommunautes
      .sortBy(_._2, false)
      .take(10)
      .foreach(println)

    // 14. Pregel personnalise : plus courts chemins diriges
    println("===== PREGEL - PLUS COURTS CHEMINS =====")

    // Choisir l'utilisateur ayant produit le plus de reponses A2Q
    val expertId = interactions
      .map { case (src, dst, timestamp) => (src, 1L) }
      .reduceByKey(_ + _)
      .sortBy(_._2, false)
      .first()
      ._1

    println("Contributeur de depart : " + expertId)

    // Distance initiale : 0 pour la source, infini pour les autres
    val grapheDistances = graphe.mapVertices {
      case (id, _) =>
        if (id == expertId) 0L else Long.MaxValue
    }

    // Algorithme Pregel personnalise
    val distances = grapheDistances.pregel(Long.MaxValue)(
      // Mettre a jour la distance d'un sommet
      (id, distance, message) =>
        math.min(distance, message),

      // Envoyer une nouvelle distance si elle est plus courte
      triplet =>
        if (
          triplet.srcAttr != Long.MaxValue &&
          triplet.srcAttr + 1L < triplet.dstAttr
        ) {
          Iterator((triplet.dstId, triplet.srcAttr + 1L))
        } else {
          Iterator.empty
        },

      // Garder le meilleur message
      (a, b) => math.min(a, b)
    )

    // Compter les utilisateurs accessibles
    val accessibles = distances.vertices
      .filter { case (id, distance) =>
        distance != Long.MaxValue
      }

    println("Utilisateurs accessibles : " + accessibles.count())

    // Repartition par distance
    val repartitionDistances = accessibles
      .map { case (id, distance) => (distance, 1L) }
      .reduceByKey(_ + _)
      .sortByKey()
      .collect()

    println("===== REPARTITION DES DISTANCES =====")

    repartitionDistances.foreach(println)





    spark.stop()
  }
}
