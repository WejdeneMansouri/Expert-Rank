
package expertrank

import org.apache.spark.SparkContext
import org.apache.spark.sql.SparkSession
import org.apache.spark.graphx._
import org.apache.spark.rdd.RDD

object SnapGraphLoader {

  // Charger un fichier SNAP
  def charger(
      sc: SparkContext,
      typeInteraction: String
  ): RDD[(Long, Long, Long)] = {

    val chemin =
      s"file:///opt/expertrank/data/raw/sx-mathoverflow-$typeInteraction.txt.gz"

    sc.textFile(chemin)
      .map(_.trim)
      .filter(l => l.nonEmpty && !l.startsWith("#"))
      .map { ligne =>
        val c = ligne.split("\\s+")
        (c(0).toLong, c(1).toLong, c(2).toLong)
      }
  }

  // Construire un graphe pondéré
  def construireGraphe(
      interactions: RDD[(Long, Long, Long)]
  ): Graph[Long, Long] = {

    val relations = interactions
      .map { case (src, dst, timestamp) =>
        ((src, dst), 1L)
      }
      .reduceByKey(_ + _)

    val aretes = relations.map {
      case ((src, dst), poids) =>
        Edge(src, dst, poids)
    }

    Graph.fromEdges(aretes, 0L)
  }

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("ExpertRank - SNAP Graph Loader")
      .getOrCreate()

    val sc = spark.sparkContext

    // Charger les trois types
    val a2q = charger(sc, "a2q")
    val c2q = charger(sc, "c2q")
    val c2a = charger(sc, "c2a")

    // Construire le graphe global
    val global = a2q.union(c2q).union(c2a)

    // Comparer les quatre graphes
    val datasets = Seq(
      ("A2Q", a2q),
      ("C2Q", c2q),
      ("C2A", c2a),
      ("GLOBAL", global)
    )

    datasets.foreach { case (nom, interactions) =>

      val graphe = construireGraphe(interactions)

      println(s"===== $nom =====")
      println("Interactions : " + interactions.count())
      println("Utilisateurs : " + graphe.numVertices)
      println("Relations distinctes : " + graphe.numEdges)
    }

    spark.stop()
  }
}
