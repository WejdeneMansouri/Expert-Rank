
package expertrank

import org.apache.spark.SparkContext
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.graphx._
import org.apache.spark.rdd.RDD

object SnapGraphLoader {

  // 1. Chargeur original Math Overflow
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

  // 2. Nouveau chargeur compatible avec les deux datasets
  def charger(
      spark: SparkSession,
      dataset: String,
      typeInteraction: String
  ): RDD[(Long, Long, Long)] = {

    val nomDataset =
      dataset.toLowerCase(java.util.Locale.ROOT)

    val typeNormalise =
      typeInteraction.toUpperCase(java.util.Locale.ROOT)

    require(
      Set("A2Q", "C2Q", "C2A").contains(typeNormalise),
      "Type d'interaction non valide"
    )

    nomDataset match {

      case "mathoverflow" =>

        charger(
          spark.sparkContext,
          typeNormalise.toLowerCase(java.util.Locale.ROOT)
        )

      case "stackoverflow" =>

        val chemin =
          "file:///opt/expertrank/data/raw/stackoverflow_parquet"

        spark.read
          .parquet(chemin)
          .filter(
            col("type_interaction") === typeNormalise
          )
          .select("src", "dst", "unix_ts")
          .rdd
          .map { ligne =>
            (
              ligne.getLong(0),
              ligne.getLong(1),
              ligne.getLong(2)
            )
          }

      case autre =>

        throw new IllegalArgumentException(
          "Dataset inconnu : " + autre
        )
    }
  }

  // 3. Construire un graphe pondere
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

  // 4. Programme principal original
  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("ExpertRank - SNAP Graph Loader")
      .getOrCreate()

    val sc = spark.sparkContext

    val a2q = charger(sc, "a2q")
    val c2q = charger(sc, "c2q")
    val c2a = charger(sc, "c2a")

    val global = a2q.union(c2q).union(c2a)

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
