
package expertrank

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object StackOverflowEdgePreparation {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("ExpertRank - Edge Preparation")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    spark.conf.set(
      "spark.sql.shuffle.partitions", "256"
    )

    spark.conf.set(
      "spark.sql.files.maxPartitionBytes",
      "33554432"
    )

    val debut = System.nanoTime()

    val source =
      "file:///opt/expertrank/data/raw/stackoverflow_parquet"

    val sortie =
      "file:///opt/expertrank/data/raw/stackoverflow_edges_a2q"

    // 1. Charger uniquement le reseau A2Q
    println("===== CHARGEMENT A2Q =====")

    val interactions = spark.read
      .parquet(source)
      .filter(col("type_interaction") === "A2Q")
      .select("src", "dst")

    // 2. Agreger les interactions repetees
    println("===== AGREGATION DES ARETES =====")

    val aretes = interactions
      .groupBy("src", "dst")
      .agg(
        count("*").as("poids")
      )

    // 3. Sauvegarder sans conserver le graphe en RAM
    println("===== EXPORT DES ARETES =====")

    aretes.write
      .mode("errorifexists")
      .option("compression", "snappy")
      .parquet(sortie)

    // 4. Relire les aretes sauvegardees
    println("===== VALIDATION =====")

    val graphe = spark.read.parquet(sortie)

    val statistiques = graphe.agg(
      count("*").as("nb_aretes"),
      sum("poids").as("nb_interactions"),
      min("poids").as("poids_min"),
      max("poids").as("poids_max")
    ).first()

    val nbAretes =
      statistiques.getAs[Long]("nb_aretes")

    val nbInteractions =
      statistiques.getAs[Long]("nb_interactions")

    require(
      nbAretes == 16266395L,
      "Nombre d'aretes incorrect"
    )

    require(
      nbInteractions == 17823525L,
      "Perte d'interactions"
    )

    require(
      statistiques.getAs[Long]("poids_min") > 0L,
      "Poids incorrect"
    )

    println("Aretes distinctes : " + nbAretes)
    println("Interactions conservees : " + nbInteractions)

    println("Poids minimum : " +
      statistiques.getAs[Long]("poids_min"))

    println("Poids maximum : " +
      statistiques.getAs[Long]("poids_max"))

    println("===== EXEMPLE DES ARETES =====")

    graphe.show(10, false)

    val duree =
      (System.nanoTime() - debut) / 1e9

    println("Duree totale (s) : " + duree)

    println("===== PREPARATION DES ARETES REUSSIE =====")

    spark.stop()
  }
}
