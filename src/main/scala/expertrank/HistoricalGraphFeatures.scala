
package expertrank

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.storage.StorageLevel
import java.sql.Date
import java.time.ZoneOffset

object HistoricalGraphFeatures {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("ExpertRank - Historical Graph Features")
      .getOrCreate()

    spark.conf.set("spark.sql.session.timeZone", "UTC")

    val sc = spark.sparkContext
    import spark.implicits._

    val dossier =
      "file:///opt/expertrank/data/results/"

    // 1. Charger le dataset chronologique
    val dataset = spark.read.parquet(
      dossier + "retention_chrono_parquet"
    )

    // 2. Recuperer toutes les dates de reference
    val dates = dataset
      .select("cutoff_date")
      .distinct()
      .orderBy("cutoff_date")
      .collect()
      .map(_.getAs[Date]("cutoff_date"))

    println("Nombre de dates : " + dates.length)

    require(
      dates.nonEmpty,
      "Aucune date de reference disponible"
    )

    // 3. Charger les interactions originales
    val a2q = SnapGraphLoader.charger(sc, "a2q")
    val c2q = SnapGraphLoader.charger(sc, "c2q")
    val c2a = SnapGraphLoader.charger(sc, "c2a")

    val interactions = sc.union(
      Seq(a2q, c2q, c2a)
    ).persist(StorageLevel.MEMORY_AND_DISK)

    println(
      "Interactions chargees : " + interactions.count()
    )

    val sortieGraphX =
      dossier + "graph_features_history_parquet"

    // 4. Construire un graphe historique
    // pour chaque date de reference
    dates.zipWithIndex.foreach {
      case (cutoff, index) =>

        println("===== CUTOFF : " + cutoff + " =====")

        val fin = cutoff.toLocalDate
          .atStartOfDay(ZoneOffset.UTC)
          .toEpochSecond

        val debut = cutoff.toLocalDate
          .minusDays(180)
          .atStartOfDay(ZoneOffset.UTC)
          .toEpochSecond

        // Garder UNIQUEMENT les 180 jours precedents
        val historique = interactions.filter {
          case (_, _, ts) =>
            ts >= debut && ts < fin
        }

        // 5. Construire le graphe historique
        val graphe =
          SnapGraphLoader.construireGraphe(historique)

        println("Utilisateurs : " + graphe.numVertices)
        println("Relations : " + graphe.numEdges)

        // 6. Calculer PageRank et les degres
        val pageRank = graphe.pageRank(0.001)

        val inDegrees = graphe.inDegrees
        val outDegrees = graphe.outDegrees

        // 7. Calculer les composantes connexes
        val cc = graphe.connectedComponents()

        val taillesCC = cc.vertices
          .map {
            case (_, composante) =>
              (composante, 1L)
          }
          .reduceByKey(_ + _)

        // Associer chaque utilisateur a sa composante
        // et a la taille de cette composante
        val ccParUtilisateur = cc.vertices
          .map {
            case (id, composante) =>
              (composante, id)
          }
          .join(taillesCC)
          .map {
            case (composante, (id, taille)) =>
              (id, (composante, taille))
          }

        // 8. Reunir toutes les caracteristiques
        val mesures = pageRank.vertices
          .leftOuterJoin(inDegrees)
          .leftOuterJoin(outDegrees)
          .leftOuterJoin(ccParUtilisateur)
          .map {
            case (
              id,
              (((score, inOpt), outOpt), ccOpt)
            ) =>

              val composante = ccOpt
                .map(_._1)
                .getOrElse(id)

              val taille = ccOpt
                .map(_._2)
                .getOrElse(1L)

              (
                cutoff,
                id,
                score,
                inOpt.getOrElse(0),
                outOpt.getOrElse(0),
                composante,
                taille
              )
          }

        val tableauGraphX = mesures.toDF(
          "cutoff_date",
          "user_id",
          "pagerank_past",
          "in_degree_past",
          "out_degree_past",
          "cc_id_past",
          "taille_cc_past"
        )

        // 9. Enregistrer une date a la fois
        val mode =
          if (index == 0) "overwrite"
          else "append"

        tableauGraphX.write
          .mode(mode)
          .parquet(sortieGraphX)

        println("Caracteristiques sauvegardees : " +
          cutoff)
    }

    // 10. Relire les caracteristiques GraphX
    val graphFeatures = spark.read.parquet(
      sortieGraphX
    )

    // 11. Fusionner avec le dataset temporel
    val datasetComplet = dataset
      .join(
        graphFeatures,
        Seq("cutoff_date", "user_id"),
        "left"
      )
      .na.fill(
        Map(
          "pagerank_past" -> 0.0,
          "in_degree_past" -> 0,
          "out_degree_past" -> 0,
          "taille_cc_past" -> 1L
        )
      )

    println("===== DATASET AVEC GRAPHX =====")

    datasetComplet.show(10, false)

    // 12. Enregistrer le dataset final
    datasetComplet.write
      .mode("overwrite")
      .partitionBy("split")
      .parquet(
        dossier + "retention_with_graph_parquet"
      )

    println("===== FUSION GRAPHX + ML TERMINEE =====")

    interactions.unpersist()
    spark.stop()
  }
}
