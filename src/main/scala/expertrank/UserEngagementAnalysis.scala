
package expertrank

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object UserEngagementAnalysis {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("ExpertRank - Engagement et reciprocite")
      .getOrCreate()

    val sc = spark.sparkContext
    import spark.implicits._

    val dossier = "file:///opt/expertrank/data/results/"

    // PARTIE 1 : UTILISATEURS OCCASIONNELS

    println("===== UTILISATEURS OCCASIONNELS =====")

    // Reutiliser les profils deja calcules
    val profils = spark.read.parquet(
      dossier + "user_activity_profiles_parquet"
    )

    val nbUtilisateurs = profils.count()

    // Definition : actif exactement un jour
    val nbOccasionnels = profils
      .filter(col("jours_actifs") === 1L)
      .count()

    val pourcentageOccasionnels =
      if (nbUtilisateurs > 0L)
        100.0 * nbOccasionnels / nbUtilisateurs
      else
        0.0

    println("Utilisateurs : " + nbUtilisateurs)
    println("Occasionnels : " + nbOccasionnels)
    println("Pourcentage : " + pourcentageOccasionnels)

    val tableauOccasionnels = Seq(
      (
        nbUtilisateurs,
        nbOccasionnels,
        pourcentageOccasionnels
      )
    ).toDF(
      "nb_utilisateurs",
      "nb_occasionnels",
      "pourcentage_occasionnels"
    )

    tableauOccasionnels.write
      .mode("overwrite")
      .option("header", "true")
      .csv(dossier + "occasional_users")


    // PARTIE 2 : RECIPROCITE DES RELATIONS

    println("===== RECIPROCITE =====")

    val a2q = SnapGraphLoader.charger(sc, "a2q")
    val c2q = SnapGraphLoader.charger(sc, "c2q")
    val c2a = SnapGraphLoader.charger(sc, "c2a")

    val globales = a2q.union(c2q).union(c2a)

    val reseaux = Seq(
      ("A2Q", a2q),
      ("C2Q", c2q),
      ("C2A", c2a),
      ("GLOBAL", globales)
    )

    val resultats = reseaux.map {
      case (nom, interactions) =>

        // Garder les relations orientees distinctes
        // Exclure les auto-relations SRC = DST
        val liens = interactions
          .map { case (src, dst, ts) => (src, dst) }
          .filter { case (src, dst) => src != dst }
          .distinct()
          .toDF("src", "dst")

        // Regrouper A -> B et B -> A dans la meme paire
        val paires = liens
          .groupBy(
            least(col("src"), col("dst")).as("user_a"),
            greatest(col("src"), col("dst")).as("user_b")
          )
          .agg(
            count("*").as("nb_sens")
          )

        // Une paire avec deux sens est reciproque
        val statistiques = paires.agg(
          coalesce(
            sum(col("nb_sens")),
            lit(0L)
          ).as("nb_relations"),

          coalesce(
            sum(
              when(col("nb_sens") === 2L, 2L)
                .otherwise(0L)
            ),
            lit(0L)
          ).as("nb_relations_reciproques")
        ).first()

        val nbRelations =
          statistiques.getAs[Long]("nb_relations")

        val nbReciproques =
          statistiques.getAs[Long]("nb_relations_reciproques")

        val taux =
          if (nbRelations > 0L)
            100.0 * nbReciproques / nbRelations
          else
            0.0

        println("Reseau : " + nom)
        println("Relations : " + nbRelations)
        println("Relations reciproques : " + nbReciproques)
        println("Taux (%) : " + taux)

        (
          nom,
          nbRelations,
          nbReciproques,
          taux
        )
    }

    val tableauReciprocite = resultats.toDF(
      "reseau",
      "nb_relations",
      "nb_relations_reciproques",
      "taux_reciprocite_pct"
    )

    println("===== TABLEAU RECIPROCITE =====")
    tableauReciprocite.show(false)

    tableauReciprocite.coalesce(1)
      .write
      .mode("overwrite")
      .option("header", "true")
      .csv(dossier + "reciprocity")

    println("===== EXPORTS TERMINES =====")

    spark.stop()
  }
}
