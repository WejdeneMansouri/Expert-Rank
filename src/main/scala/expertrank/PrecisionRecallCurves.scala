
package expertrank

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.ml.functions.vector_to_array
import org.apache.spark.mllib.evaluation.BinaryClassificationMetrics

object PrecisionRecallCurves {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("ExpertRank - Precision Recall Curves")
      .getOrCreate()

    import spark.implicits._

    // Dossier des resultats : argument 0 (Stack Overflow) ou prototype Math Overflow par defaut
    val dossier = args.headOption
      .getOrElse("file:///opt/expertrank/data/results/")
      .stripSuffix("/") + "/"

    // 1. Les six modeles deja entraines
    val modeles = Seq(
      ("Logistic Regression", "sans_graphx",
        "predictions_logreg_sans_graphx"),

      ("Logistic Regression", "avec_graphx",
        "predictions_logreg_avec_graphx"),

      ("Random Forest", "sans_graphx",
        "predictions_rf_sans_graphx"),

      ("Random Forest", "avec_graphx",
        "predictions_rf_avec_graphx"),

      ("GBT", "sans_graphx",
        "predictions_gbt_sans_graphx"),

      ("GBT", "avec_graphx",
        "predictions_gbt_avec_graphx")
    )

    // 2. Construire une courbe pour chaque modele
    val courbes = modeles.map {
      case (algorithme, configuration, chemin) =>

        println(
          "===== COURBE : " +
          algorithme + " / " + configuration + " ====="
        )

        // Charger les predictions sur Validation
        val predictions = spark.read.parquet(
          dossier + chemin
        )

        // Extraire la probabilite de la classe 1
        val scores = predictions
          .withColumn(
            "probabilites",
            vector_to_array(col("probability"))
          )
          .select(
            col("probabilites").getItem(1)
              .cast("double").as("score"),
            col("label_retention")
              .cast("double").as("label")
          )

        // Convertir en RDD (score, vraie classe)
        val scoresEtLabels = scores.rdd.map { ligne =>
          (
            ligne.getDouble(0),
            ligne.getDouble(1)
          )
        }

        // Calculer la courbe precision-rappel
        // 100 groupes de seuils pour limiter sa taille
        val metriques =
          new BinaryClassificationMetrics(
            scoresEtLabels,
            100
          )

        val courbe = metriques.pr()
          .toDF("rappel", "precision")
          .withColumn(
            "algorithme",
            lit(algorithme)
          )
          .withColumn(
            "configuration",
            lit(configuration)
          )
          .select(
            "algorithme",
            "configuration",
            "rappel",
            "precision"
          )

        courbe
    }

    // 3. Reunir toutes les courbes
    val tableau = courbes.reduce(
      (a, b) => a.unionByName(b)
    ).cache()

    println("===== POINTS DES COURBES =====")

    tableau.show(30, false)

    println("===== NOMBRE DE POINTS PAR MODELE =====")

    tableau.groupBy(
      "algorithme",
      "configuration"
    ).count().show(false)

    // 4. Sauvegarder pour les graphiques
    tableau.coalesce(1)
      .write
      .mode("overwrite")
      .option("header", "true")
      .csv(
        dossier + "precision_recall_curves"
      )

    println("===== COURBES SAUVEGARDEES =====")

    tableau.unpersist()
    spark.stop()
  }
}
