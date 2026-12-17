
package expertrank

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

import org.apache.spark.ml.PipelineModel
import org.apache.spark.ml.evaluation.BinaryClassificationEvaluator
import org.apache.spark.ml.functions.vector_to_array

object FinalModelEvaluation {

  def main(args: Array[String]): Unit = {

    // 1. Demarrer Spark
    val spark = SparkSession.builder()
      .appName("ExpertRank - Final Test Evaluation")
      .getOrCreate()

    import spark.implicits._

    // Dossier des resultats : argument 0 (Stack Overflow) ou prototype Math Overflow par defaut
    val dossier = args.headOption
      .getOrElse("file:///opt/expertrank/data/results/")
      .stripSuffix("/") + "/"

    // 2. Charger UNIQUEMENT le jeu TEST
    val test = spark.read.parquet(
      dossier + "retention_with_graph_parquet"
    )
      .filter(col("split") === "test")
      .cache()

    println("===== DATASET TEST =====")

    println("Nombre d'exemples : " + test.count())

    test.groupBy("label_retention").count().show(false)

    require(
      test.select("label_retention").distinct().count() == 2,
      "Le jeu Test doit contenir les classes 0 et 1"
    )

    // 3. Charger le meilleur modele deja entraine
    // Aucun nouvel entrainement ici
    val modele = PipelineModel.load(
      dossier + "models/gbt_avec_graphx"
    )

    println("===== MODELE GBT + GRAPHX CHARGE =====")

    // 4. Predire sur TEST
    val predictions = modele
      .transform(test)
      .cache()

    // 5. Calculer AUC-ROC
    val evalROC = new BinaryClassificationEvaluator()
      .setLabelCol("label_retention")
      .setRawPredictionCol("rawPrediction")
      .setMetricName("areaUnderROC")

    val aucROC = evalROC.evaluate(predictions)

    // 6. Calculer AUC-PR
    val evalPR = new BinaryClassificationEvaluator()
      .setLabelCol("label_retention")
      .setRawPredictionCol("rawPrediction")
      .setMetricName("areaUnderPR")

    val aucPR = evalPR.evaluate(predictions)

    // 7. Calculer la matrice de confusion
    val confusion = predictions.agg(
      sum(when(
        col("label_retention") === 1.0 &&
        col("prediction") === 1.0, 1L
      ).otherwise(0L)).as("TP"),

      sum(when(
        col("label_retention") === 0.0 &&
        col("prediction") === 1.0, 1L
      ).otherwise(0L)).as("FP"),

      sum(when(
        col("label_retention") === 0.0 &&
        col("prediction") === 0.0, 1L
      ).otherwise(0L)).as("TN"),

      sum(when(
        col("label_retention") === 1.0 &&
        col("prediction") === 0.0, 1L
      ).otherwise(0L)).as("FN")
    ).first()

    val tp = confusion.getAs[Long]("TP")
    val fp = confusion.getAs[Long]("FP")
    val tn = confusion.getAs[Long]("TN")
    val fn = confusion.getAs[Long]("FN")

    // 8. Precision, rappel et F1
    val precision =
      if (tp + fp > 0L)
        tp.toDouble / (tp + fp)
      else 0.0

    val rappel =
      if (tp + fn > 0L)
        tp.toDouble / (tp + fn)
      else 0.0

    val f1 =
      if (precision + rappel > 0.0)
        2.0 * precision * rappel / (precision + rappel)
      else 0.0

    // 9. Afficher les performances finales
    println("===== RESULTATS FINAUX SUR TEST =====")

    println("Modele : GBT avec GraphX")
    println("AUC-ROC : " + aucROC)
    println("AUC-PR : " + aucPR)
    println("Precision : " + precision)
    println("Rappel : " + rappel)
    println("F1-score : " + f1)

    println("===== MATRICE DE CONFUSION =====")
    println("TP : " + tp)
    println("FP : " + fp)
    println("TN : " + tn)
    println("FN : " + fn)

    // 10. Sauvegarder les metriques
    val resultats = Seq(
      (
        "GBT",
        "avec_graphx",
        aucROC,
        aucPR,
        precision,
        rappel,
        f1,
        tp,
        fp,
        tn,
        fn
      )
    ).toDF(
      "algorithme",
      "configuration",
      "auc_roc_test",
      "auc_pr_test",
      "precision_test",
      "rappel_test",
      "f1_test",
      "TP",
      "FP",
      "TN",
      "FN"
    )

    resultats.coalesce(1)
      .write
      .mode("overwrite")
      .option("header", "true")
      .csv(dossier + "final_test_metrics")

    // 11. Sauvegarder les predictions
    predictions.select(
      "cutoff_date",
      "user_id",
      "label_retention",
      "prediction",
      "probability"
    )
      .write
      .mode("overwrite")
      .parquet(dossier + "final_test_predictions")

    println("===== EVALUATION FINALE SAUVEGARDEE =====")

    predictions.unpersist()
    test.unpersist()

    spark.stop()
  }
}
