
package expertrank

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

import org.apache.spark.ml.Pipeline
import org.apache.spark.ml.feature.VectorAssembler
import org.apache.spark.ml.feature.StandardScaler
import org.apache.spark.ml.classification.LogisticRegression
import org.apache.spark.ml.evaluation.BinaryClassificationEvaluator

object LogisticRegressionAnalysis {

  def main(args: Array[String]): Unit = {

    // 1. Demarrer Spark
    val spark = SparkSession.builder()
      .appName("ExpertRank - Logistic Regression")
      .getOrCreate()

    import spark.implicits._

    // Dossier des resultats : argument 0 (Stack Overflow) ou prototype Math Overflow par defaut
    val dossier = args.headOption
      .getOrElse("file:///opt/expertrank/data/results/")
      .stripSuffix("/") + "/"

    // 2. Charger notre dataset enrichi avec GraphX
    val dataset = spark.read.parquet(
      dossier + "retention_with_graph_parquet"
    )

    // 3. Separer Train et Validation
    val train = dataset
      .filter(col("split") === "train")
      .cache()

    val validation = dataset
      .filter(col("split") === "validation")
      .cache()

    println("===== DISTRIBUTION DES LABELS =====")

    println("TRAIN :")
    train.groupBy("label_retention").count().show()

    println("VALIDATION :")
    validation.groupBy("label_retention").count().show()

    // Les deux classes doivent etre presentes
    require(
      train.select("label_retention").distinct().count() == 2,
      "Train doit contenir les labels 0 et 1"
    )

    require(
      validation.select("label_retention").distinct().count() == 2,
      "Validation doit contenir les labels 0 et 1"
    )

    // 4. Variables du modele sans GraphX
    val variablesTemporelles = Array(
      "total_emis_180j",
      "jours_actifs_180j",
      "a2q_180j",
      "c2q_180j",
      "c2a_180j",
      "recence_jours"
    )

    // 5. Ajouter les caracteristiques GraphX
    val variablesAvecGraphX = variablesTemporelles ++ Array(
      "in_degree_past",
      "out_degree_past",
      "pagerank_past",
      "taille_cc_past"
    )

    // 6. Fonction pour entrainer et evaluer un modele
    def entrainer(
        nom: String,
        colonnes: Array[String]
    ): (String, Double, Double) = {

      println("===== MODELE : " + nom + " =====")

      // Transformer les colonnes en vecteur
      val assembler = new VectorAssembler()
        .setInputCols(colonnes)
        .setOutputCol("features_raw")

      // Standardiser les valeurs numeriques
      val scaler = new StandardScaler()
        .setInputCol("features_raw")
        .setOutputCol("features")
        .setWithMean(false)
        .setWithStd(true)

      // Algorithme de regression logistique
      val regression = new LogisticRegression()
        .setLabelCol("label_retention")
        .setFeaturesCol("features")
        .setMaxIter(100)
        .setRegParam(0.01)

      // Construire le pipeline Spark ML
      val pipeline = new Pipeline()
        .setStages(
          Array(assembler, scaler, regression)
        )

      // Apprentissage uniquement sur TRAIN
      val modele = pipeline.fit(train)

      // Predictions uniquement sur VALIDATION
      val predictions = modele
        .transform(validation)
        .cache()

      // Mesurer AUC-ROC
      val evaluationROC =
        new BinaryClassificationEvaluator()
          .setLabelCol("label_retention")
          .setRawPredictionCol("rawPrediction")
          .setMetricName("areaUnderROC")

      val aucROC = evaluationROC.evaluate(predictions)

      // Mesurer AUC-PR
      val evaluationPR =
        new BinaryClassificationEvaluator()
          .setLabelCol("label_retention")
          .setRawPredictionCol("rawPrediction")
          .setMetricName("areaUnderPR")

      val aucPR = evaluationPR.evaluate(predictions)

      println("AUC-ROC : " + aucROC)
      println("AUC-PR  : " + aucPR)

      // Sauvegarder les predictions de validation
      predictions.select(
        "cutoff_date",
        "user_id",
        "label_retention",
        "probability",
        "prediction"
      )
        .write
        .mode("overwrite")
        .parquet(
          dossier + "predictions_logreg_" + nom
        )

      // Sauvegarder le modele entraine
      modele.write
        .overwrite()
        .save(
          dossier + "models/logreg_" + nom
        )

      predictions.unpersist()

      (nom, aucROC, aucPR)
    }

    // 7. Entrainement sans GraphX
    val resultatSans = entrainer(
      "sans_graphx",
      variablesTemporelles
    )

    // 8. Entrainement avec GraphX
    val resultatAvec = entrainer(
      "avec_graphx",
      variablesAvecGraphX
    )

    // 9. Comparer les deux modeles
    val resultats = Seq(
      resultatSans,
      resultatAvec
    ).toDF(
      "modele",
      "auc_roc_validation",
      "auc_pr_validation"
    )

    println("===== COMPARAISON LOGISTIC REGRESSION =====")

    resultats.show(false)

    // 10. Sauvegarder les metriques
    resultats.coalesce(1)
      .write
      .mode("overwrite")
      .option("header", "true")
      .csv(
        dossier + "logistic_regression_results"
      )

    println("===== MODELES ET RESULTATS SAUVEGARDES =====")

    train.unpersist()
    validation.unpersist()

    spark.stop()
  }
}
