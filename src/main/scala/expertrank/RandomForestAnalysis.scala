
package expertrank

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

import org.apache.spark.ml.Pipeline
import org.apache.spark.ml.feature.VectorAssembler
import org.apache.spark.ml.classification.RandomForestClassifier
import org.apache.spark.ml.evaluation.BinaryClassificationEvaluator

object RandomForestAnalysis {

  def main(args: Array[String]): Unit = {

    // 1. Demarrer Spark
    val spark = SparkSession.builder()
      .appName("ExpertRank - Random Forest")
      .getOrCreate()

    import spark.implicits._

    // Dossier des resultats : argument 0 (Stack Overflow) ou prototype Math Overflow par defaut
    val dossier = args.headOption
      .getOrElse("file:///opt/expertrank/data/results/")
      .stripSuffix("/") + "/"

    // 2. Charger le dataset enrichi
    val dataset = spark.read.parquet(
      dossier + "retention_with_graph_parquet"
    )

    // 3. Separation chronologique deja preparee
    val train = dataset
      .filter(col("split") === "train")
      .cache()

    val validation = dataset
      .filter(col("split") === "validation")
      .cache()

    println("===== DISTRIBUTION TRAIN =====")
    train.groupBy("label_retention").count().show()

    println("===== DISTRIBUTION VALIDATION =====")
    validation.groupBy("label_retention").count().show()

    require(
      train.select("label_retention").distinct().count() == 2,
      "Train doit contenir les deux classes"
    )

    require(
      validation.select("label_retention").distinct().count() == 2,
      "Validation doit contenir les deux classes"
    )

    // 4. Caracteristiques temporelles
    val variablesTemporelles = Array(
      "total_emis_180j",
      "jours_actifs_180j",
      "a2q_180j",
      "c2q_180j",
      "c2a_180j",
      "recence_jours"
    )

    // 5. Caracteristiques temporelles + GraphX
    val variablesAvecGraphX =
      variablesTemporelles ++ Array(
        "in_degree_past",
        "out_degree_past",
        "pagerank_past",
        "taille_cc_past"
      )

    // 6. Fonction d'entrainement et d'evaluation
    def entrainer(
        nom: String,
        colonnes: Array[String]
    ): (String, Double, Double) = {

      println("===== RANDOM FOREST : " + nom + " =====")

      // Regrouper les colonnes en un vecteur
      val assembler = new VectorAssembler()
        .setInputCols(colonnes)
        .setOutputCol("features")

      // Construire notre foret aleatoire
      val randomForest = new RandomForestClassifier()
        .setLabelCol("label_retention")
        .setFeaturesCol("features")
        .setNumTrees(60)
        .setMaxDepth(6)
        .setMinInstancesPerNode(5)
        .setSeed(42L)

      // Construire le pipeline
      val pipeline = new Pipeline()
        .setStages(Array(assembler, randomForest))

      // Apprentissage uniquement sur Train
      val modele = pipeline.fit(train)

      // Predictions sur Validation
      val predictions = modele
        .transform(validation)
        .cache()

      // Evaluation AUC-ROC
      val evaluateurROC =
        new BinaryClassificationEvaluator()
          .setLabelCol("label_retention")
          .setRawPredictionCol("rawPrediction")
          .setMetricName("areaUnderROC")

      val aucROC = evaluateurROC.evaluate(predictions)

      // Evaluation AUC-PR
      val evaluateurPR =
        new BinaryClassificationEvaluator()
          .setLabelCol("label_retention")
          .setRawPredictionCol("rawPrediction")
          .setMetricName("areaUnderPR")

      val aucPR = evaluateurPR.evaluate(predictions)

      println("AUC-ROC : " + aucROC)
      println("AUC-PR  : " + aucPR)

      // Sauvegarder les predictions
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
          dossier + "predictions_rf_" + nom
        )

      // Sauvegarder le modele
      modele.write
        .overwrite()
        .save(
          dossier + "models/rf_" + nom
        )

      predictions.unpersist()

      (nom, aucROC, aucPR)
    }

    // 7. Modele sans GraphX
    val resultatSans = entrainer(
      "sans_graphx",
      variablesTemporelles
    )

    // 8. Modele avec GraphX
    val resultatAvec = entrainer(
      "avec_graphx",
      variablesAvecGraphX
    )

    // 9. Comparaison
    val resultats = Seq(
      resultatSans,
      resultatAvec
    ).toDF(
      "modele",
      "auc_roc_validation",
      "auc_pr_validation"
    )

    println("===== COMPARAISON RANDOM FOREST =====")
    resultats.show(false)

    // 10. Enregistrer les metriques
    resultats.coalesce(1)
      .write
      .mode("overwrite")
      .option("header", "true")
      .csv(
        dossier + "random_forest_results"
      )

    println("===== RANDOM FOREST TERMINEE =====")

    train.unpersist()
    validation.unpersist()

    spark.stop()
  }
}
