
package expertrank

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

import org.apache.spark.ml.Pipeline
import org.apache.spark.ml.feature.VectorAssembler
import org.apache.spark.ml.classification.GBTClassifier
import org.apache.spark.ml.evaluation.BinaryClassificationEvaluator

object GBTAnalysis {

  def main(args: Array[String]): Unit = {

    // 1. Demarrer Spark
    val spark = SparkSession.builder()
      .appName("ExpertRank - Gradient Boosted Trees")
      .getOrCreate()

    import spark.implicits._

    // Dossier des resultats : argument 0 (Stack Overflow) ou prototype Math Overflow par defaut
    val dossier = args.headOption
      .getOrElse("file:///opt/expertrank/data/results/")
      .stripSuffix("/") + "/"

    // 2. Charger le dataset avec GraphX
    val dataset = spark.read.parquet(
      dossier + "retention_with_graph_parquet"
    )

    // 3. Utiliser les splits chronologiques
    val train = dataset
      .filter(col("split") === "train")
      .cache()

    val validation = dataset
      .filter(col("split") === "validation")
      .cache()

    println("===== TRAIN =====")
    train.groupBy("label_retention").count().show()

    println("===== VALIDATION =====")
    validation.groupBy("label_retention").count().show()

    require(
      train.select("label_retention").distinct().count() == 2,
      "Train doit contenir les labels 0 et 1"
    )

    require(
      validation.select("label_retention").distinct().count() == 2,
      "Validation doit contenir les labels 0 et 1"
    )

    // 4. Variables temporelles
    val variablesTemporelles = Array(
      "total_emis_180j",
      "jours_actifs_180j",
      "a2q_180j",
      "c2q_180j",
      "c2a_180j",
      "recence_jours"
    )

    // 5. Ajouter les variables GraphX
    val variablesAvecGraphX =
      variablesTemporelles ++ Array(
        "in_degree_past",
        "out_degree_past",
        "pagerank_past",
        "taille_cc_past"
      )

    // 6. Fonction d'entrainement
    def entrainer(
        nom: String,
        colonnes: Array[String]
    ): (String, Double, Double) = {

      println("===== GBT : " + nom + " =====")

      val assembler = new VectorAssembler()
        .setInputCols(colonnes)
        .setOutputCol("features")

      // Gradient-Boosted Trees
      val gbt = new GBTClassifier()
        .setLabelCol("label_retention")
        .setFeaturesCol("features")
        .setMaxIter(40)
        .setMaxDepth(5)
        .setStepSize(0.1)
        .setMinInstancesPerNode(5)
        .setSeed(42L)

      // Pipeline de Machine Learning
      val pipeline = new Pipeline()
        .setStages(Array(assembler, gbt))

      // Entrainement sur TRAIN uniquement
      val modele = pipeline.fit(train)

      // Predictions sur VALIDATION uniquement
      val predictions = modele
        .transform(validation)
        .cache()

      // AUC-ROC
      val evalROC =
        new BinaryClassificationEvaluator()
          .setLabelCol("label_retention")
          .setRawPredictionCol("rawPrediction")
          .setMetricName("areaUnderROC")

      val aucROC = evalROC.evaluate(predictions)

      // AUC-PR
      val evalPR =
        new BinaryClassificationEvaluator()
          .setLabelCol("label_retention")
          .setRawPredictionCol("rawPrediction")
          .setMetricName("areaUnderPR")

      val aucPR = evalPR.evaluate(predictions)

      println("AUC-ROC : " + aucROC)
      println("AUC-PR  : " + aucPR)

      // 7. Enregistrer les predictions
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
          dossier + "predictions_gbt_" + nom
        )

      // 8. Enregistrer le modele
      modele.write
        .overwrite()
        .save(
          dossier + "models/gbt_" + nom
        )

      predictions.unpersist()

      (nom, aucROC, aucPR)
    }

    // 9. Modele sans GraphX
    val resultatSans = entrainer(
      "sans_graphx",
      variablesTemporelles
    )

    // 10. Modele avec GraphX
    val resultatAvec = entrainer(
      "avec_graphx",
      variablesAvecGraphX
    )

    // 11. Tableau comparatif
    val resultats = Seq(
      resultatSans,
      resultatAvec
    ).toDF(
      "modele",
      "auc_roc_validation",
      "auc_pr_validation"
    )

    println("===== COMPARAISON GRADIENT BOOSTED TREES =====")
    resultats.show(false)

    // 12. Sauvegarder les resultats
    resultats.coalesce(1)
      .write
      .mode("overwrite")
      .option("header", "true")
      .csv(
        dossier + "gbt_results"
      )

    println("===== GBT TERMINE =====")

    train.unpersist()
    validation.unpersist()

    spark.stop()
  }
}
