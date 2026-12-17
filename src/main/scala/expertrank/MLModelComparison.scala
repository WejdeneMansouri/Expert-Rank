
package expertrank

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object MLModelComparison {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("ExpertRank - ML Model Comparison")
      .getOrCreate()

    // Dossier des resultats : argument 0 (Stack Overflow) ou prototype Math Overflow par defaut
    val dossier = args.headOption
      .getOrElse("file:///opt/expertrank/data/results/")
      .stripSuffix("/") + "/"

    // 1. Nos trois algorithmes
    val sources = Seq(
      ("Logistic Regression", "logistic_regression_results"),
      ("Random Forest", "random_forest_results"),
      ("GBT", "gbt_results")
    )

    // 2. Lire les CSV et ajouter le nom de l'algorithme
    val tableaux = sources.map {
      case (algorithme, repertoire) =>

        spark.read
          .option("header", "true")
          .option("inferSchema", "true")
          .csv(dossier + repertoire)
          .withColumn(
            "algorithme",
            lit(algorithme)
          )
          .select(
            "algorithme",
            "modele",
            "auc_roc_validation",
            "auc_pr_validation"
          )
    }

    // 3. Rassembler les six configurations
    val comparaison = tableaux.reduce(
      (a, b) => a.unionByName(b)
    )

    // 4. Classer selon AUC-ROC Validation
    val classement = comparaison
      .orderBy(
        desc("auc_roc_validation"),
        desc("auc_pr_validation")
      )

    println("===== COMPARAISON DES SIX MODELES =====")
    classement.show(false)

    // 5. Identifier le meilleur sur validation
    val meilleur = classement.first()

    println("===== MEILLEUR MODELE SUR VALIDATION =====")

    println(
      "Algorithme : " +
      meilleur.getAs[String]("algorithme")
    )

    println(
      "Configuration : " +
      meilleur.getAs[String]("modele")
    )

    println(
      "AUC-ROC : " +
      meilleur.getAs[Double]("auc_roc_validation")
    )

    println(
      "AUC-PR : " +
      meilleur.getAs[Double]("auc_pr_validation")
    )

    // 6. Enregistrer le tableau
    classement.coalesce(1)
      .write
      .mode("overwrite")
      .option("header", "true")
      .csv(
        dossier + "ml_model_comparison"
      )

    println("===== COMPARAISON ML SAUVEGARDEE =====")

    spark.stop()
  }
}
