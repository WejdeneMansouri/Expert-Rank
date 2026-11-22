
package expertrank

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import java.sql.Date

object RetentionDataset {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("ExpertRank - Dataset Retention")
      .getOrCreate()

    spark.conf.set("spark.sql.session.timeZone", "UTC")

    val sc = spark.sparkContext
    import spark.implicits._

    // 1. Charger les trois types d'interactions
    val a2q = SnapGraphLoader.charger(sc, "a2q")
      .map { case (src, dst, ts) =>
        ("A2Q", src, dst, ts)
      }

    val c2q = SnapGraphLoader.charger(sc, "c2q")
      .map { case (src, dst, ts) =>
        ("C2Q", src, dst, ts)
      }

    val c2a = SnapGraphLoader.charger(sc, "c2a")
      .map { case (src, dst, ts) =>
        ("C2A", src, dst, ts)
      }

    // 2. Creer le DataFrame des evenements
    val evenements = sc.union(Seq(a2q, c2q, c2a))
      .toDF("type_interaction", "src", "dst", "unix_ts")
      .withColumn(
        "jour",
        to_date(from_unixtime(col("unix_ts")))
      )
      .cache()

    println("Interactions : " + evenements.count())

    // 3. Choisir une date de reference
    // Conserver 90 jours apres cette date
    val dernierJour = evenements
      .agg(max("jour"))
      .first()
      .getDate(0)

    val cutoff = Date.valueOf(
      dernierJour.toLocalDate.minusDays(90)
    )

    val debutObservation = Date.valueOf(
      cutoff.toLocalDate.minusDays(180)
    )

    val finPrediction = Date.valueOf(
      cutoff.toLocalDate.plusDays(90)
    )

    println("Debut observation : " + debutObservation)
    println("Date de reference : " + cutoff)
    println("Fin prediction : " + finPrediction)

    // 4. Activites passees : 180 jours avant cutoff
    val passe = evenements.filter(
      col("jour") >= lit(debutObservation) &&
      col("jour") < lit(cutoff)
    )

    // 5. Activites futures : 90 jours apres cutoff
    val futur = evenements.filter(
      col("jour") >= lit(cutoff) &&
      col("jour") < lit(finPrediction)
    )

    // 6. Caracteristiques calculees UNIQUEMENT
    // sur les interactions emises dans le passe
    val features = passe
      .withColumnRenamed("src", "user_id")
      .groupBy("user_id")
      .agg(
        count("*").as("total_emis_180j"),

        countDistinct("jour")
          .as("jours_actifs_180j"),

        countDistinct("dst")
          .as("destinataires_distincts_180j"),

        sum(when(
          col("type_interaction") === "A2Q", 1L
        ).otherwise(0L)).as("a2q_180j"),

        sum(when(
          col("type_interaction") === "C2Q", 1L
        ).otherwise(0L)).as("c2q_180j"),

        sum(when(
          col("type_interaction") === "C2A", 1L
        ).otherwise(0L)).as("c2a_180j"),

        max("jour").as("derniere_activite_passee")
      )
      .withColumn(
        "recence_jours",
        datediff(
          lit(cutoff),
          col("derniere_activite_passee")
        )
      )

    // 7. Identifier ceux qui reviennent
    // dans les 90 jours suivants
    val retours = futur
      .select(col("src").as("user_id"))
      .distinct()
      .withColumn("est_revenu", lit(1))

    // 8. Creer le dataset final
    val dataset = features
      .join(retours, Seq("user_id"), "left")
      .withColumn(
        "label_retention",
        when(col("est_revenu").isNotNull, 1.0)
          .otherwise(0.0)
      )
      .drop("est_revenu")
      .withColumn("cutoff_date", lit(cutoff))

    // 9. Verifier le resultat
    println("===== DATASET RETENTION =====")

    println("Utilisateurs observes : " + dataset.count())

    dataset.groupBy("label_retention")
      .count()
      .show(false)

    dataset.show(10, false)

    // 10. Sauvegarder en Parquet et CSV
    val dossier =
      "file:///opt/expertrank/data/results/"

    dataset.write
      .mode("overwrite")
      .parquet(dossier + "retention_snapshot_parquet")

    dataset.coalesce(1)
      .write
      .mode("overwrite")
      .option("header", "true")
      .csv(dossier + "retention_snapshot_csv")

    println("===== DATASET ML SAUVEGARDE =====")

    evenements.unpersist()
    spark.stop()
  }
}
