
package expertrank

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.sql.streaming.Trigger

object StreamingExperts {

  def main(args: Array[String]): Unit = {

    // 1. Demarrer Spark
    val spark = SparkSession.builder()
      .appName("ExpertRank - Streaming Experts")
      .getOrCreate()

    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.sparkContext.setLogLevel("WARN")

    val entree =
      "/opt/expertrank/data/streaming/input"

    val checkpoint =
      "/opt/expertrank/data/streaming/checkpoint"

    val sortie =
      "/opt/expertrank/data/results/streaming_experts"

    // 2. Definir le format des interactions SNAP
    val schema = new StructType()
      .add("src", LongType)
      .add("dst", LongType)
      .add("unix_ts", LongType)

    // 3. Lire les fichiers CSV au fur et a mesure
    val flux = spark.readStream
      .schema(schema)
      .option("header", "false")
      .option("maxFilesPerTrigger", 1)
      .csv(entree)

    // 4. Utiliser le timestamp reel de l'evenement
    val reponses = flux
      .filter(
        col("src").isNotNull &&
        col("dst").isNotNull &&
        col("unix_ts").isNotNull
      )
      .withColumn(
        "event_time",
        to_timestamp(from_unixtime(col("unix_ts")))
      )

    // 5. Compter les reponses recues par utilisateur
    // Fenetre de 28 jours, glissement de 7 jours
    val compteurs = reponses
      .groupBy(
        window(
          col("event_time"),
          "28 days",
          "7 days"
        ),
        col("dst").as("user_id")
      )
      .agg(
        count("*").as("nb_reponses_recues")
      )

    // 6. Afficher un classement apres chaque microbatch
    val requete = compteurs.writeStream
      .outputMode("complete")
      .option("checkpointLocation", checkpoint)
      .trigger(Trigger.ProcessingTime("5 seconds"))
      .foreachBatch {
        (batch: DataFrame, batchId: Long) =>

          if (!batch.isEmpty) {

            // Trouver la fenetre la plus recente
            val derniereFenetre = batch
              .agg(
                max(col("window.start")).as("debut")
              )
              .first()
              .getTimestamp(0)

            // Calculer le Top 10 pour cette fenetre
            val top10 = batch
              .filter(
                col("window.start") === lit(derniereFenetre)
              )
              .orderBy(
                desc("nb_reponses_recues"),
                asc("user_id")
              )
              .limit(10)

            println(
              "===== MICRO-BATCH " + batchId + " ====="
            )

            println(
              "Fenetre la plus recente : " +
              derniereFenetre
            )

            top10.show(false)

            // 7. Sauvegarder ce classement
            top10.select(
              col("user_id"),
              col("nb_reponses_recues"),
              col("window.start").as("debut_fenetre"),
              col("window.end").as("fin_fenetre")
            )
              .coalesce(1)
              .write
              .mode("overwrite")
              .option("header", "true")
              .csv(
                sortie + "/batch_" + batchId
              )
          }
      }
      .start()

    println("===== STREAMING EXPERTRANK DEMARRE =====")

    // Rester actif pour recevoir les nouveaux fichiers
    requete.awaitTermination()
  }
}
