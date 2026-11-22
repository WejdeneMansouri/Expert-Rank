
package expertrank

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import java.sql.Date
import java.time.LocalDate

object RetentionChronological {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("ExpertRank - Retention Chronologique")
      .getOrCreate()

    spark.conf.set("spark.sql.session.timeZone", "UTC")

    val sc = spark.sparkContext
    import spark.implicits._

    val dossier =
      "file:///opt/expertrank/data/results/"

    // 1. Charger les interactions
    val a2q = SnapGraphLoader.charger(sc, "a2q")
      .map { case (src, dst, ts) => ("A2Q", src, dst, ts) }

    val c2q = SnapGraphLoader.charger(sc, "c2q")
      .map { case (src, dst, ts) => ("C2Q", src, dst, ts) }

    val c2a = SnapGraphLoader.charger(sc, "c2a")
      .map { case (src, dst, ts) => ("C2A", src, dst, ts) }

    val evenements = sc.union(Seq(a2q, c2q, c2a))
      .toDF("type_interaction", "src", "dst", "unix_ts")
      .withColumn(
        "jour",
        to_date(from_unixtime(col("unix_ts")))
      )
      .cache()

    // 2. Identifier la periode disponible
    val bornes = evenements.agg(
      min("jour").as("debut"),
      max("jour").as("fin")
    ).first()

    val premiereDate =
      bornes.getAs[Date]("debut").toLocalDate

    val derniereDate =
      bornes.getAs[Date]("fin").toLocalDate

    println("Premiere date : " + premiereDate)
    println("Derniere date : " + derniereDate)

    // 3. Creer des dates de reference tous les 90 jours
    // Il faut 180 jours avant et 90 jours apres
    val premierCutoff = premiereDate.plusDays(180)
    val dernierCutoff = derniereDate.minusDays(90)

    val dates = Iterator
      .iterate(premierCutoff)(_.plusDays(90))
      .takeWhile(d => !d.isAfter(dernierCutoff))
      .toSeq

    require(
      dates.size >= 5,
      "Historique insuffisant pour creer train, validation et test"
    )

    val finTrain = (dates.size * 0.60).toInt
    val finValidation = (dates.size * 0.80).toInt

    // 4. Associer les dates a train, validation et test
    val calendrier = dates.zipWithIndex.map {
      case (date, index) =>

        val split =
          if (index < finTrain) "train"
          else if (index < finValidation) "validation"
          else "test"

        (date.toString, split)
    }
      .toDF("date_texte", "split")
      .withColumn(
        "cutoff_date",
        to_date(col("date_texte"))
      )
      .drop("date_texte")

    println("===== DATES DE REFERENCE =====")
    calendrier.orderBy("cutoff_date").show(50, false)

    // 5. Construire les observations du PASSE
    // Uniquement 180 jours avant chaque cutoff
    val passe = evenements
      .crossJoin(broadcast(calendrier))
      .filter(
        col("jour") >= date_sub(col("cutoff_date"), 180) &&
        col("jour") < col("cutoff_date")
      )

    // 6. Calculer les caracteristiques temporelles
    // Un utilisateur est observe lorsqu'il publie (SRC)
    val features = passe
      .groupBy("cutoff_date", "split", "src")
      .agg(
        count("*").as("total_emis_180j"),

        countDistinct("jour")
          .as("jours_actifs_180j"),

        sum(
          when(col("type_interaction") === "A2Q", 1L)
            .otherwise(0L)
        ).as("a2q_180j"),

        sum(
          when(col("type_interaction") === "C2Q", 1L)
            .otherwise(0L)
        ).as("c2q_180j"),

        sum(
          when(col("type_interaction") === "C2A", 1L)
            .otherwise(0L)
        ).as("c2a_180j"),

        max("jour").as("derniere_activite_passee")
      )
      .withColumnRenamed("src", "user_id")
      .withColumn(
        "recence_jours",
        datediff(
          col("cutoff_date"),
          col("derniere_activite_passee")
        )
      )

    // 7. Construire les labels du FUTUR
    // Un retour = au moins une interaction emise
    // dans les 90 jours suivants
    val futur = evenements
      .crossJoin(
        broadcast(calendrier.select("cutoff_date"))
      )
      .filter(
        col("jour") >= col("cutoff_date") &&
        col("jour") < date_add(col("cutoff_date"), 90)
      )
      .select(
        col("cutoff_date"),
        col("src").as("user_id")
      )
      .distinct()
      .withColumn("label_retention", lit(1.0))

    // 8. Associer les features et les labels
    val dataset = features
      .join(
        futur,
        Seq("cutoff_date", "user_id"),
        "left"
      )
      .withColumn(
        "label_retention",
        coalesce(col("label_retention"), lit(0.0))
      )

    // 9. Verifier la repartition
    println("===== REPARTITION TRAIN / VALIDATION / TEST =====")

    val resume = dataset
      .groupBy("split")
      .agg(
        count("*").as("nb_exemples"),
        sum("label_retention").as("nb_retours"),
        avg("label_retention").as("taux_retention")
      )

    resume.show(false)

    println("===== EXEMPLES DU DATASET =====")
    dataset.show(10, false)

    // 10. Sauvegarder les donnees pour Spark ML
    dataset.write
      .mode("overwrite")
      .partitionBy("split")
      .parquet(dossier + "retention_chrono_parquet")

    // Sauvegarder le resume pour le rapport
    resume.coalesce(1)
      .write
      .mode("overwrite")
      .option("header", "true")
      .csv(dossier + "retention_chrono_summary")

    println("===== DATASET CHRONOLOGIQUE SAUVEGARDE =====")

    evenements.unpersist()
    spark.stop()
  }
}
