
package expertrank

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object StackOverflowPreparation {

  def main(args: Array[String]): Unit = {

    // 1. Demarrer Spark
    val spark = SparkSession.builder()
      .appName("ExpertRank - StackOverflow Preparation")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    spark.conf.set(
      "spark.sql.session.timeZone", "UTC"
    )

    // Limiter la taille des partitions de lecture
    spark.conf.set(
      "spark.sql.files.maxPartitionBytes",
      "33554432"
    )

    spark.conf.set(
      "spark.sql.shuffle.partitions", "64"
    )

    val entree =
      "file:///opt/expertrank/data/raw/stackoverflow_parts"

    val sortie =
      "file:///opt/expertrank/data/raw/stackoverflow_parquet"

    // 2. Les trois types d'interactions
    val types = Seq("a2q", "c2q", "c2a")

    // 3. Lire les fichiers TXT
    val tableaux = types.map { t =>

      println("Preparation du reseau : " + t)

      spark.read
        .text(entree + "/" + t + "/part_*.txt")
        .withColumn(
          "colonnes",
          split(trim(col("value")), "\\s+")
        )
        .select(
          col("colonnes").getItem(0)
            .cast("long").as("src"),

          col("colonnes").getItem(1)
            .cast("long").as("dst"),

          col("colonnes").getItem(2)
            .cast("long").as("unix_ts"),

          lit(t.toUpperCase)
            .as("type_interaction")
        )
    }

    // 4. Reunir les trois types
    val evenements = tableaux.reduce(
      (a, b) => a.unionByName(b)
    )

    println("===== SCHEMA DES DONNEES =====")
    evenements.printSchema()

    println("Partitions de lecture : " +
      evenements.rdd.getNumPartitions)

    // 5. Convertir en Parquet
    println("===== CONVERSION EN PARQUET =====")

    evenements.write
      .mode("errorifexists")
      .option("compression", "snappy")
      .partitionBy("type_interaction")
      .parquet(sortie)

    println("===== CONVERSION TERMINEE =====")

    // 6. Relire les donnees Parquet
    val parquet = spark.read.parquet(sortie)

    // 7. Verifier les nombres d'interactions
    val statistiques = parquet
      .groupBy("type_interaction")
      .agg(
        count("*").as("nb_interactions"),

        sum(
          when(
            col("src").isNull ||
            col("dst").isNull ||
            col("unix_ts").isNull,
            1L
          ).otherwise(0L)
        ).as("nb_invalides")
      )

    println("===== VALIDATION PARQUET =====")
    statistiques.show(false)

    val attendus = Map(
      "A2Q" -> 17823525L,
      "C2Q" -> 20268151L,
      "C2A" -> 25405374L
    )

    val lignes = statistiques.collect()

    val observes = lignes.map { ligne =>
      (
        ligne.getAs[String]("type_interaction"),
        ligne.getAs[Long]("nb_interactions")
      )
    }.toMap

    require(
      observes == attendus,
      "Nombre d'interactions incorrect"
    )

    require(
      lignes.forall(
        _.getAs[Long]("nb_invalides") == 0L
      ),
      "Des lignes invalides ont ete detectees"
    )

    val total = observes.values.sum

    println("Total interactions : " + total)

    println("===== EXEMPLE DES DONNEES =====")
    parquet.show(10, false)

    println("===== PREPARATION PARQUET REUSSIE =====")

    spark.stop()
  }
}
