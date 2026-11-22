
package expertrank

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object UserActivityProfiles {

  def main(args: Array[String]): Unit = {

    // 1. Demarrer Spark
    val spark = SparkSession.builder()
      .appName("ExpertRank - Profils temporels")
      .getOrCreate()

    spark.conf.set("spark.sql.session.timeZone", "UTC")

    val sc = spark.sparkContext
    import spark.implicits._

    // 2. Charger les interactions SNAP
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

    // 3. Creer le tableau des evenements
    val evenements = sc.union(Seq(a2q, c2q, c2a))
      .toDF("type_interaction", "src", "dst", "unix_ts")
      .withColumn(
        "date_evenement",
        from_unixtime(col("unix_ts")).cast("timestamp")
      )

    // 4. Activites emises par un utilisateur (SRC)
    val emises = evenements.select(
      col("src").as("user_id"),
      col("type_interaction"),
      col("date_evenement"),
      lit("SRC").as("role")
    )

    // 5. Activites recues par un utilisateur (DST)
    val recues = evenements.select(
      col("dst").as("user_id"),
      col("type_interaction"),
      col("date_evenement"),
      lit("DST").as("role")
    )

    // 6. Reunir les deux roles
    val activites = emises.unionByName(recues)

    // 7. Fonction pour compter un type et un role
    def compter(t: String, r: String) = {
      sum(
        when(
          (col("type_interaction") === t) &&
          (col("role") === r),
          1L
        ).otherwise(0L)
      )
    }

    // 8. Construire le profil de chaque utilisateur
    val profils = activites
      .groupBy("user_id")
      .agg(
        min("date_evenement").as("premiere_activite"),
        max("date_evenement").as("derniere_activite"),

        countDistinct(
          to_date(col("date_evenement"))
        ).as("jours_actifs"),

        compter("A2Q", "SRC").as("a2q_emises"),
        compter("A2Q", "DST").as("a2q_recues"),

        compter("C2Q", "SRC").as("c2q_emises"),
        compter("C2Q", "DST").as("c2q_recues"),

        compter("C2A", "SRC").as("c2a_emises"),
        compter("C2A", "DST").as("c2a_recues")
      )
      .withColumn(
        "total_emis",
        col("a2q_emises") +
        col("c2q_emises") +
        col("c2a_emises")
      )
      .withColumn(
        "total_recus",
        col("a2q_recues") +
        col("c2q_recues") +
        col("c2a_recues")
      )

    // 9. Afficher les resultats
    println("===== PROFILS TEMPORELS =====")

    println(
      "Nombre d'utilisateurs : " + profils.count()
    )

    profils.orderBy(desc("total_emis"))
      .show(20, false)

    // 10. Enregistrer en CSV pour le rapport
    val dossier =
      "file:///opt/expertrank/data/results/"

    profils.coalesce(1)
      .write
      .mode("overwrite")
      .option("header", "true")
      .csv(dossier + "user_activity_profiles")

    // 11. Enregistrer aussi en Parquet pour Spark ML
    profils.write
      .mode("overwrite")
      .parquet(dossier + "user_activity_profiles_parquet")

    println("===== PROFILS SAUVEGARDES =====")

    spark.stop()
  }
}
