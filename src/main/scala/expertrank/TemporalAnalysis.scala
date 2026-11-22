
package expertrank

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object TemporalAnalysis {

  def main(args: Array[String]): Unit = {

    // 1. Demarrer Spark
    val spark = SparkSession.builder()
      .appName("ExpertRank - Analyse temporelle")
      .getOrCreate()

    // Utiliser UTC pour interpreter les timestamps UNIX
    spark.conf.set("spark.sql.session.timeZone", "UTC")

    val sc = spark.sparkContext
    import spark.implicits._

    // 2. Charger les trois types d'interactions
    val a2q = SnapGraphLoader.charger(sc, "a2q")
      .map { case (src, dst, ts) => ("A2Q", src, dst, ts) }

    val c2q = SnapGraphLoader.charger(sc, "c2q")
      .map { case (src, dst, ts) => ("C2Q", src, dst, ts) }

    val c2a = SnapGraphLoader.charger(sc, "c2a")
      .map { case (src, dst, ts) => ("C2A", src, dst, ts) }

    // 3. Construire un DataFrame Spark SQL
    val evenements = sc.union(Seq(a2q, c2q, c2a))
      .toDF("type_interaction", "src", "dst", "unix_ts")
      .withColumn(
        "date_evenement",
        from_unixtime(col("unix_ts")).cast("timestamp")
      )
      .cache()

    println("===== NOMBRE TOTAL D'INTERACTIONS =====")
    println(evenements.count())

    println("===== EXEMPLE D'INTERACTIONS =====")
    evenements.show(5, false)

    // 4. Analyse mensuelle par type
    val interactionsMensuelles = evenements
      .withColumn(
        "mois",
        date_format(col("date_evenement"), "yyyy-MM")
      )
      .groupBy("mois", "type_interaction")
      .agg(count("*").as("nb_interactions"))
      .orderBy("mois", "type_interaction")

    println("===== INTERACTIONS PAR MOIS =====")
    interactionsMensuelles.show(30, false)

    // 5. Identifier les utilisateurs actifs
    // Un utilisateur est actif s'il est SRC ou DST
    val utilisateursSrc = evenements.select(
      col("type_interaction"),
      col("src").as("user_id"),
      col("date_evenement")
    )

    val utilisateursDst = evenements.select(
      col("type_interaction"),
      col("dst").as("user_id"),
      col("date_evenement")
    )

    val activites = utilisateursSrc.unionByName(utilisateursDst)

    // Ajouter une vue globale sans supprimer les types
    val activitesGlobales = activites
      .withColumn("type_interaction", lit("GLOBAL"))

    // 6. Utilisateurs distincts par trimestre
    val utilisateursTrimestriels = activites
      .unionByName(activitesGlobales)
      .withColumn(
        "trimestre",
        concat(
          year(col("date_evenement")),
          lit("-T"),
          quarter(col("date_evenement"))
        )
      )
      .groupBy("trimestre", "type_interaction")
      .agg(
        countDistinct("user_id")
          .as("nb_utilisateurs_actifs")
      )
      .orderBy("trimestre", "type_interaction")

    println("===== UTILISATEURS ACTIFS PAR TRIMESTRE =====")
    utilisateursTrimestriels.show(40, false)

    // 7. Sauvegarder les resultats
    val dossier =
      "file:///opt/expertrank/data/results/"

    interactionsMensuelles.coalesce(1)
      .write
      .mode("overwrite")
      .option("header", "true")
      .csv(dossier + "monthly_interactions")

    utilisateursTrimestriels.coalesce(1)
      .write
      .mode("overwrite")
      .option("header", "true")
      .csv(dossier + "quarterly_active_users")

    println("===== EXPORTS TERMINES =====")

    evenements.unpersist()
    spark.stop()
  }
}
