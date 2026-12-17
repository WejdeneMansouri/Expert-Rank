package expertrank

import java.sql.Date

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.storage.StorageLevel

/**
 * Jeu de donnees de retention sur Stack Overflow complet.
 *
 * Meme protocole que RetentionChronological (prototype Math Overflow) :
 *   - variables calculees sur les 180 jours AVANT chaque date de reference ;
 *   - etiquette = l'utilisateur emet au moins une interaction dans les 90 jours APRES ;
 *   - dates de reference reparties chronologiquement en train / validation / test.
 *
 * Adaptations pour 63,5 M d'interactions et une machine de 20 Go :
 *   - pre-agregation par (utilisateur, jour) avant le produit avec les dates ;
 *   - pas entre deux dates de reference parametrable (180 jours par defaut,
 *     au lieu de 90), ce qui divise par deux le volume et evite que deux
 *     fenetres d'etiquette se chevauchent.
 *
 * Arguments (tous facultatifs) :
 *   0 : pas entre deux dates de reference, en jours (defaut 180)
 *   1 : dossier d'entree Parquet  (defaut data/raw/stackoverflow_parquet)
 *   2 : dossier de sortie          (defaut data/results/stackoverflow/ml/)
 */
object StackOverflowRetentionDataset {

  val FenetrePasse = 180
  val FenetreFutur = 90

  def main(args: Array[String]): Unit = {

    val pas = args.lift(0).map(_.toInt).getOrElse(180)
    val entree = args.lift(1)
      .getOrElse("file:///opt/expertrank/data/raw/stackoverflow_parquet")
    val dossier = args.lift(2)
      .getOrElse("file:///opt/expertrank/data/results/stackoverflow/ml")
      .stripSuffix("/") + "/"

    require(pas >= FenetreFutur,
      "Le pas doit etre >= 90 jours pour que les etiquettes ne se chevauchent pas")

    val spark = SparkSession.builder()
      .appName("ExpertRank - StackOverflow Retention Dataset")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.conf.set("spark.sql.shuffle.partitions", "48")

    import spark.implicits._

    // 1. Pre-agregation : une ligne par (utilisateur emetteur, jour)
    //    63,5 M d'evenements -> quelques dizaines de millions de lignes
    val quotidien = spark.read.parquet(entree)
      .select(
        col("src").as("user_id"),
        to_date(from_unixtime(col("unix_ts"))).as("jour"),
        col("type_interaction")
      )
      .groupBy("user_id", "jour")
      .agg(
        count(lit(1)).as("nb"),
        sum(when(col("type_interaction") === "A2Q", 1L).otherwise(0L)).as("nb_a2q"),
        sum(when(col("type_interaction") === "C2Q", 1L).otherwise(0L)).as("nb_c2q"),
        sum(when(col("type_interaction") === "C2A", 1L).otherwise(0L)).as("nb_c2a")
      )
      .persist(StorageLevel.MEMORY_AND_DISK)

    // 2. Periode couverte par les donnees
    val bornes = quotidien.agg(min("jour").as("debut"), max("jour").as("fin")).first()
    val premiereDate = bornes.getAs[Date]("debut").toLocalDate
    val derniereDate = bornes.getAs[Date]("fin").toLocalDate

    println("Lignes (utilisateur, jour) : " + quotidien.count())
    println("Premiere date : " + premiereDate)
    println("Derniere date : " + derniereDate)

    // 3. Dates de reference : 180 jours d'historique avant, 90 jours de futur apres
    val dates = Iterator
      .iterate(premiereDate.plusDays(FenetrePasse))(_.plusDays(pas))
      .takeWhile(d => !d.isAfter(derniereDate.minusDays(FenetreFutur)))
      .toSeq

    require(dates.size >= 5,
      "Historique insuffisant pour creer train, validation et test")

    val finTrain = (dates.size * 0.60).toInt
    val finValidation = (dates.size * 0.80).toInt

    val calendrier = dates.zipWithIndex.map { case (d, i) =>
      val split =
        if (i < finTrain) "train"
        else if (i < finValidation) "validation"
        else "test"
      (Date.valueOf(d), split)
    }.toDF("cutoff_date", "split")

    println("===== DATES DE REFERENCE (pas = " + pas + " jours) =====")
    calendrier.orderBy("cutoff_date").show(100, false)

    // 4. Variables du PASSE : [cutoff - 180 j, cutoff[
    val features = quotidien
      .crossJoin(broadcast(calendrier))
      .filter(
        col("jour") >= date_sub(col("cutoff_date"), FenetrePasse) &&
        col("jour") < col("cutoff_date")
      )
      .groupBy("cutoff_date", "split", "user_id")
      .agg(
        sum("nb").as("total_emis_180j"),
        count(lit(1)).as("jours_actifs_180j"),
        sum("nb_a2q").as("a2q_180j"),
        sum("nb_c2q").as("c2q_180j"),
        sum("nb_c2a").as("c2a_180j"),
        max("jour").as("derniere_activite_passee")
      )
      .withColumn("recence_jours",
        datediff(col("cutoff_date"), col("derniere_activite_passee")))

    // 5. Etiquette du FUTUR : au moins une interaction emise dans [cutoff, cutoff + 90 j[
    //    Seules les dates FUTURES sont lues ici : aucune information
    //    du futur n'entre dans les variables (pas de fuite).
    val futur = quotidien
      .select("user_id", "jour")
      .crossJoin(broadcast(calendrier.select("cutoff_date")))
      .filter(
        col("jour") >= col("cutoff_date") &&
        col("jour") < date_add(col("cutoff_date"), FenetreFutur)
      )
      .select("cutoff_date", "user_id")
      .distinct()
      .withColumn("label_retention", lit(1.0))

    // 6. Assemblage
    val dataset = features
      .join(futur, Seq("cutoff_date", "user_id"), "left")
      .withColumn("label_retention", coalesce(col("label_retention"), lit(0.0)))

    dataset.write
      .mode("overwrite")
      .partitionBy("split")
      .parquet(dossier + "retention_chrono_parquet")

    // 7. Controle sur la table relue
    val relu = spark.read.parquet(dossier + "retention_chrono_parquet")

    val parDate = relu
      .groupBy("split", "cutoff_date")
      .agg(
        count(lit(1)).as("nb_exemples"),
        avg("label_retention").as("taux_retention")
      )
      .orderBy("cutoff_date")

    println("===== EXEMPLES PAR DATE DE REFERENCE =====")
    parDate.show(100, false)

    val resume = relu
      .groupBy("split")
      .agg(
        count(lit(1)).as("nb_exemples"),
        sum("label_retention").as("nb_retours"),
        avg("label_retention").as("taux_retention"),
        min("cutoff_date").as("premiere_date"),
        max("cutoff_date").as("derniere_date")
      )
      .orderBy("premiere_date")

    println("===== REPARTITION TRAIN / VALIDATION / TEST =====")
    resume.show(false)

    // Controles : etiquettes binaires, pas de valeurs manquantes,
    // et ordre chronologique strict train < validation < test
    val invalides = relu.filter(
      col("label_retention").isNull ||
      col("recence_jours") < 1 || col("recence_jours") > FenetrePasse
    ).count()
    require(invalides == 0L, "Lignes invalides : " + invalides)

    val bornesSplit = resume.collect().map(r =>
      (r.getAs[String]("split"), r.getAs[Date]("premiere_date"), r.getAs[Date]("derniere_date"))
    ).map(t => t._1 -> t).toMap
    require(
      bornesSplit("train")._3.before(bornesSplit("validation")._2) &&
      bornesSplit("validation")._3.before(bornesSplit("test")._2),
      "Le decoupage n'est pas strictement chronologique"
    )

    parDate.coalesce(1).write.mode("overwrite").option("header", "true")
      .csv(dossier + "retention_chrono_par_date")
    resume.coalesce(1).write.mode("overwrite").option("header", "true")
      .csv(dossier + "retention_chrono_summary")

    println("===== DATASET DE RETENTION STACK OVERFLOW SAUVEGARDE =====")

    quotidien.unpersist()
    spark.stop()
  }
}
