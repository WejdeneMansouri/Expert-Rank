package expertrank

import org.apache.spark.SparkConf
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.graphx._
import org.apache.spark.storage.StorageLevel

import java.nio.file.{Files, Paths}
import java.nio.charset.StandardCharsets

object StackOverflowPageRankV4 {

  // (degre sortant, score PageRank, variation)
  type Etat = (Int, Double, Double)

  def main(args: Array[String]): Unit = {

    val conf = new SparkConf()
      .set(
        "spark.serializer",
        "org.apache.spark.serializer.KryoSerializer"
      )
      .set("spark.kryoserializer.buffer.max", "256m")

    GraphXUtils.registerKryoClasses(conf)

    val spark = SparkSession.builder()
      .config(conf)
      .appName("ExpertRank - PageRank V4")
      .getOrCreate()

    val sc = spark.sparkContext
    sc.setLogLevel("WARN")

    import spark.implicits._

    // 1. Parametres de l'algorithme

    val orientation =
      args.headOption.getOrElse("direct")

    val tolerance =
      args.lift(1).map(_.toDouble).getOrElse(0.001)

    val maxIterations =
      args.lift(2).map(_.toInt).getOrElse(0)

    val reprise =
      args.lift(3).map(_.toInt).getOrElse(0)

    val alpha = 0.15

    val damping = 0.85

    val nbPartitions = 256

    val nbAttendu = 2464606L

    require(
      Set("direct", "inverse").contains(orientation)
    )

    require(
      tolerance > 0.0 && !tolerance.isInfinity
    )

    require(
      reprise >= 0 && (maxIterations == 0 || maxIterations > reprise),
      "Le plafond doit etre 0 (automatique) ou superieur a la reprise"
    )

    spark.conf.set(
      "spark.sql.shuffle.partitions", "256"
    )

    spark.conf.set(
      "spark.sql.files.maxPartitionBytes",
      "33554432"
    )

    val source =
      "file:///opt/expertrank/data/raw/stackoverflow_edges_a2q"

    val dossier =
      s"/opt/expertrank/data/results/stackoverflow/pagerank_v4_${orientation}_${tolerance}"

    val sortie = "file://" + dossier

    sc.setCheckpointDir(
      sortie + "/checkpoints"
    )

    val mesuresDir = Paths.get(
      dossier, "convergence"
    )

    Files.createDirectories(mesuresDir)

    val debut = System.nanoTime()

    // 2. Charger les aretes preparees

    println("===== CHARGEMENT DU GRAPHE =====")

    val donnees = spark.read.parquet(source)

    val oriente =
      if (orientation == "inverse") {

        donnees.select(
          col("dst").as("source"),
          col("src").as("destination")
        )

      } else {

        donnees.select(
          col("src").as("source"),
          col("dst").as("destination")
        )
      }

    val aretes = oriente
      .repartition(nbPartitions, col("source"))
      .rdd
      .map { ligne =>
        Edge(
          ligne.getLong(0),
          ligne.getLong(1),
          1
        )
      }

    val base = Graph.fromEdges(
      aretes,
      0,
      edgeStorageLevel =
        StorageLevel.MEMORY_AND_DISK_SER,
      vertexStorageLevel =
        StorageLevel.MEMORY_AND_DISK_SER
    )

    val nombreAretes = base.edges.count()

    require(
      nombreAretes == 16266395L,
      "Nombre d'aretes incorrect"
    )

    // 3. Initialiser les scores

    var courant: Graph[Etat, Int] =
      base.outerJoinVertices(base.outDegrees) {
        (_, _, degre) =>
          (degre.getOrElse(0), 0.0, 0.0)
      }

    courant.cache()

    require(
      courant.vertices.count() == nbAttendu,
      "Nombre d'utilisateurs incorrect"
    )

    require(
      courant.edges.count() == nombreAretes,
      "Nombre d'aretes incorrect apres initialisation"
    )

    base.unpersistVertices(blocking = true)

    if (base.edges.id != courant.edges.id) {
      base.edges.unpersist(blocking = true)
    }

    // 4. Reprendre depuis une sauvegarde

    if (reprise > 0) {

      val chemin =
        sortie + "/snapshots/" +
        f"iter_$reprise%04d"

      println("Reprise depuis : " + chemin)

      require(
        Files.isRegularFile(Paths.get(
          dossier, "snapshots", f"iter_$reprise%04d", "_SUCCESS"
        )),
        "Sauvegarde non validee : fichier _SUCCESS absent"
      )

      val sauvegarde = spark.read.parquet(chemin)

      require(
        sauvegarde.count() == nbAttendu,
        "Sauvegarde incomplete"
      )

      require(
        sauvegarde.select("user_id")
          .distinct().count() == nbAttendu,
        "Identifiants dupliques"
      )

      val scores = sauvegarde
        .select("user_id", "score_brut")
        .rdd
        .map { ligne =>
          (ligne.getLong(0), ligne.getDouble(1))
        }

      val ancien = courant

      courant = ancien.outerJoinVertices(scores) {
        (id, etat, score) =>

          require(
            score.isDefined,
            "Score absent pour " + id
          )

          val valeur = score.get

          require(
            !valeur.isNaN &&
            !valeur.isInfinity &&
            valeur >= 0.0,
            "Score de reprise invalide"
          )

          (etat._1, valeur, 0.0)
      }

      courant.cache()

      require(
        courant.vertices.count() == nbAttendu,
        "Nombre de sommets incorrect apres reprise"
      )

      require(
        courant.edges.count() == nombreAretes,
        "Nombre d'aretes incorrect apres reprise"
      )

      println("Graphe de reprise materialise")

      ancien.unpersistVertices(blocking = true)

      if (ancien.edges.id != courant.edges.id) {
        ancien.edges.unpersist(blocking = true)
      }
    }

    println("Utilisateurs : " + nbAttendu)
    println("Aretes : " + nombreAretes)
    println("Orientation : " + orientation)
    println("Tolerance : " + tolerance)
    println("Maximum iterations : " +
      (if (maxIterations == 0) "aucun - convergence automatique"
       else maxIterations.toString))

    // 5. Boucle iterative PageRank

    var iteration = reprise

    var deltaMax = Double.PositiveInfinity

    var deltaMoyen = Double.PositiveInfinity

    println("===== DEBUT PAGERANK V4 =====")

    while (
      (maxIterations == 0 || iteration < maxIterations) &&
      deltaMax > tolerance
    ) {

      iteration += 1

      val debutIteration = System.nanoTime()

      println(
        s"===== ITERATION $iteration ====="
      )

      // Envoyer les contributions aux destinations

      val messages =
        courant.aggregateMessages[Double](

          ctx => {

            val degre = ctx.srcAttr._1

            val score = ctx.srcAttr._2

            if (degre > 0) {

              ctx.sendToDst(
                score / degre.toDouble
              )
            }
          },

          (a, b) => a + b,

          TripletFields.Src
        )

      // Calculer le nouveau score de chaque sommet

      val suivant =
        courant.outerJoinVertices(messages) {
          (_, etat, somme) =>

            val ancienScore = etat._2

            val nouveauScore =
              alpha + damping *
              somme.getOrElse(0.0)

            val variation =
              math.abs(
                nouveauScore - ancienScore
              )

            (
              etat._1,
              nouveauScore,
              variation
            )
        }

      suivant.cache()

      // Limiter la longueur du lineage Spark

      if (iteration % 3 == 0) {
        suivant.checkpoint()
        println("Checkpoint Spark demande")
      }

      // Mesurer la convergence

      val statistiques = suivant.vertices
        .map { case (_, etat) =>

          val variation = etat._3

          (variation, variation, 1L)
        }
        .fold((0.0, 0.0, 0L)) {
          (a, b) => (
            math.max(a._1, b._1),
            a._2 + b._2,
            a._3 + b._3
          )
        }

      require(
        statistiques._3 == nbAttendu,
        "Nombre de sommets incorrect"
      )

      deltaMax = statistiques._1

      deltaMoyen =
        statistiques._2 / statistiques._3

      require(
        !deltaMax.isNaN &&
        !deltaMax.isInfinity,
        "Variation invalide"
      )

      val aretesMaterialisees = suivant.edges.count()

      require(
        aretesMaterialisees == nombreAretes,
        "Nombre d'aretes incorrect"
      )

      if (iteration % 3 == 0) {
        require(
          suivant.isCheckpointed,
          "Checkpoint non termine"
        )
        println("Checkpoint Spark termine")
      }

      // Liberer l'ancien graphe

      val ancien = courant

      courant = suivant

      ancien.unpersistVertices(blocking = true)

      if (ancien.edges.id != courant.edges.id) {
        ancien.edges.unpersist(blocking = true)
      }

      messages.unpersist(blocking = true)

      val duree =
        (System.nanoTime() - debutIteration) / 1e9

      println("Variation maximale : " + deltaMax)

      println("Variation moyenne : " + deltaMoyen)

      println("Duree iteration (s) : " + duree)

      // Enregistrer les mesures de convergence

      val ligneCSV =
        "iteration,delta_max,delta_moyen,duree_s\n" +
        s"$iteration,$deltaMax,$deltaMoyen,$duree\n"

      Files.write(
        mesuresDir.resolve(
          f"iteration_$iteration%04d.csv"
        ),
        ligneCSV.getBytes(StandardCharsets.UTF_8)
      )

      // Sauvegarder tous les scores tous les 5 tours

      if (
        iteration % 5 == 0 ||
        deltaMax <= tolerance ||
        (maxIterations > 0 && iteration == maxIterations)
      ) {

        println("===== SAUVEGARDE INTERMEDIAIRE =====")

        courant.vertices
          .map { case (id, etat) =>
            (id, etat._2)
          }
          .toDF("user_id", "score_brut")
          .write
          .mode("overwrite")
          .parquet(
            sortie + "/snapshots/" +
            f"iter_$iteration%04d"
          )

        println(
          s"Sauvegarde iteration $iteration : OK"
        )
      }
    }

    // 6. Verifier le critere d'arret

    val converge = deltaMax <= tolerance

    // Normalisation finale : somme des scores = N

    // Le dernier tour a deja sauvegarde les scores bruts en Parquet.
    // Liberer le graphe avant les exports pour eviter les recalculs.
    val dernierSnapshot =
      sortie + "/snapshots/" + f"iter_$iteration%04d"

    require(
      Files.isRegularFile(Paths.get(
        dossier, "snapshots", f"iter_$iteration%04d", "_SUCCESS"
      )),
      "Derniere sauvegarde incomplete"
    )

    courant.unpersist(blocking = true)

    val scoresBruts = spark.read.parquet(dernierSnapshot)

    val sommeScores = scoresBruts.select("score_brut")
      .rdd.map(_.getDouble(0)).sum()

    require(
      sommeScores > 0.0 &&
      !sommeScores.isInfinity &&
      !sommeScores.isNaN
    )

    val facteur =
      nbAttendu.toDouble / sommeScores

    val scores = scoresBruts.select(
      col("user_id"),
      (col("score_brut") * lit(facteur)).as("pagerank")
    )

    val nomResultat =
      if (converge)
        "scores_convergents"
      else
        s"scores_provisoires_iter_$iteration"

    scores.write
      .mode("overwrite")
      .parquet(sortie + "/" + nomResultat)

    // 7. Classement et validation

    val resultat = spark.read.parquet(
      sortie + "/" + nomResultat
    )

    require(
      resultat.count() == nbAttendu
    )

    val invalides = resultat.filter(
      col("pagerank").isNull ||
      isnan(col("pagerank")) ||
      (col("pagerank") < 0.0) ||
      (abs(col("pagerank")) ===
        lit(Double.PositiveInfinity))
    ).count()

    require(invalides == 0L)

    val top100 = resultat.orderBy(
      col("pagerank").desc,
      col("user_id").asc
    ).limit(100)

    top100.show(10, false)

    top100.coalesce(1)
      .write
      .mode("overwrite")
      .option("header", "true")
      .csv(
        sortie + "/top100_" + nomResultat
      )

    // 8. Bilan final

    val dureeTotale =
      (System.nanoTime() - debut) / 1e9

    println("===== BILAN PAGERANK V4 =====")

    println("Iterations : " + iteration)
    println("Variation maximale : " + deltaMax)
    println("Variation moyenne : " + deltaMoyen)
    println("Tolerance : " + tolerance)
    println("Convergence : " + converge)
    println("Scores invalides : " + invalides)
    println("Duree totale (s) : " + dureeTotale)

    // Bilan durable, ecrit seulement apres validation des exports.
    val bilanCSV =
      "orientation,tolerance,iteration_reprise,iteration_finale,delta_max,delta_moyen,convergence,nb_utilisateurs,nb_aretes,nb_scores_invalides,duree_session_s\n" +
      s"$orientation,$tolerance,$reprise,$iteration,$deltaMax,$deltaMoyen,$converge,$nbAttendu,$nombreAretes,$invalides,$dureeTotale\n"

    Files.write(
      Paths.get(dossier, "bilan_" + nomResultat + ".csv"),
      bilanCSV.getBytes(StandardCharsets.UTF_8)
    )

    if (converge) {

      println("===== PAGERANK V4 CONVERGE =====")

    } else {

      println("===== PLAFOND ITERATIONS ATTEINT =====")

      println(
        "Scores provisoires sauvegardes"
      )
    }

    spark.stop()
  }
}
