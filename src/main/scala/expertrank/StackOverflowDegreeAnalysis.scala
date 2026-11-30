
package expertrank

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.graphx._
import org.apache.spark.storage.StorageLevel

object StackOverflowDegreeAnalysis {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("ExpertRank - StackOverflow Degree Analysis")
      .getOrCreate()

    val sc = spark.sparkContext
    sc.setLogLevel("WARN")

    import spark.implicits._

    spark.conf.set(
      "spark.sql.files.maxPartitionBytes", "33554432"
    )

    spark.conf.set(
      "spark.sql.shuffle.partitions", "128"
    )

    val sortie =
      "file:///opt/expertrank/data/results/stackoverflow"

    val debut = System.nanoTime()

    // 1. Charger les interactions A2Q
    println("===== CHARGEMENT A2Q =====")

    val interactions = SnapGraphLoader.charger(
      spark,
      "stackoverflow",
      "a2q"
    )

    // 2. Construire les aretes ponderees
    val aretes = interactions
      .map { case (src, dst, ts) =>
        ((src, dst), 1L)
      }
      .reduceByKey(_ + _, 128)
      .map { case ((src, dst), poids) =>
        Edge(src, dst, poids)
      }

    val graphe = Graph.fromEdges(
      aretes,
      0L,
      edgeStorageLevel = StorageLevel.MEMORY_AND_DISK_SER,
      vertexStorageLevel = StorageLevel.MEMORY_AND_DISK_SER
    )

    // 3. Calculer les degres avec aggregateMessages
    println("===== CALCUL DES DEGRES =====")

    // Tuple :
    // (in-degree, out-degree,
    //  weighted in-degree, weighted out-degree)

    val mesures =
      graphe.aggregateMessages[(Long, Long, Long, Long)](

        ctx => {

          ctx.sendToSrc(
            (0L, 1L, 0L, ctx.attr)
          )

          ctx.sendToDst(
            (1L, 0L, ctx.attr, 0L)
          )
        },

        (a, b) => (
          a._1 + b._1,
          a._2 + b._2,
          a._3 + b._3,
          a._4 + b._4
        ),

        TripletFields.EdgeOnly
      )

    // 4. Conserver tous les utilisateurs
    val profils = graphe.vertices
      .leftOuterJoin(mesures)
      .map { case (id, (_, valeur)) =>

        val (in, out, win, wout) =
          valeur.getOrElse((0L, 0L, 0L, 0L))

        (
          id,
          in,
          out,
          in + out,
          win,
          wout,
          win + wout
        )
      }
      .toDF(
        "user_id",
        "in_degree",
        "out_degree",
        "total_degree",
        "weighted_in_degree",
        "weighted_out_degree",
        "weighted_total_degree"
      )

    // 5. Sauvegarder les mesures individuelles
    profils.write
      .mode("overwrite")
      .parquet(sortie + "/degree_profiles_a2q")

    graphe.unpersist(blocking = true)

    val donnees = spark.read.parquet(
      sortie + "/degree_profiles_a2q"
    )

    // 6. Verifier la coherence des mesures
    println("===== VALIDATION DES DEGRES =====")

    val controle = donnees.agg(
      count("*").as("nb_utilisateurs"),
      sum("in_degree").as("total_in"),
      sum("out_degree").as("total_out"),
      sum("weighted_in_degree").as("total_weighted_in"),
      sum("weighted_out_degree").as("total_weighted_out")
    ).first()

    val totalIn =
      controle.getAs[Long]("total_in")

    val totalOut =
      controle.getAs[Long]("total_out")

    val weightedIn =
      controle.getAs[Long]("total_weighted_in")

    val weightedOut =
      controle.getAs[Long]("total_weighted_out")

    require(totalIn == totalOut,
      "Incoherence des degres")

    require(weightedIn == 17823525L,
      "Nombre de reponses recues incorrect")

    require(weightedOut == 17823525L,
      "Nombre de reponses donnees incorrect")

    println("Utilisateurs : " +
      controle.getAs[Long]("nb_utilisateurs"))

    println("Somme in-degree : " + totalIn)
    println("Somme out-degree : " + totalOut)
    println("Somme weighted in-degree : " + weightedIn)
    println("Somme weighted out-degree : " + weightedOut)

    // 7. Calculer les six distributions
    println("===== DISTRIBUTIONS DES DEGRES =====")

    val distributions = donnees.selectExpr(
      """stack(
        6,
        'IN', in_degree,
        'OUT', out_degree,
        'TOTAL', total_degree,
        'WEIGHTED_IN', weighted_in_degree,
        'WEIGHTED_OUT', weighted_out_degree,
        'WEIGHTED_TOTAL', weighted_total_degree
      ) as (mesure, degre)"""
    )
      .groupBy("mesure", "degre")
      .agg(count("*").as("nb_utilisateurs"))

    distributions.write
      .mode("overwrite")
      .option("header", "true")
      .csv(sortie + "/degree_distribution_a2q")

    // 8. Afficher et sauvegarder les classements
    val colonnes = Seq(
      "in_degree",
      "out_degree",
      "weighted_in_degree",
      "weighted_out_degree"
    )

    val classements = colonnes.map { colonne =>

      val top = donnees
        .select("user_id", colonne)
        .orderBy(
          col(colonne).desc,
          col("user_id").asc
        )
        .limit(10)
        .withColumnRenamed(colonne, "score")
        .withColumn("mesure", lit(colonne))

      println("===== TOP 10 " + colonne + " =====")

      top.show(10, false)

      top
    }

    classements.reduce(
      (a, b) => a.unionByName(b)
    )
      .coalesce(1)
      .write
      .mode("overwrite")
      .option("header", "true")
      .csv(sortie + "/top_degree_a2q")

    val duree =
      (System.nanoTime() - debut) / 1e9

    println("Duree totale (s) : " + duree)

    println("===== ANALYSE DES DEGRES REUSSIE =====")

    spark.stop()
  }
}
