
package expertrank

import org.apache.spark.sql.SparkSession

object GraphComparison {

  def main(args: Array[String]): Unit = {

    // 1. Demarrer Spark
    val spark = SparkSession.builder()
      .appName("ExpertRank - Comparaison des graphes")
      .getOrCreate()

    val sc = spark.sparkContext

    import spark.implicits._

    // 2. Charger les trois types d'interactions
    val a2q = SnapGraphLoader.charger(sc, "a2q")
    val c2q = SnapGraphLoader.charger(sc, "c2q")
    val c2a = SnapGraphLoader.charger(sc, "c2a")

    // 3. Creer les interactions globales
    val globales = a2q.union(c2q).union(c2a)

    // 4. Preparer les quatre reseaux
    val reseaux = Seq(
      ("A2Q", a2q),
      ("C2Q", c2q),
      ("C2A", c2a),
      ("GLOBAL", globales)
    )

    // 5. Calculer les statistiques de chaque reseau
    val statistiques = reseaux.map {
      case (nom, interactions) =>

        val graphe =
          SnapGraphLoader.construireGraphe(interactions)

        val nbInteractions = interactions.count()
        val nbUtilisateurs = graphe.numVertices
        val nbRelations = graphe.numEdges

        val degreMoyenSortant =
          if (nbUtilisateurs > 0L)
            nbRelations.toDouble / nbUtilisateurs
          else
            0.0

        println("===== " + nom + " =====")
        println("Interactions : " + nbInteractions)
        println("Utilisateurs : " + nbUtilisateurs)
        println("Relations distinctes : " + nbRelations)
        println("Degre moyen sortant : " + degreMoyenSortant)

        (
          nom,
          nbInteractions,
          nbUtilisateurs,
          nbRelations,
          degreMoyenSortant
        )
    }

    // 6. Construire un tableau Spark SQL
    val tableau = statistiques.toDF(
      "type_interaction",
      "nb_interactions",
      "nb_utilisateurs",
      "nb_relations_distinctes",
      "degre_moyen_sortant"
    )

    println("===== TABLEAU COMPARATIF =====")
    tableau.show(false)

    // 7. Enregistrer les resultats en CSV
    val cheminSortie =
      "file:///opt/expertrank/data/results/graph_comparison"

    tableau.coalesce(1)
      .write
      .mode("overwrite")
      .option("header", "true")
      .csv(cheminSortie)

    println("Resultats enregistres : " + cheminSortie)

    // 8. Comparer PageRank et les degres sur les 4 graphes
    println("===== COMPARAISON DES CLASSEMENTS GRAPHX =====")

    val topClassements = reseaux.flatMap {
      case (nom, interactions) =>

        println("Analyse du reseau : " + nom)

        // Construire le graphe
        val graphe = SnapGraphLoader.construireGraphe(interactions)

        // PageRank classique : tolerance de convergence = 0.001
        val pr = graphe.pageRank(0.001)

        // Regrouper PageRank, In-Degree et Out-Degree
        val mesures = pr.vertices
          .leftOuterJoin(graphe.inDegrees)
          .leftOuterJoin(graphe.outDegrees)
          .map {
            case (id, ((score, inDegre), outDegre)) =>
              (
                id,
                score,
                inDegre.getOrElse(0),
                outDegre.getOrElse(0)
              )
          }
          .cache()

        // Materialiser le cache
        mesures.count()

        // Top 10 selon les trois metriques
        val topPR = mesures.sortBy(_._2, false).take(10)
        val topIn = mesures.sortBy(_._3, false).take(10)
        val topOut = mesures.sortBy(_._4, false).take(10)

        println("Top 10 PageRank :")
        topPR.foreach(println)

        println("Top 10 In-Degree :")
        topIn.foreach(println)

        println("Top 10 Out-Degree :")
        topOut.foreach(println)

        // Liberer la memoire utilisee par le tableau intermediaire
        mesures.unpersist()

        // Preparer les lignes pour le CSV
        Seq(
          ("PageRank", topPR),
          ("InDegree", topIn),
          ("OutDegree", topOut)
        ).flatMap {
          case (metrique, utilisateurs) =>
            utilisateurs.zipWithIndex.map {
              case ((id, score, inDegre, outDegre), index) =>
                (
                  nom,
                  metrique,
                  index + 1,
                  id,
                  score,
                  inDegre,
                  outDegre
                )
            }
        }
    }

    // 9. Creer le tableau comparatif
    val tableauClassements = topClassements.toDF(
      "reseau",
      "metrique_classement",
      "rang",
      "user_id",
      "pagerank",
      "in_degree",
      "out_degree"
    )

    println("===== TABLEAU DES TOP 10 =====")
    tableauClassements.show(40, false)

    // 10. Sauvegarder le resultat dans un CSV
    val sortieClassements =
      "file:///opt/expertrank/data/results/top_graph_metrics"

    tableauClassements.coalesce(1)
      .write
      .mode("overwrite")
      .option("header", "true")
      .csv(sortieClassements)

    println("Classements sauvegardes : " + sortieClassements)


    spark.stop()
  }
}
