
package expertrank

import org.apache.spark.sql.SparkSession
import org.apache.spark.graphx._
import org.apache.spark.graphx.lib.LabelPropagation

object GraphStructureComparison {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("ExpertRank - Comparaison structurelle")
      .getOrCreate()

    val sc = spark.sparkContext
    import spark.implicits._

    // 1. Charger les interactions
    val a2q = SnapGraphLoader.charger(sc, "a2q")
    val c2q = SnapGraphLoader.charger(sc, "c2q")
    val c2a = SnapGraphLoader.charger(sc, "c2a")

    val global = a2q.union(c2q).union(c2a)

    val reseaux = Seq(
      ("A2Q", a2q),
      ("C2Q", c2q),
      ("C2A", c2a),
      ("GLOBAL", global)
    )

    // 2. Analyser chaque reseau
    val statistiques = reseaux.map {
      case (nom, interactions) =>

        println("===== RESEAU " + nom + " =====")

        val graphe =
          SnapGraphLoader.construireGraphe(interactions)

        val nbUtilisateurs = graphe.numVertices
        val nbRelations = graphe.numEdges

        // 3. Connected Components
        val taillesCC = graphe.connectedComponents()
          .vertices
          .map { case (_, composante) => (composante, 1L) }
          .reduceByKey(_ + _)
          .cache()

        val nombreCC = taillesCC.count()
        val plusGrandeCC = taillesCC.values.max()

        taillesCC.unpersist()

        // 4. Strongly Connected Components
        val taillesSCC = graphe.stronglyConnectedComponents(20)
          .vertices
          .map { case (_, composante) => (composante, 1L) }
          .reduceByKey(_ + _)
          .cache()

        val nombreSCC = taillesSCC.count()
        val plusGrandeSCC = taillesSCC.values.max()

        taillesSCC.unpersist()

        // 5. Triangle Count
        val triangles = graphe.triangleCount()
          .vertices
          .map { case (_, nombre) => nombre.toLong }
          .cache()

        val nombreTriangles = triangles.fold(0L)(_ + _) / 3L

        val utilisateursAvecTriangles =
          triangles.filter(_ > 0L).count()

        triangles.unpersist()

        // 6. Label Propagation
        val taillesCommunautes =
          LabelPropagation.run(graphe, 5)
            .vertices
            .map { case (_, communaute) =>
              (communaute, 1L)
            }
            .reduceByKey(_ + _)
            .cache()

        val nombreCommunautes = taillesCommunautes.count()
        val plusGrandeCommunaute = taillesCommunautes.values.max()

        taillesCommunautes.unpersist()

        // 7. Afficher les resultats
        println("Utilisateurs : " + nbUtilisateurs)
        println("Relations : " + nbRelations)
        println("Nombre CC : " + nombreCC)
        println("Plus grande CC : " + plusGrandeCC)
        println("Nombre SCC : " + nombreSCC)
        println("Plus grande SCC : " + plusGrandeSCC)
        println("Triangles : " + nombreTriangles)
        println("Utilisateurs avec triangles : " +
          utilisateursAvecTriangles)
        println("Communautes : " + nombreCommunautes)
        println("Plus grande communaute : " +
          plusGrandeCommunaute)

        (
          nom,
          nbUtilisateurs,
          nbRelations,
          nombreCC,
          plusGrandeCC,
          nombreSCC,
          plusGrandeSCC,
          nombreTriangles,
          utilisateursAvecTriangles,
          nombreCommunautes,
          plusGrandeCommunaute
        )
    }

    // 8. Creer le tableau comparatif
    val tableau = statistiques.toDF(
      "reseau",
      "nb_utilisateurs",
      "nb_relations",
      "nb_cc",
      "taille_max_cc",
      "nb_scc",
      "taille_max_scc",
      "nb_triangles",
      "utilisateurs_avec_triangles",
      "nb_communautes",
      "taille_max_communaute"
    )

    println("===== COMPARAISON STRUCTURELLE =====")
    tableau.show(false)

    // 9. Sauvegarder les resultats
    val sortie =
      "file:///opt/expertrank/data/results/graph_structure"

    tableau.coalesce(1)
      .write
      .mode("overwrite")
      .option("header", "true")
      .csv(sortie)

    println("CSV sauvegarde : " + sortie)

    spark.stop()
  }
}
