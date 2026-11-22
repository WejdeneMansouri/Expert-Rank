
package expertrank

import org.apache.spark.sql.SparkSession
import org.apache.spark.graphx._

object DegreeDistribution {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("ExpertRank - Distribution des degres")
      .getOrCreate()

    val sc = spark.sparkContext
    import spark.implicits._

    // 1. Charger les fichiers SNAP
    val a2q = SnapGraphLoader.charger(sc, "a2q")
    val c2q = SnapGraphLoader.charger(sc, "c2q")
    val c2a = SnapGraphLoader.charger(sc, "c2a")

    val globales = a2q.union(c2q).union(c2a)

    val reseaux = Seq(
      ("A2Q", a2q),
      ("C2Q", c2q),
      ("C2A", c2a),
      ("GLOBAL", globales)
    )

    // 2. Calculer les distributions pour chaque graphe
    val distributions = reseaux.map {
      case (nom, interactions) =>

        println("Preparation du reseau : " + nom)

        val graphe =
          SnapGraphLoader.construireGraphe(interactions)

        // Inclure aussi les utilisateurs de degre entrant zero
        val degresEntrants = graphe.vertices
          .leftOuterJoin(graphe.inDegrees)
          .mapValues {
            case (_, degre) => degre.getOrElse(0)
          }

        // Inclure les utilisateurs de degre sortant zero
        val degresComplets = degresEntrants
          .leftOuterJoin(graphe.outDegrees)
          .mapValues {
            case (degreIn, degreOut) =>
              (degreIn, degreOut.getOrElse(0))
          }

        // 3. Creer les trois types de distributions
        degresComplets.flatMap {
          case (_, (degreIn, degreOut)) =>

            Seq(
              ((nom, "IN", degreIn), 1L),
              ((nom, "OUT", degreOut), 1L),
              ((nom, "TOTAL", degreIn + degreOut), 1L)
            )
        }
        .reduceByKey(_ + _)
        .map {
          case ((reseau, typeDegre, degre), nombre) =>
            (reseau, typeDegre, degre, nombre)
        }
    }

    // 4. Regrouper les quatre reseaux
    val tableau = sc.union(distributions).toDF(
      "reseau",
      "type_degre",
      "degre",
      "nb_utilisateurs"
    )

    println("===== DISTRIBUTION DES DEGRES =====")

    tableau
      .orderBy("reseau", "type_degre", "degre")
      .show(40, false)

    // 5. Sauvegarder les resultats
    val sortie =
      "file:///opt/expertrank/data/results/degree_distribution"

    tableau.coalesce(1)
      .write
      .mode("overwrite")
      .option("header", "true")
      .csv(sortie)

    println("Distribution sauvegardee : " + sortie)

    spark.stop()
  }
}
