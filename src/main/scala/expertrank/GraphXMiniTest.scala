
package expertrank

import org.apache.spark.sql.SparkSession
import org.apache.spark.graphx._

object GraphXMiniTest {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("ExpertRank - GraphX Mini Test")
      .getOrCreate()

    val sc = spark.sparkContext

    // Nos trois utilisateurs
    val utilisateurs = sc.parallelize(Seq(
      (101L, "Mariem"),
      (205L, "Ahmed"),
      (310L, "Youssef")
    ))

    // Les interactions entre utilisateurs
    val interactions = sc.parallelize(Seq(
      Edge(101L, 205L, "a2q"),
      Edge(310L, 205L, "a2q"),
      Edge(101L, 310L, "a2q"),
      Edge(205L, 101L, "a2q")
    ))

    // Construction du graphe
    val graphe = Graph(utilisateurs, interactions)

    println("Utilisateurs : " + graphe.numVertices)
    println("Interactions : " + graphe.numEdges)

    println("=== IN-DEGREES ===")
    graphe.inDegrees.collect().foreach(println)

    println("=== OUT-DEGREES ===")
    graphe.outDegrees.collect().foreach(println)

    spark.stop()
  }
}
