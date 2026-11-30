
package expertrank

import org.apache.spark.sql.SparkSession

object StackOverflowLoaderTest {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("ExpertRank - StackOverflow Loader Test")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    spark.conf.set(
      "spark.sql.files.maxPartitionBytes",
      "33554432"
    )

    val attendus = Seq(
      ("a2q", 17823525L),
      ("c2q", 20268151L),
      ("c2a", 25405374L)
    )

    var total = 0L

    // Tester chaque type d'interaction
    attendus.foreach {
      case (typeInteraction, attendu) =>

        println(
          "===== " + typeInteraction.toUpperCase + " ====="
        )

        val interactions = SnapGraphLoader.charger(
          spark,
          "stackoverflow",
          typeInteraction
        )

        val debut = System.nanoTime()

        val nombre = interactions.count()

        val duree =
          (System.nanoTime() - debut) / 1e9

        println("Interactions attendues : " + attendu)
        println("Interactions chargees : " + nombre)
        println("Partitions : " + interactions.getNumPartitions)
        println("Temps de comptage (s) : " + duree)

        println("Exemples :")
        interactions.take(3).foreach(println)

        require(
          nombre == attendu,
          "Nombre incorrect pour " + typeInteraction
        )

        total += nombre

        println("Statut : OK")
    }

    require(
      total == 63497050L,
      "Total global incorrect"
    )

    // Verifier la compatibilite avec Math Overflow
    val math = SnapGraphLoader.charger(
      spark,
      "mathoverflow",
      "a2q"
    )

    require(
      math.count() == 107581L,
      "Erreur de compatibilite Math Overflow"
    )

    println("===== RESULTAT FINAL =====")
    println("Total Stack Overflow : " + total)
    println("Compatibilite Math Overflow : OK")
    println("CHARGEUR VALIDE AVEC SUCCES")

    spark.stop()
  }
}
