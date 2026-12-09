package expertrank

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._
import org.apache.spark.storage.StorageLevel
import org.apache.hadoop.fs.Path

/** Reproduction des analyses SQL validees dans Spark Shell.
  * Modes independants; engagement depend de profiles dans le meme dossier de sortie.
  * Le dossier par defaut est distinct des resultats historiques.
  */
object StackOverflowTemporalAnalysis {
  private val Total = 63497050L
  private val Users = 2601977L
  private val Senders = 2226243L
  private val Start = "2008-08-01"
  private val End = "2016-03-06"
  private val LastDay = 2774
  private val Types = Seq("A2Q", "C2Q", "C2A")
  private val Counts = Seq(17823525L, 20268151L, 25405374L)
  private val Base = "file:///opt/expertrank/data"
  private val Modes = Set("test", "quarterly", "mau", "profiles", "engagement", "reciprocity", "sessions", "weekly")

  private def csv(df: DataFrame, path: String, order: String*): Unit = {
    val one = df.coalesce(1)
    val sorted = if (order.nonEmpty) one.sortWithinPartitions(order.head, order.tail: _*) else one
    sorted.write.mode("errorifexists").option("header", "true").csv(path)
  }

  def rollingActive30(days: DataFrame, lastDay: Int): DataFrame = {
    val w = Window.partitionBy("user_id").orderBy("jour")
    val bounds = days.dropDuplicates(Seq("user_id", "jour"))
      .withColumn("precedent", lag("jour", 1).over(w))
      .withColumn("suivant", lead("jour", 1).over(w))
    val changes = bounds.select(explode(array(
      when(col("precedent").isNull || col("jour") - col("precedent") > 30,
        struct(col("jour").as("jour"), lit(1L).as("delta"))),
      when(col("suivant").isNull || col("suivant") - col("jour") > 30,
        struct((col("jour") + 30).as("jour"), lit(-1L).as("delta")))
    )).as("event")).filter(col("event").isNotNull).select("event.*")
      .groupBy("jour").agg(sum("delta").as("delta"))
    val calendar = days.sparkSession.range(0, lastDay.toLong + 1)
      .select(col("id").cast("int").as("jour"))
    val cumulative = Window.orderBy("jour").rowsBetween(Window.unboundedPreceding, Window.currentRow)
    calendar.join(changes, Seq("jour"), "left").na.fill(0L, Seq("delta"))
      .withColumn("nb_emetteurs_actifs", sum("delta").over(cumulative)).drop("delta")
  }

  def buildSessions(events: DataFrame, gapSeconds: Long = 1800L): DataFrame = {
    require(gapSeconds >= 0L)
    val times = events.groupBy("user_id", "unix_ts").agg(count(lit(1)).as("nb_evenements"))
    val w = Window.partitionBy("user_id").orderBy("unix_ts")
    val cumulative = w.rowsBetween(Window.unboundedPreceding, Window.currentRow)
    times.withColumn("previous_ts", lag("unix_ts", 1).over(w))
      .withColumn("new_session", when(col("previous_ts").isNull || col("unix_ts") - col("previous_ts") > gapSeconds, 1L).otherwise(0L))
      .withColumn("session_id", sum("new_session").over(cumulative))
      .groupBy("user_id", "session_id")
      .agg(min("unix_ts").as("debut_session"), max("unix_ts").as("fin_session"), sum("nb_evenements").as("nb_interactions"))
      .withColumn("duree_session_sec", col("fin_session") - col("debut_session"))
  }

  def rolling7(daily: DataFrame, lastDay: Int): DataFrame = {
    val w = Window.orderBy("jour").rowsBetween(-6, 0)
    daily.withColumn("a2q_7j", sum("A2Q").over(w))
      .withColumn("c2q_7j", sum("C2Q").over(w))
      .withColumn("c2a_7j", sum("C2A").over(w))
      .withColumn("total_7j", sum("total").over(w))
      .withColumn("fenetre_complete", col("jour") >= 7 && col("jour") < lastDay)
      .select("date", "jour", "a2q_7j", "c2q_7j", "c2a_7j", "total_7j", "fenetre_complete")
  }

  private def test(spark: SparkSession): Unit = {
    import spark.implicits._
    val days = Seq((1L,0),(1L,29),(1L,59),(1L,90),(2L,1),(2L,1))
    val df = days.toDF("user_id", "jour")
    val observed = rollingActive30(df,120).orderBy("jour").select("jour","nb_emetteurs_actifs").as[(Int,Long)].collect().toSeq
    val expected = (0 to 120).map(d => (d, days.filter{case (_,j) => j >= d-29 && j <= d}.map(_._1).distinct.size.toLong))
    require(observed == expected, "Test MAU invalide")
    println("===== TEST MAU REUSSI : 121 JOURS =====")
    val events = Seq((1L,0L),(1L,0L),(1L,1800L),(1L,3601L),(1L,5401L),(1L,7202L),(2L,100L),(2L,1900L)).toDF("user_id","unix_ts")
    val actual = buildSessions(events).select("user_id","session_id","debut_session","fin_session","nb_interactions","duree_session_sec").as[(Long,Long,Long,Long,Long,Long)].collect()
    val sessions = Set((1L,1L,0L,1800L,3L,1800L),(1L,2L,3601L,5401L,2L,1800L),(1L,3L,7202L,7202L,1L,0L),(2L,1L,100L,1900L,2L,1800L))
    require(actual.length == sessions.size && actual.toSet == sessions, "Test sessions invalide")
    println("===== TEST SESSIONS REUSSI =====")
    val daily = spark.range(0,10).select(col("id").cast("int").as("jour"))
      .withColumn("date", date_add(lit(Start).cast("date"), col("jour")))
      .withColumn("A2Q", col("jour").cast("long")+1L).withColumn("C2Q",lit(2L)).withColumn("C2A",lit(3L))
      .withColumn("total",col("A2Q")+col("C2Q")+col("C2A"))
    val rows = rolling7(daily,9).orderBy("jour").collect()
    require(rows.length == 10 && rows.forall { r =>
      val j = r.getAs[Int]("jour"); val range = math.max(0,j-6) to j
      r.getAs[Long]("a2q_7j") == range.map(_.toLong+1L).sum &&
      r.getAs[Long]("c2q_7j") == 2L*range.size && r.getAs[Long]("c2a_7j") == 3L*range.size &&
      r.getAs[Long]("total_7j") == range.map(_.toLong+6L).sum &&
      r.getAs[Boolean]("fenetre_complete") == (j >= 7 && j < 9)
    }, "Test 7 jours invalide")
    println("===== TEST 7 JOURS REUSSI =====")
    println("===== TESTS SQL TEMPORELS REUSSIS =====")
  }

  private def quarterly(temporal: DataFrame, out: String): Unit = {
    val events = temporal.select(col("src"),col("dst"),year(col("date")).as("annee"),quarter(col("date")).as("trimestre"))
    val roles = events.groupBy("annee","trimestre").agg(count(lit(1)).as("nb_interactions"),countDistinct("src").as("nb_emetteurs"),countDistinct("dst").as("nb_recepteurs"))
    val participants = events.select(col("annee"),col("trimestre"),explode(array(col("src"),col("dst"))).as("user_id"))
      .groupBy("annee","trimestre").agg(countDistinct("user_id").as("nb_participants"))
    val q = roles.join(participants,Seq("annee","trimestre"))
      .withColumn("interactions_par_emetteur",col("nb_interactions").cast("double")/col("nb_emetteurs")).cache()
    try {
      val r = q.agg(count(lit(1)),sum("nb_interactions"),max("nb_emetteurs"),max("nb_recepteurs"),max("nb_participants"),sum(when(col("nb_participants") < greatest(col("nb_emetteurs"),col("nb_recepteurs")) || col("nb_participants") > col("nb_emetteurs")+col("nb_recepteurs"),1L).otherwise(0L))).first()
      require(r.getLong(0)==31L && r.getLong(1)==Total && r.getLong(2)==368016L && r.getLong(3)==430487L && r.getLong(4)==500740L && r.getLong(5)==0L,"Bilan trimestriel invalide")
      csv(q,out+"/quarterly_active_users","annee","trimestre")
    } finally q.unpersist()
  }

  private def mau(temporal: DataFrame, out: String): Unit = {
    val days = temporal.select(col("src").as("user_id"),datediff(col("date"),lit(Start).cast("date")).as("jour"))
    val a = rollingActive30(days,LastDay).withColumn("date",date_add(lit(Start).cast("date"),col("jour")))
      .withColumn("fenetre_complete",col("jour")>=30 && col("jour")<LastDay).select("date","jour","nb_emetteurs_actifs","fenetre_complete").cache()
    try {
      val r = a.agg(count(lit(1)),sum(when(col("fenetre_complete"),1L).otherwise(0L)),min("nb_emetteurs_actifs"),max("nb_emetteurs_actifs")).first()
      require(r.getLong(0)==2775L && r.getLong(1)==2744L && r.getLong(2)==30L && r.getLong(3)==192902L,"Bilan MAU invalide")
      require(a.filter(col("nb_emetteurs_actifs").isNull || col("nb_emetteurs_actifs")<0 || col("nb_emetteurs_actifs")>Senders).count()==0L)
      val direct = temporal.filter(col("date").between(lit("2015-12-02").cast("date"),lit("2015-12-31").cast("date"))).agg(countDistinct("src")).first().getLong(0)
      val optimized = a.filter(col("date")===lit("2015-12-31").cast("date")).select("nb_emetteurs_actifs").first().getLong(0)
      require(direct==optimized && optimized==163223L,"Validation directe MAU invalide")
      csv(a,out+"/active_users_30days","jour")
    } finally a.unpersist()
  }

  private def profiles(temporal: DataFrame, out: String): Unit = {
    val s = temporal.groupBy(col("src").as("user_id")).agg(count(lit(1)).as("nb_interactions_emises"),sum(when(col("type_interaction")==="A2Q",1L).otherwise(0L)).as("nb_a2q_emises"),sum(when(col("type_interaction")==="C2Q",1L).otherwise(0L)).as("nb_c2q_emises"),sum(when(col("type_interaction")==="C2A",1L).otherwise(0L)).as("nb_c2a_emises"),countDistinct("date").as("nb_jours_actifs"),min("date").as("premiere_emission"),max("date").as("derniere_emission"))
    val r = temporal.groupBy(col("dst").as("user_id")).agg(count(lit(1)).as("nb_interactions_recues"),min("date").as("premiere_reception"),max("date").as("derniere_reception"))
    val p = s.join(r,Seq("user_id"),"full_outer").na.fill(0L,Seq("nb_interactions_emises","nb_interactions_recues","nb_a2q_emises","nb_c2q_emises","nb_c2a_emises","nb_jours_actifs"))
      .withColumn("premiere_activite",least(col("premiere_emission"),col("premiere_reception")))
      .withColumn("derniere_activite",greatest(col("derniere_emission"),col("derniere_reception")))
      .withColumn("duree_activite_jours",datediff(col("derniere_activite"),col("premiere_activite")))
      .withColumn("recence_jours",datediff(lit(End).cast("date"),col("derniere_emission")))
      .withColumn("frequence_journaliere",when(col("nb_jours_actifs")>0,col("nb_interactions_emises").cast("double")/col("nb_jours_actifs")))
      .persist(StorageLevel.MEMORY_AND_DISK)
    try {
      val b = p.agg(count(lit(1)),countDistinct("user_id"),sum("nb_interactions_emises"),sum("nb_interactions_recues"),sum("nb_a2q_emises"),sum("nb_c2q_emises"),sum("nb_c2a_emises")).first()
      require((0 until 7).map(b.getLong) == (Seq(Users,Users,Total,Total)++Counts),"Totaux profils invalides")
      val bad = p.filter(col("user_id").isNull || col("premiere_activite").isNull || col("derniere_activite").isNull || col("duree_activite_jours").isNull || col("duree_activite_jours")<0 || col("duree_activite_jours")>LastDay || col("nb_interactions_emises")<0 || col("nb_interactions_recues")<0 || col("nb_jours_actifs")<0 || col("nb_jours_actifs")>col("nb_interactions_emises") || col("nb_jours_actifs")>col("duree_activite_jours")+1 || col("nb_interactions_emises") =!= col("nb_a2q_emises")+col("nb_c2q_emises")+col("nb_c2a_emises") || (col("nb_interactions_emises")>0 && (col("premiere_emission").isNull || col("derniere_emission").isNull || col("recence_jours").isNull || col("recence_jours")<0 || col("nb_jours_actifs")===0 || col("frequence_journaliere").isNull)) || (col("nb_interactions_emises")===0 && (col("nb_jours_actifs") =!= 0 || col("recence_jours").isNotNull || col("frequence_journaliere").isNotNull)) || (col("nb_interactions_emises")===0 && col("nb_interactions_recues")===0))
      require(bad.count()==0L,"Profils invalides")
      p.write.mode("errorifexists").option("compression","snappy").parquet(out+"/user_activity_profiles")
      val saved = temporal.sparkSession.read.parquet(out+"/user_activity_profiles")
      require(saved.count()==Users && saved.columns.length==16,"Relecture profils invalide")
    } finally p.unpersist()
  }

  private def engagement(spark: SparkSession, out: String): Unit = {
    val p = spark.read.parquet(out+"/user_activity_profiles")
    val e = p.withColumn("categorie",when(col("nb_jours_actifs")===0,"SANS_EMISSION").when(col("nb_jours_actifs")===1,"OCCASIONNEL").otherwise("MULTI_JOURS"))
      .groupBy("categorie").agg(count(lit(1)).as("nb_utilisateurs"),sum("nb_interactions_emises").as("total_emises"),sum("nb_interactions_recues").as("total_recues"),avg("nb_jours_actifs").as("moyenne_jours_actifs"),avg("nb_interactions_emises").as("moyenne_emises"))
      .withColumn("pourcentage_global",round(col("nb_utilisateurs")*100.0/Users,4))
      .withColumn("pourcentage_emetteurs",when(col("categorie") =!= "SANS_EMISSION",round(col("nb_utilisateurs")*100.0/Senders,4)))
      .withColumn("part_interactions_emises_pct",round(col("total_emises")*100.0/Total,4)).cache()
    try {
      val b = e.agg(count(lit(1)),sum("nb_utilisateurs"),sum("total_emises"),sum("total_recues"),sum(when(col("categorie")==="SANS_EMISSION",col("nb_utilisateurs")).otherwise(0L))).first()
      require((0 until 5).map(b.getLong)==Seq(3L,Users,Total,Total,Users-Senders),"Engagement invalide")
      val roles = p.withColumn("role",when(col("nb_interactions_emises")>0 && col("nb_interactions_recues")>0,"EMETTEUR_RECEPTEUR").when(col("nb_interactions_emises")>0,"EMETTEUR_UNIQUEMENT").otherwise("RECEPTEUR_UNIQUEMENT"))
        .groupBy("role").count().withColumn("pourcentage",round(col("count")*100.0/Users,4))
      csv(e,out+"/user_engagement","categorie")
      csv(roles,out+"/user_roles","role")
      csv(p.select("nb_interactions_emises","nb_interactions_recues","nb_jours_actifs","duree_activite_jours","recence_jours","frequence_journaliere").summary("count","mean","stddev","min","25%","50%","75%","max"),out+"/profiles_statistics")
    } finally e.unpersist()
  }

  private def reciprocity(spark: SparkSession, out: String, base: String): Unit = {
    import spark.implicits._
    val expected = Seq((15801794L,15786816L),(10106821L,10101644L),(10952124L,10729258L),(34875684L,28183518L))
    val rows = Seq("a2q","c2q","c2a","global").zip(expected).map { case (mode,(em,eu)) =>
      val m = spark.read.parquet(s"$base/raw/stackoverflow_edges_$mode").filter(col("src") =!= col("dst")).count()
      val u = spark.read.parquet(s"$base/results/stackoverflow/triangle_counting_$mode/canonical_edges").count()
      val r = m-u
      require(m==em && u==eu && r>=0 && 2L*r<=m,s"Reciprocite invalide : $mode")
      (mode.toUpperCase,m,u,r,u-r,200.0*r/m)
    }
    csv(rows.toDF("type_graphe","nb_arcs_sans_boucles","nb_paires","nb_paires_reciproques","nb_paires_non_reciproques","reciprocite_pct"),out+"/reciprocity")
  }

  private def sessions(temporal: DataFrame, out: String): Unit = {
    val path = out+"/activity_sessions"
    buildSessions(temporal.select(col("src").as("user_id"),col("unix_ts"))).write.mode("errorifexists").option("compression","snappy").parquet(path)
    val s = temporal.sparkSession.read.parquet(path)
    val summary = s.agg(count(lit(1)).as("nb_sessions"),countDistinct("user_id").as("nb_utilisateurs"),sum("nb_interactions").as("total_interactions"),avg("nb_interactions").as("moyenne_interactions_session"),avg("duree_session_sec").as("duree_moyenne_sec"),max("duree_session_sec").as("duree_max_sec"),max("nb_interactions").as("max_interactions_session"),sum(when(col("nb_interactions")===1,1L).otherwise(0L)).as("sessions_une_interaction"),sum(when(col("duree_session_sec")===0,1L).otherwise(0L)).as("sessions_duree_nulle")).cache()
    try {
      val b = summary.first()
      require(b.getLong(0)==37359726L && b.getLong(1)==Senders && b.getLong(2)==Total && b.getLong(5)==56025L && b.getLong(6)==266L && b.getLong(7)==25808761L && b.getLong(8)==25809043L,"Bilan sessions invalide")
      val bad = s.filter(col("user_id").isNull || col("session_id").isNull || col("debut_session").isNull || col("fin_session").isNull || col("nb_interactions").isNull || col("duree_session_sec").isNull || col("session_id")<1 || col("nb_interactions")<1 || col("duree_session_sec")<0 || col("fin_session")<col("debut_session") || col("duree_session_sec") =!= col("fin_session")-col("debut_session") || col("duree_session_sec")>(col("nb_interactions")-1L)*1800L)
      require(bad.count()==0L,"Sessions invalides")
      val w = Window.partitionBy("user_id").orderBy("session_id")
      val boundaries = s.withColumn("fin_precedente",lag("fin_session",1).over(w)).withColumn("id_precedent",lag("session_id",1).over(w))
      require(boundaries.filter((col("id_precedent").isNull && col("session_id") =!= 1L) || (col("id_precedent").isNotNull && (col("session_id") =!= col("id_precedent")+1L || col("debut_session")-col("fin_precedente")<=1800L))).count()==0L,"Frontieres invalides")
      csv(summary,out+"/sessions_summary")
      csv(s.orderBy(desc("duree_session_sec"),asc("user_id"),asc("session_id")).limit(100),out+"/top100_sessions_duration")
      csv(s.orderBy(desc("nb_interactions"),asc("user_id"),asc("session_id")).limit(100),out+"/top100_sessions_intensity")
    } finally summary.unpersist()
  }

  private def weekly(temporal: DataFrame,out: String): Unit = {
    val dailyCounts = temporal.groupBy("date").pivot("type_interaction",Types).count().na.fill(0L)
    val calendar = temporal.sparkSession.range(0,LastDay.toLong+1).select(col("id").cast("int").as("jour")).withColumn("date",date_add(lit(Start).cast("date"),col("jour")))
    val daily = calendar.join(dailyCounts,Seq("date"),"left").na.fill(0L,Types).withColumn("total",col("A2Q")+col("C2Q")+col("C2A")).cache()
    try {
      val b = daily.agg(count(lit(1)),sum("A2Q"),sum("C2Q"),sum("C2A"),sum("total")).first()
      require((0 until 5).map(b.getLong)==(Seq(2775L)++Counts++Seq(Total)),"Totaux journaliers invalides")
      val w = rolling7(daily,LastDay).cache()
      try {
        val c = w.agg(count(lit(1)),sum(when(col("fenetre_complete"),1L).otherwise(0L)),max("total_7j"),max("a2q_7j"),sum(when(col("total_7j").isNull || col("total_7j")<0 || col("total_7j") =!= col("a2q_7j")+col("c2q_7j")+col("c2a_7j"),1L).otherwise(0L))).first()
        require((0 until 5).map(c.getLong)==Seq(2775L,2767L,302580L,77972L,0L),"Bilan 7 jours invalide")
        val direct = temporal.filter(col("date").between(lit("2016-02-28").cast("date"),lit("2016-03-05").cast("date"))).agg(sum(when(col("type_interaction")==="A2Q",1L).otherwise(0L)).as("a2q_7j"),sum(when(col("type_interaction")==="C2Q",1L).otherwise(0L)).as("c2q_7j"),sum(when(col("type_interaction")==="C2A",1L).otherwise(0L)).as("c2a_7j"),count(lit(1)).as("total_7j"))
        require(direct.collect().toSeq == w.filter(col("date")===lit("2016-03-05").cast("date")).select("a2q_7j","c2q_7j","c2a_7j","total_7j").collect().toSeq,"Validation directe 7 jours invalide")
        csv(daily,out+"/daily_interactions","jour")
        csv(w,out+"/weekly_interactions","jour")
      } finally w.unpersist()
    } finally daily.unpersist()
  }

  def main(args: Array[String]): Unit = {
    require(args.nonEmpty && Modes.contains(args(0)),"Usage : test|quarterly|mau|profiles|engagement|reciprocity|sessions|weekly [outputRoot] [dataRoot]")
    val mode = args(0)
    val base = args.lift(2).getOrElse(Base).stripSuffix("/")
    val out = args.lift(1).getOrElse(base+"/results/stackoverflow/sql_temporal_reproduction").stripSuffix("/")
    val spark = SparkSession.builder().appName("StackOverflowTemporalAnalysis-"+mode).getOrCreate()
    try {
      spark.conf.set("spark.sql.session.timeZone","UTC")
      if (mode == "test") test(spark)
      else {
        val destinations = mode match {
          case "quarterly" => Seq("quarterly_active_users")
          case "mau" => Seq("active_users_30days")
          case "profiles" => Seq("user_activity_profiles")
          case "engagement" => Seq("user_engagement","user_roles","profiles_statistics")
          case "reciprocity" => Seq("reciprocity")
          case "sessions" => Seq("activity_sessions","sessions_summary","top100_sessions_duration","top100_sessions_intensity")
          case "weekly" => Seq("daily_interactions","weekly_interactions")
        }
        val marker = new Path(out+"/_VALIDATED_"+mode)
        val conf = spark.sparkContext.hadoopConfiguration
        require(!marker.getFileSystem(conf).exists(marker),s"Mode deja valide : $mode")
        destinations.foreach { n => val p = new Path(out+"/"+n); require(!p.getFileSystem(conf).exists(p),s"Sortie existante : $p") }
        lazy val temporal = spark.read.parquet(base+"/raw/stackoverflow_parquet")
          .withColumn("timestamp",to_timestamp(from_unixtime(col("unix_ts"))))
          .withColumn("date",to_date(col("timestamp")))
        mode match {
          case "quarterly" => quarterly(temporal,out)
          case "mau" => mau(temporal,out)
          case "profiles" => profiles(temporal,out)
          case "engagement" => engagement(spark,out)
          case "reciprocity" => reciprocity(spark,out,base)
          case "sessions" => sessions(temporal,out)
          case "weekly" => weekly(temporal,out)
        }
        marker.getFileSystem(conf).create(marker,false).close()
        println(s"===== SQL TEMPOREL VALIDE : $mode =====")
      }
    } finally spark.stop()
  }
}
