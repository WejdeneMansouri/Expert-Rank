
name := "ExpertRank"

version := "1.0.0"

scalaVersion := "2.12.18"

libraryDependencies ++= Seq(
  "org.apache.spark" %% "spark-sql" % "3.5.7" % Provided,
  "org.apache.spark" %% "spark-graphx" % "3.5.7" % Provided,
  "org.apache.spark" %% "spark-mllib" % "3.5.7" % Provided
)
