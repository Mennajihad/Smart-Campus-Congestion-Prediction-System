ThisBuild / version := "1.0.0"
ThisBuild / scalaVersion := "2.12.18"

lazy val root = (project in file("."))
  .settings(
    name := "smart-campus-spark-streaming",
    libraryDependencies ++= Seq(
      "org.apache.spark" %% "spark-sql" % "3.5.5",
      "org.apache.spark" %% "spark-sql-kafka-0-10" % "3.5.5",
      "org.mongodb" % "mongodb-driver-sync" % "5.2.1"
    )
  )
