scalaVersion := "2.13.15"
libraryDependencies += "org.mongodb.scala" %% "mongo-scala-driver" % "5.2.1"
Compile / mainClass := Some("amir.Dashboard")
Test / test := (Test / runMain).toTask(" amir.Checks").value
Test / fork := true
Test / envVars += "CAMPUS_DATA" -> "../data"

lazy val stage = taskKey[Unit]("Copy compiled application, checks and runtime jars")
stage := {
  val files = (Compile / dependencyClasspath).value.files ++
    Seq((Compile / packageBin).value, (Test / packageBin).value)
  files.foreach(f => IO.copyFile(f, target.value / "app" / f.getName))
}
