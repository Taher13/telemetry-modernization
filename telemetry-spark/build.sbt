// Fictional telemetry pipeline — Spark side of the migration.
// Versions are pinned on purpose: the parity harness compares byte-level output,
// so an unplanned Spark upgrade must show up as a diff in this file.

ThisBuild / scalaVersion := "2.12.18"
ThisBuild / organization := "demo.telemetry"
ThisBuild / version      := "0.1.0"

val sparkVersion = "3.5.3"

lazy val root = (project in file("."))
  .settings(
    name := "telemetry-spark",
    libraryDependencies ++= Seq(
      "org.apache.spark" %% "spark-sql"            % sparkVersion,
      "org.apache.spark" %% "spark-sql-kafka-0-10" % sparkVersion,
      "org.scalatest"    %% "scalatest"            % "3.2.19" % Test
    ),
    Compile / run / fork := true,
    Test / fork := true,
    // Spark on Java 17 needs module opens (same list spark-submit adds); shared with the harness.
    javaOptions ++= IO.readLines(baseDirectory.value / "java-opts.txt").filter(_.nonEmpty),
    scalacOptions ++= Seq("-deprecation", "-feature", "-unchecked", "-Xlint"),
    // Lets the harness run jobs with plain `java -cp`, avoiding sbt start-up per run.
    TaskKey[Unit]("writeClasspath") := {
      val cp = (Runtime / fullClasspath).value.files.map(_.getAbsolutePath).mkString(java.io.File.pathSeparator)
      val out = target.value / "classpath.txt"
      IO.write(out, cp)
      streams.value.log.info(s"wrote ${out}")
    }
  )
