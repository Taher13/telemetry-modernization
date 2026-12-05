ThisBuild / scalaVersion := "2.12.18"
ThisBuild / organization := "com.example.telemetry"
ThisBuild / version := "0.1.0"

val sparkVersion = "3.5.3"

// Spark 3.5 on Java 17 needs these module opens (same list as spark-submit's JavaModuleOptions).
val java17Opens = Seq(
  "java.base/java.lang", "java.base/java.lang.invoke", "java.base/java.lang.reflect", "java.base/java.io",
  "java.base/java.net", "java.base/java.nio", "java.base/java.util", "java.base/java.util.concurrent",
  "java.base/java.util.concurrent.atomic", "java.base/sun.nio.ch", "java.base/sun.nio.cs",
  "java.base/sun.security.action", "java.base/sun.util.calendar"
).map(p => s"--add-opens=$p=ALL-UNNAMED")

lazy val root = (project in file("."))
  .enablePlugins(JavaAppPackaging)
  .settings(
    name := "telemetry-spark",
    libraryDependencies ++= Seq(
      "org.apache.spark" %% "spark-sql" % sparkVersion,
      "org.apache.spark" %% "spark-sql-kafka-0-10" % sparkVersion,
      "org.scalatest" %% "scalatest" % "3.2.19" % Test
    ),
    scalacOptions ++= Seq("-deprecation", "-feature", "-unchecked"),
    Compile / mainClass := Some("com.example.telemetry.Main"),
    executableScriptName := "telemetry-spark",
    fork := true,
    Test / fork := true,
    Test / parallelExecution := false,
    javaOptions ++= java17Opens ++ Seq("-Xmx2g"),
    Universal / javaOptions ++= (java17Opens ++ Seq("-Xmx2g")).map("-J" + _)
  )
