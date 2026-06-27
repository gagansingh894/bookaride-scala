ThisBuild / scalaVersion := "2.13.14"
ThisBuild / organization := "dev.gsingh"
ThisBuild / version := "0.1.0-SNAPSHOT"

val catsEffectV  = "3.5.4"
val fs2V         = "3.10.2"
val fs2KafkaV    = "3.5.1"
val http4sV      = "0.23.27"
val doobieV      = "1.0.0-RC5"
val circeV       = "0.14.9"
val munitV       = "1.0.0"
val munitCEV     = "2.0.0"
val scalaCheckV  = "1.18.0"

lazy val testDeps = Seq(
  "org.scalameta"  %% "munit"             % munitV   % Test,
  "org.scalameta"  %% "munit-scalacheck"  % munitV   % Test,
  "org.typelevel"  %% "munit-cats-effect" % munitCEV % Test
)

lazy val commonSettings = Seq(
  scalacOptions ++= Seq("-deprecation", "-feature", "-unchecked", "-Xlint"),
  testFrameworks += new TestFramework("munit.Framework"),
  libraryDependencies ++= testDeps
)

lazy val root = (project in file("."))
  .aggregate(domain, commonEvents, locationService, tripService, matchingService)
  .settings(publish / skip := true)

lazy val domain = (project in file("domain"))
  .settings(
    commonSettings,
    libraryDependencies += "org.scalacheck" %% "scalacheck" % scalaCheckV % Test
  )

lazy val commonEvents = (project in file("common-events"))
  .dependsOn(domain)
  .settings(
    commonSettings,
    libraryDependencies ++= Seq(
      "io.circe" %% "circe-core"    % circeV,
      "io.circe" %% "circe-generic" % circeV,
      "io.circe" %% "circe-parser"  % circeV
    )
  )

lazy val serviceDeps = Seq(
  "org.typelevel"   %% "cats-effect"         % catsEffectV,
  "co.fs2"          %% "fs2-core"            % fs2V,
  "com.github.fd4s" %% "fs2-kafka"           % fs2KafkaV,
  "org.http4s"      %% "http4s-ember-server" % http4sV,
  "org.http4s"      %% "http4s-ember-client" % http4sV,
  "org.http4s"      %% "http4s-circe"        % http4sV,
  "org.http4s"      %% "http4s-dsl"          % http4sV
)

lazy val locationService = (project in file("location-service"))
  .dependsOn(domain, commonEvents)
  .settings(commonSettings, libraryDependencies ++= serviceDeps)

lazy val tripService = (project in file("trip-service"))
  .dependsOn(domain, commonEvents)
  .settings(
    commonSettings,
    libraryDependencies ++= serviceDeps ++ Seq(
      "org.tpolecat" %% "doobie-core"     % doobieV,
      "org.tpolecat" %% "doobie-postgres" % doobieV,
      "org.tpolecat" %% "doobie-hikari"   % doobieV
    )
  )

lazy val matchingService = (project in file("matching-service"))
  .dependsOn(domain, commonEvents)
  .settings(commonSettings, libraryDependencies ++= serviceDeps)
